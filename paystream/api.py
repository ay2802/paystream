"""HTTP API and live dashboard. Interactive docs: http://localhost:8000/docs"""

import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import HTMLResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

from . import config, db

pool = ConnectionPool(config.DATABASE_URL, min_size=1, max_size=10, open=False,
                      kwargs={"row_factory": dict_row, "autocommit": True})
ACCEPTED = Counter("payments_accepted_total", "Payments accepted")


@asynccontextmanager
async def lifespan(_: FastAPI):
    pool.open()
    yield
    pool.close()


app = FastAPI(title="PayStream", lifespan=lifespan)


class PaymentRequest(BaseModel):
    payer_id: str = Field(max_length=64)
    payee_id: str = Field(max_length=64)
    amount_paise: int = Field(gt=0, le=10_000_000_000, description="100 paise = 1 rupee")
    device_id: str = Field(max_length=64)
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    event_time_ms: int | None = Field(None, gt=0, description="only allowed in simulation mode")


class Review(BaseModel):
    decision: Literal["APPROVE", "DECLINE"]


@app.post("/payments", status_code=202)
def create_payment(
    body: PaymentRequest,
    response: Response,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=100)],
):
    """Accept a payment. Sending the same Idempotency-Key again returns the same payment."""
    if body.payer_id == body.payee_id:
        raise HTTPException(422, "payer and payee must be different")
    if body.event_time_ms and not config.SIMULATION_MODE:
        raise HTTPException(422, "event_time_ms is only allowed in simulation mode")
    payment_id = str(uuid.uuid4())
    values = body.model_dump(exclude={"event_time_ms"})
    with pool.connection() as conn, conn.transaction():
        known = conn.execute("SELECT count(*) AS n FROM accounts WHERE id IN (%s, %s)",
                             (body.payer_id, body.payee_id)).fetchone()["n"]
        if known != 2:
            raise HTTPException(404, "unknown account")
        created = conn.execute(
            "INSERT INTO payments (id, idempotency_key, payer_id, payee_id, amount_paise, device_id, lat, lon) "
            "VALUES (%(id)s, %(key)s, %(payer_id)s, %(payee_id)s, %(amount_paise)s, %(device_id)s, %(lat)s, %(lon)s) "
            "ON CONFLICT (payer_id, idempotency_key) DO NOTHING",
            {**values, "id": payment_id, "key": idempotency_key},
        ).rowcount
        if not created:
            old = conn.execute("SELECT * FROM payments WHERE payer_id = %s AND idempotency_key = %s",
                               (body.payer_id, idempotency_key)).fetchone()
            if any(old[name] != value for name, value in values.items()):
                raise HTTPException(422, "this Idempotency-Key was already used for a different payment")
            response.status_code = 200
            return {"payment_id": str(old["id"]), "status": old["status"]}
        # Same transaction as the payment: both are saved, or neither is.
        db.add_to_outbox(conn, config.REQUESTED, body.payer_id, {
            **values,
            "event_id": str(uuid.uuid4()),
            "payment_id": payment_id,
            "event_time_ms": body.event_time_ms or int(time.time() * 1000),
        })
    ACCEPTED.inc()
    return {"payment_id": payment_id, "status": "PENDING"}


@app.get("/payments/{payment_id}")
def get_payment(payment_id: uuid.UUID):
    with pool.connection() as conn:
        row = conn.execute("SELECT id, payer_id, payee_id, amount_paise, status, score, reasons, created_at, "
                           "updated_at FROM payments WHERE id = %s", (payment_id,)).fetchone()
    if not row:
        raise HTTPException(404, "unknown payment")
    return row


@app.get("/accounts/{account_id}")
def get_account(account_id: str):
    with pool.connection() as conn:
        row = conn.execute("SELECT id, balance_paise, held_paise, balance_paise - held_paise AS available_paise "
                           "FROM accounts WHERE id = %s", (account_id,)).fetchone()
    if not row:
        raise HTTPException(404, "unknown account")
    return row


@app.post("/payments/{payment_id}/review", status_code=202)
def review_payment(payment_id: uuid.UUID, body: Review):
    """An analyst's verdict takes the same road as the engine's: outbox -> Kafka -> ledger."""
    with pool.connection() as conn, conn.transaction():
        row = conn.execute("SELECT payer_id, status, score FROM payments WHERE id = %s FOR UPDATE",
                           (payment_id,)).fetchone()
        if not row:
            raise HTTPException(404, "unknown payment")
        if row["status"] != "IN_REVIEW":
            raise HTTPException(409, f"payment is {row['status']}, not IN_REVIEW")
        db.add_to_outbox(conn, config.DECISIONS, row["payer_id"], {
            "event_id": str(uuid.uuid4()),
            "payment_id": str(payment_id),
            "payer_id": row["payer_id"],
            "decision": body.decision,
            "score": row["score"] or 0,
            "reasons": ["ANALYST"],
            "decided_by": "ANALYST",
            "event_time_ms": int(time.time() * 1000),
        })
    return {"payment_id": str(payment_id), "submitted": body.decision}


@app.get("/stats")
def stats():
    with pool.connection() as conn:
        def rows(sql):
            return conn.execute(sql).fetchall()

        return {
            "status": {r["status"]: r["n"] for r in rows("SELECT status, count(*) AS n FROM payments GROUP BY 1")},
            "rules": rows("SELECT unnest(reasons) AS rule, count(*) AS n FROM payments GROUP BY 1 ORDER BY 2 DESC"),
            "outbox_waiting": rows("SELECT count(*) AS n FROM outbox WHERE published_at IS NULL")[0]["n"],
            "totals": rows("SELECT sum(balance_paise)::bigint AS balance, sum(held_paise)::bigint AS held "
                           "FROM accounts")[0],
            "latency_ms": rows("SELECT (percentile_cont(0.5) WITHIN GROUP (ORDER BY ms))::int AS p50, "
                               "(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms))::int AS p95 FROM "
                               "(SELECT extract(epoch FROM updated_at - created_at) * 1000 AS ms FROM payments "
                               "WHERE status = 'SETTLED' ORDER BY created_at DESC LIMIT 500) t")[0],
            "recent": rows("SELECT id, payer_id, payee_id, amount_paise, status, score, reasons FROM payments "
                           "ORDER BY created_at DESC LIMIT 15"),
            "reviews": rows("SELECT id, payer_id, payee_id, amount_paise, score, reasons FROM payments "
                            "WHERE status = 'IN_REVIEW' ORDER BY created_at LIMIT 8"),
        }


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health")
def health():
    with pool.connection(timeout=3) as conn:
        conn.execute("SELECT 1")
    return {"ok": True}


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def dashboard():
    return (Path(__file__).parent / "static" / "dashboard.html").read_text(encoding="utf-8")
