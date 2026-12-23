"""The payment state machine. Every function here is one database transaction.

    PENDING --hold money--> RESERVED --APPROVE--> SETTLED
       |                       |-------DECLINE--> DECLINED   (hold released)
       v                       |-------REVIEW---> IN_REVIEW --analyst--> SETTLED / DECLINED
    REJECTED (no funds)        '-------timeout--> EXPIRED    (hold released)

This is a saga: no transaction spans the services, so each step that locks money has a
compensating step that gives it back.
"""

import time
import uuid

from .. import config, db


def _finish(conn, payment: dict, status: str, reason: str | None = None) -> None:
    conn.execute("UPDATE payments SET status = %s, updated_at = now() WHERE id = %s", (status, payment["id"]))
    db.add_to_outbox(conn, config.COMPLETED, payment["payer_id"], {
        "event_id": str(uuid.uuid4()),
        "payment_id": str(payment["id"]),
        "payer_id": payment["payer_id"],
        "payee_id": payment["payee_id"],
        "amount_paise": payment["amount_paise"],
        "status": status,
        "reason": reason,
        "event_time_ms": int(time.time() * 1000),
    })


def _lock_payment(conn, payment_id: str) -> dict | None:
    """Row lock: two events about the same payment can't be processed at the same moment."""
    row = conn.execute(
        "SELECT id, payer_id, payee_id, amount_paise, status FROM payments WHERE id = %s FOR UPDATE", (payment_id,)
    ).fetchone()
    return dict(zip(("id", "payer_id", "payee_id", "amount_paise", "status"), row)) if row else None


def _first_time(conn, event_id: str) -> bool:
    """Inbox check. The insert commits or rolls back together with the business change."""
    return conn.execute(
        "INSERT INTO inbox (event_id) VALUES (%s) ON CONFLICT DO NOTHING", (event_id,)
    ).rowcount == 1


def _release_hold(conn, payment: dict) -> None:
    conn.execute("UPDATE accounts SET held_paise = held_paise - %s WHERE id = %s",
                 (payment["amount_paise"], payment["payer_id"]))


def reserve(conn, event: dict) -> str:
    """Step 1: put the money on hold, if the account has enough."""
    with conn.transaction():
        if not _first_time(conn, event["event_id"]):
            return "duplicate"
        payment = _lock_payment(conn, event["payment_id"])
        if payment is None:
            raise LookupError(f"unknown payment {event['payment_id']}")
        if payment["status"] != "PENDING":
            return "ignored"
        # Check and update in one statement, so concurrent payments can't overspend.
        held = conn.execute(
            "UPDATE accounts SET held_paise = held_paise + %(amount)s "
            "WHERE id = %(id)s AND balance_paise - held_paise >= %(amount)s",
            {"amount": payment["amount_paise"], "id": payment["payer_id"]},
        ).rowcount
        if not held:
            _finish(conn, payment, "REJECTED", "INSUFFICIENT_FUNDS")
            return "rejected"
        conn.execute("UPDATE payments SET status = 'RESERVED', updated_at = now() WHERE id = %s", (payment["id"],))
        db.add_to_outbox(conn, config.RESERVED, payment["payer_id"], {**event, "event_id": str(uuid.uuid4())})
        return "reserved"


def apply_decision(conn, event: dict) -> str:
    """Step 2: act on the fraud decision (from the engine or a human analyst)."""
    with conn.transaction():
        if not _first_time(conn, event["event_id"]):
            return "duplicate"
        payment = _lock_payment(conn, event["payment_id"])
        if payment is None:
            raise LookupError(f"unknown payment {event['payment_id']}")
        expected = "IN_REVIEW" if event["decided_by"] == "ANALYST" else "RESERVED"
        if payment["status"] != expected:
            return "ignored"  # for example, the hold already expired
        if event["decided_by"] == "ENGINE":
            conn.execute("UPDATE payments SET score = %s, reasons = %s WHERE id = %s",
                         (event["score"], event["reasons"], payment["id"]))

        if event["decision"] == "REVIEW":
            conn.execute("UPDATE payments SET status = 'IN_REVIEW', updated_at = now() WHERE id = %s",
                         (payment["id"],))
            return "in_review"
        if event["decision"] == "DECLINE":
            _release_hold(conn, payment)
            _finish(conn, payment, "DECLINED", ",".join(event["reasons"]) or None)
            return "declined"

        _settle(conn, payment)
        return "settled"


def _settle(conn, payment: dict) -> None:
    amount, payer, payee = payment["amount_paise"], payment["payer_id"], payment["payee_id"]
    # Always lock accounts in the same order. Otherwise A->B and B->A at once could deadlock.
    conn.execute("SELECT 1 FROM accounts WHERE id = ANY(%s) ORDER BY id FOR UPDATE", ([payer, payee],))
    conn.execute("UPDATE accounts SET balance_paise = balance_paise - %s, held_paise = held_paise - %s WHERE id = %s",
                 (amount, amount, payer))
    conn.execute("UPDATE accounts SET balance_paise = balance_paise + %s WHERE id = %s", (amount, payee))
    conn.execute("INSERT INTO ledger_entries (payment_id, account_id, amount_paise) VALUES (%s, %s, %s), (%s, %s, %s)",
                 (payment["id"], payer, -amount, payment["id"], payee, amount))
    _finish(conn, payment, "SETTLED")


def expire_stale_holds(conn) -> int:
    """Safety net: if no decision arrives in time, give the money back."""
    expired = 0
    stale = conn.execute(
        "SELECT id FROM payments WHERE (status = 'RESERVED' AND updated_at < now() - make_interval(secs => %s)) "
        "OR (status = 'IN_REVIEW' AND updated_at < now() - make_interval(secs => %s)) LIMIT 100",
        (config.HOLD_TIMEOUT_SECONDS, config.REVIEW_TIMEOUT_SECONDS),
    ).fetchall()
    for (payment_id,) in stale:
        with conn.transaction():
            payment = _lock_payment(conn, payment_id)
            if payment["status"] in ("RESERVED", "IN_REVIEW"):  # may have changed since the SELECT
                _release_hold(conn, payment)
                _finish(conn, payment, "EXPIRED", "DECISION_TIMEOUT")
                expired += 1
    return expired
