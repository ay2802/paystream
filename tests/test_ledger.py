import threading
import uuid

from paystream import config, db
from paystream.codec import PoisonMessage
from paystream.ledger import service
from paystream.ledger.worker import route_failure


def new_payment(conn, amount=60_000, payer="acc-0000", payee="acc-0001"):
    pid = str(uuid.uuid4())
    conn.execute("INSERT INTO payments (id, idempotency_key, payer_id, payee_id, amount_paise, device_id, lat, lon) "
                 "VALUES (%s, %s, %s, %s, %s, 'd', 0, 0)", (pid, pid, payer, payee, amount))
    return {"event_id": str(uuid.uuid4()), "payment_id": pid, "payer_id": payer, "payee_id": payee,
            "amount_paise": amount, "device_id": "d", "lat": 0.0, "lon": 0.0, "event_time_ms": 1}


def decision(event, verdict, by="ENGINE"):
    return {"event_id": str(uuid.uuid4()), "payment_id": event["payment_id"], "payer_id": event["payer_id"],
            "decision": verdict, "score": 0, "reasons": [], "decided_by": by, "event_time_ms": 1}


def account(conn, name="acc-0000"):
    return conn.execute("SELECT balance_paise, held_paise FROM accounts WHERE id = %s", (name,)).fetchone()


def test_approved_payment_moves_money(conn):
    event = new_payment(conn)
    assert service.reserve(conn, event) == "reserved"
    assert account(conn) == (100_000, 60_000)
    assert service.apply_decision(conn, decision(event, "APPROVE")) == "settled"
    assert account(conn) == (40_000, 0)
    assert account(conn, "acc-0001") == (160_000, 0)


def test_declined_payment_releases_the_hold(conn):
    event = new_payment(conn)
    service.reserve(conn, event)
    assert service.apply_decision(conn, decision(event, "DECLINE")) == "declined"
    assert account(conn) == (100_000, 0)


def test_redelivered_events_change_nothing(conn):
    event = new_payment(conn, 30_000)
    approve = decision(event, "APPROVE")
    service.reserve(conn, event)
    assert service.reserve(conn, event) == "duplicate"
    service.apply_decision(conn, approve)
    assert service.apply_decision(conn, approve) == "duplicate"
    # Even with a new event id, a finished payment can't be settled again
    assert service.apply_decision(conn, decision(event, "APPROVE")) == "ignored"
    assert account(conn) == (70_000, 0)


def test_holds_count_against_the_balance(conn):
    assert service.reserve(conn, new_payment(conn, 60_000)) == "reserved"
    assert service.reserve(conn, new_payment(conn, 60_000)) == "rejected"


def test_engine_can_not_override_a_review(conn):
    event = new_payment(conn)
    service.reserve(conn, event)
    assert service.apply_decision(conn, decision(event, "REVIEW")) == "in_review"
    assert service.apply_decision(conn, decision(event, "APPROVE")) == "ignored"
    assert service.apply_decision(conn, decision(event, "APPROVE", "ANALYST")) == "settled"


def test_expired_hold_gives_money_back_and_blocks_late_decisions(conn):
    event = new_payment(conn)
    service.reserve(conn, event)
    assert service.expire_stale_holds(conn) == 0
    conn.execute("UPDATE payments SET updated_at = now() - interval '1 hour'")
    assert service.expire_stale_holds(conn) == 1
    assert account(conn) == (100_000, 0)
    assert service.apply_decision(conn, decision(event, "APPROVE")) == "ignored"


def test_parallel_payments_can_not_overspend_or_deadlock(conn):
    """40 payments of 100 rupees in each direction at once, but only 1000 rupees per account."""
    events = [new_payment(conn, 10_000, *pair) for _ in range(40)
              for pair in (("acc-0000", "acc-0001"), ("acc-0001", "acc-0000"))]
    errors = []

    def work(chunk):
        try:
            with db.connect() as own:
                for e in chunk:
                    if service.reserve(own, e) == "reserved":
                        service.apply_decision(own, decision(e, "APPROVE"))
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=work, args=(events[i::8],)) for i in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert not errors
    a, b = account(conn), account(conn, "acc-0001")
    assert a[0] + b[0] == 200_000
    assert a[1] == b[1] == 0


def test_failed_messages_climb_the_retry_ladder():
    topic, headers = route_failure(config.REQUESTED, {}, RuntimeError("bug"), now=100)
    assert topic == "ledger.retry.1"
    assert float(headers["x-not-before"]) > 100
    topic, headers = route_failure(topic, headers, RuntimeError("bug"), now=200)
    assert topic == "ledger.retry.2"
    topic, headers = route_failure(topic, headers, RuntimeError("bug"), now=300)
    assert topic == config.LEDGER_DLQ
    assert headers["x-original-topic"] == config.REQUESTED


def test_poison_message_skips_the_retries():
    assert route_failure(config.REQUESTED, {}, PoisonMessage("bad"), now=0)[0] == config.LEDGER_DLQ
