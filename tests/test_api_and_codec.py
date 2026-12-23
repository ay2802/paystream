import pytest
from fastapi.testclient import TestClient

from dev.local_cluster import LocalCluster
from paystream import config
from paystream.codec import REGISTRY_DOWN, Codec, PoisonMessage

BODY = {"payer_id": "acc-0000", "payee_id": "acc-0001", "amount_paise": 5000, "device_id": "d", "lat": 1, "lon": 2}


@pytest.fixture(scope="module")
def http():
    from paystream.api import app

    with TestClient(app) as client:
        yield client


def test_same_key_creates_one_payment(conn, http):
    first = http.post("/payments", json=BODY, headers={"Idempotency-Key": "k1"})
    again = http.post("/payments", json=BODY, headers={"Idempotency-Key": "k1"})
    assert (first.status_code, again.status_code) == (202, 200)
    assert first.json()["payment_id"] == again.json()["payment_id"]
    assert conn.execute("SELECT count(*) FROM outbox").fetchone()[0] == 1


def test_same_key_with_another_amount_is_refused(conn, http):
    http.post("/payments", json=BODY, headers={"Idempotency-Key": "k1"})
    changed = http.post("/payments", json={**BODY, "amount_paise": 1}, headers={"Idempotency-Key": "k1"})
    assert changed.status_code == 422


@pytest.mark.parametrize(("change", "code"), [
    ({"payee_id": "acc-0000"}, 422), ({"amount_paise": 0}, 422), ({"payee_id": "nobody"}, 404),
    ({"event_time_ms": 5}, 422),
])
def test_invalid_payments(conn, http, change, code):
    assert http.post("/payments", json={**BODY, **change}, headers={"Idempotency-Key": "k"}).status_code == code


def test_review_needs_a_payment_in_review(conn, http):
    pid = http.post("/payments", json=BODY, headers={"Idempotency-Key": "k"}).json()["payment_id"]
    assert http.post(f"/payments/{pid}/review", json={"decision": "APPROVE"}).status_code == 409


def test_avro_round_trip_and_bad_bytes():
    event = {**BODY, "event_id": "e", "payment_id": "p", "lat": 1.0, "lon": 2.0, "event_time_ms": 1}
    with LocalCluster() as cluster:
        codec = Codec(cluster.registry_url)
        assert codec.decode(config.REQUESTED, codec.encode(config.REQUESTED, event)) == event
        for bad in (None, b"", b"this is not avro", b"\x00\x00\x00\x03\xe7garbage"):
            with pytest.raises(PoisonMessage):
                codec.decode(config.REQUESTED, bad)


def test_registry_outage_is_not_a_bad_message():
    codec = Codec("http://127.0.0.1:1")
    with pytest.raises(REGISTRY_DOWN):
        codec.decode(config.REQUESTED, b"\x00\x00\x00\x00\x01hello")
