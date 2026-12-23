import pytest

from paystream.fraud.rules import MINUTE, Profile, distance_km, evaluate

MUMBAI, DELHI, LONDON = (19.08, 72.88), (28.61, 77.21), (51.51, -0.13)
START = 1_700_000_000_000


def payment(minute, amount=50_000, device="phone", place=MUMBAI):
    return {"payment_id": f"p{minute}", "event_time_ms": int(START + minute * MINUTE), "amount_paise": amount,
            "device_id": device, "lat": place[0], "lon": place[1]}


@pytest.fixture
def regular():
    """A customer with 20 ordinary payments, one every 30 minutes."""
    profile = Profile()
    for i in range(20):
        assert evaluate(profile, payment(i * 30, 50_000 + i * 100))[0] == "APPROVE"
    return profile


def test_normal_payment_is_approved(regular):
    assert evaluate(regular, payment(700)) == ("APPROVE", 0, [])


def test_sixth_payment_in_a_minute_is_declined():
    profile = Profile()
    results = [evaluate(profile, payment(i * 0.1))[0] for i in range(6)]
    assert results == ["APPROVE"] * 5 + ["DECLINE"]


def test_impossible_travel(regular):
    decision, _, reasons = evaluate(regular, payment(600, place=LONDON))
    assert (decision, reasons) == ("DECLINE", ["IMPOSSIBLE_TRAVEL"])


def test_a_real_flight_is_allowed(regular):
    assert evaluate(regular, payment(570 + 180, place=DELHI))[0] == "APPROVE"


def test_unusual_amount_goes_to_review(regular):
    assert evaluate(regular, payment(700, amount=500_000))[::2] == ("REVIEW", ["UNUSUAL_AMOUNT"])


def test_account_takeover_is_declined(regular):
    assert evaluate(regular, payment(700, amount=3_000_000, device="other"))[0] == "DECLINE"


def test_structuring():
    profile = Profile()
    results = [evaluate(profile, payment(i, amount=4_900_000))[0] for i in range(3)]
    assert results == ["APPROVE", "APPROVE", "REVIEW"]


def test_fraud_does_not_teach_the_profile(regular):
    evaluate(regular, payment(600, amount=9_000_000, device="thief", place=LONDON))
    assert regular.count == 20
    assert regular.devices == ["phone"]
    assert regular.last_place[1:] == list(MUMBAI)


def test_late_event_does_not_move_time_backwards(regular):
    before = regular.last_place
    evaluate(regular, payment(560))
    assert regular.last_place == before


def test_distance():
    assert distance_km(*MUMBAI, *DELHI) == pytest.approx(1150, abs=20)
