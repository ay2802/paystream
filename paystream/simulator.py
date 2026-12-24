"""Creates realistic traffic with known fraud mixed in, then reports how much was caught.

    python -m paystream.simulator --payments 2000 --rate 50

Each customer has their own clock, so hours of behaviour fit into a minute. That needs
SIMULATION_MODE=1 on the API, which docker-compose.yml already sets.
"""

import argparse
import random
import time
import uuid
from collections import Counter, defaultdict

import httpx

CITIES = [(28.61, 77.21), (19.08, 72.88), (12.97, 77.59), (13.08, 80.27), (22.57, 88.36), (17.39, 78.49)]
FAR_AWAY = [(51.51, -0.13), (40.71, -74.01), (55.76, 37.62)]
WARM_UP = 12  # normal payments per customer before attacks begin


class Customer:
    def __init__(self, number: int, rng: random.Random):
        self.id = f"acc-{number:04d}"
        self.lat, self.lon = rng.choice(CITIES)
        self.typical = rng.randint(10_000, 150_000)
        self.made = 0
        self.clock = int(time.time() * 1000)


def traffic(total: int, rng: random.Random, fraud_rate: float, numbers: range = range(200)):
    """Yields (label, payment). The label is the truth; the system never sees it."""
    customers = [Customer(i, rng) for i in numbers]
    # Few customers per run, so that each builds up enough history to be judged
    active = rng.sample(customers, max(5, min(len(customers), total // 25)))
    turn = 0

    def pay(c, label, gap, amount=None, device=None, place=None):
        c.made += 1
        c.clock += int(gap * 1000)  # seconds since this customer's last payment
        payee = rng.choice([x for x in customers if x is not c])
        lat, lon = place or (c.lat + rng.uniform(-0.05, 0.05), c.lon + rng.uniform(-0.05, 0.05))
        return label, {
            "payer_id": c.id, "payee_id": payee.id,
            "amount_paise": amount or max(100, int(rng.gauss(c.typical, c.typical * 0.2))),
            "device_id": device or f"phone-{c.id}", "lat": lat, "lon": lon,
            "event_time_ms": c.clock,
        }

    while turn < total:
        c = active[turn % len(active)]
        if c.made >= WARM_UP and rng.random() < fraud_rate:
            kind = rng.choice(["burst", "travel", "takeover", "structuring"])
            if kind == "burst":
                batch = [pay(c, "burst", rng.uniform(1, 4)) for _ in range(9)]
            elif kind == "travel":
                batch = [pay(c, "travel", rng.uniform(300, 1800), place=rng.choice(FAR_AWAY))]
            elif kind == "takeover":
                batch = [pay(c, "takeover", rng.uniform(60, 1800), amount=c.typical * 30 + 2_000_000,
                             device="stolen-session")]
            else:
                batch = [pay(c, "structuring", rng.uniform(60, 120), amount=rng.randint(4_600_000, 4_990_000))
                         for _ in range(4)]
        else:
            batch = [pay(c, "normal", rng.uniform(120, 7200))]
        yield from batch
        turn += len(batch)


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("--url", default="http://localhost:8000")
    args.add_argument("--payments", type=int, default=1000)
    args.add_argument("--rate", type=float, default=30, help="payments per second")
    args.add_argument("--fraud", type=float, default=0.03)
    args.add_argument("--seed", type=int, default=None)
    args.add_argument("--wait", type=float, default=60, help="seconds to wait for results")
    a = args.parse_args()
    rng = random.Random(a.seed)
    labels: dict[str, str] = {}

    with httpx.Client(base_url=a.url, timeout=10) as http:
        start = time.monotonic()
        for i, (label, payment) in enumerate(traffic(a.payments, rng, a.fraud)):
            key = str(uuid.uuid4())
            # One in 20 requests is sent twice, like a phone retrying on a bad network
            for _ in range(2 if rng.random() < 0.05 else 1):
                reply = send(http, payment, key)
            labels[reply["payment_id"]] = label
            time.sleep(max(0, start + (i + 1) / a.rate - time.monotonic()))
        took = time.monotonic() - start
        print(f"sent {len(labels)} payments in {took:.1f}s ({len(labels) / took:.0f} per second)")

        outcome = defaultdict(Counter)
        deadline = time.monotonic() + a.wait
        waiting = set(labels)
        while waiting and time.monotonic() < deadline:
            for pid in list(waiting):
                status = http.get(f"/payments/{pid}").json()["status"]
                if status not in ("PENDING", "RESERVED"):
                    outcome[labels[pid]][status] += 1
                    waiting.discard(pid)
            time.sleep(0.5 if waiting else 0)

    print(f"\n{'traffic':<13}{'total':>6}{'stopped or sent to review':>28}")
    for label, counts in sorted(outcome.items()):
        flagged = counts["DECLINED"] + counts["IN_REVIEW"]
        total = counts.total()
        print(f"{label:<13}{total:>6}{flagged:>20} ({flagged / total:.0%})   {dict(counts)}")
    if waiting:
        print(f"{len(waiting)} payments are still in progress")


def send(http: httpx.Client, payment: dict, key: str) -> dict:
    """Retry with the same key until accepted. The key makes that safe."""
    for attempt in range(60):
        try:
            reply = http.post("/payments", json=payment, headers={"Idempotency-Key": key})
            if reply.status_code < 500:
                reply.raise_for_status()
                return reply.json()
        except httpx.TransportError:
            pass
        time.sleep(min(0.2 * 2**min(attempt, 4), 2))
    raise SystemExit("the API is not answering; is it running?")


if __name__ == "__main__":
    main()
