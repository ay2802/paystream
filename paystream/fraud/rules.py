"""Fraud rules. Pure Python with no Kafka, so they are easy to read, test and change.

Each customer has an Account Profile (their recent behaviour). A payment gets points from
each rule it triggers. The total decides: APPROVE, REVIEW (a human looks) or DECLINE.
All time logic uses the time inside the event, not the clock on the wall, so replaying
old events gives the same answers.
"""

import math
from dataclasses import asdict, dataclass, field

MINUTE = 60_000
WINDOW_MS = 10 * MINUTE

DECLINE_AT = 70
REVIEW_AT = 40

VELOCITY_MAX = 5  # payments per minute
IMPOSSIBLE_SPEED_KMH = 1000  # faster than a passenger jet
MIN_TRAVEL_KM = 100  # ignore small GPS jumps
MIN_HISTORY = 10  # payments needed before we judge what is "normal" for someone
HIGH_AMOUNT = 2_000_000  # 20,000 rupees
REPORTING_LIMIT = 5_000_000  # 50,000 rupees
REMEMBERED_PAYMENTS = 50


@dataclass
class Profile:
    recent: list = field(default_factory=list)  # [time_ms, amount] within the last 10 minutes
    count: int = 0  # running statistics of approved amounts (Welford's algorithm)
    mean: float = 0.0
    m2: float = 0.0
    devices: list = field(default_factory=list)
    last_place: list | None = None  # [time_ms, lat, lon]
    seen: list = field(default_factory=list)  # recent payment ids, to skip redelivered events

    def to_dict(self) -> dict:
        return asdict(self)

    @property
    def std(self) -> float:
        return math.sqrt(self.m2 / (self.count - 1)) if self.count > 1 else 0.0


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance (haversine formula)."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (math.sin((p2 - p1) / 2) ** 2
         + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2)
    return 6371 * 2 * math.asin(math.sqrt(min(1.0, a)))


def score(profile: Profile, e: dict) -> tuple[int, list[str]]:
    now, amount = e["event_time_ms"], e["amount_paise"]
    points = 0
    reasons = []

    def hit(name: str, value: int) -> None:
        nonlocal points
        points += value
        reasons.append(name)

    # abs() also copes with events that arrive slightly out of order
    last_minute = [a for t, a in profile.recent if abs(now - t) <= MINUTE]
    if len(last_minute) + 1 > VELOCITY_MAX:
        hit("HIGH_VELOCITY", 70)

    if profile.last_place:
        last_time, lat, lon = profile.last_place
        km = distance_km(lat, lon, e["lat"], e["lon"])
        hours = max(abs(now - last_time) / 3_600_000, 1 / 3600)
        if km > MIN_TRAVEL_KM and km / hours > IMPOSSIBLE_SPEED_KMH:
            hit("IMPOSSIBLE_TRAVEL", 70)

    if profile.count >= MIN_HISTORY:
        # The floor on the deviation stops very regular spenders being flagged for tiny changes.
        spread = max(profile.std, profile.mean * 0.25)
        if amount > profile.mean + 4 * spread:
            hit("UNUSUAL_AMOUNT", 40)

    if profile.devices and e["device_id"] not in profile.devices:
        hit("NEW_DEVICE", 30 if amount >= HIGH_AMOUNT else 10)

    # Splitting a big payment into pieces just below the reporting limit
    def just_below(a: int) -> bool:
        return 0.9 * REPORTING_LIMIT <= a < REPORTING_LIMIT

    if just_below(amount) and sum(just_below(a) for t, a in profile.recent if abs(now - t) <= WINDOW_MS) >= 2:
        hit("STRUCTURING", 40)

    return min(points, 100), reasons


def decide(points: int) -> str:
    return "DECLINE" if points >= DECLINE_AT else "REVIEW" if points >= REVIEW_AT else "APPROVE"


def evaluate(profile: Profile, e: dict) -> tuple[str, int, list[str]]:
    """Score a payment, then update the profile with it."""
    points, reasons = score(profile, e)
    decision = decide(points)
    now, amount = e["event_time_ms"], e["amount_paise"]

    profile.recent.append([now, amount])
    newest = max(t for t, _ in profile.recent)
    profile.recent = [r for r in profile.recent if newest - r[0] <= WINDOW_MS]
    profile.seen = [*profile.seen, e["payment_id"]][-REMEMBERED_PAYMENTS:]

    # Only approved payments teach the profile what is normal. Otherwise a fraudster
    # could make their own device, city and amounts look trusted.
    if decision == "APPROVE":
        profile.count += 1
        delta = amount - profile.mean
        profile.mean += delta / profile.count
        profile.m2 += delta * (amount - profile.mean)
        if e["device_id"] not in profile.devices:
            profile.devices = [*profile.devices, e["device_id"]][-5:]
        if not profile.last_place or now >= profile.last_place[0]:
            profile.last_place = [now, e["lat"], e["lon"]]
    return decision, points, reasons
