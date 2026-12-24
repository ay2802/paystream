"""Audits the system: python -m paystream.verify

Run it after load or chaos tests. It exits with an error if any money rule was broken.
"""

import argparse
import sys
from collections import Counter

from confluent_kafka import TopicPartition

from . import config, db, kafka
from .codec import Codec, PoisonMessage

# Each query counts violations, so every result should be 0.
CHECKS = {
    "debits and credits cancel out": "SELECT count(*) FROM (SELECT 1 FROM ledger_entries GROUP BY payment_id "
                                     "HAVING sum(amount_paise) <> 0 OR count(*) <> 2) x",
    "every settled payment has ledger entries": "SELECT count(*) FROM payments p WHERE status = 'SETTLED' "
        "AND NOT EXISTS (SELECT 1 FROM ledger_entries l WHERE l.payment_id = p.id)",
    "only settled payments moved money": "SELECT count(DISTINCT p.id) FROM payments p "
        "JOIN ledger_entries l ON l.payment_id = p.id WHERE p.status <> 'SETTLED'",
    "balances match the ledger": "SELECT count(*) FROM accounts a LEFT JOIN (SELECT account_id, sum(amount_paise) "
        "AS moved FROM ledger_entries GROUP BY account_id) l ON l.account_id = a.id "
        "WHERE a.balance_paise <> %(opening)s + coalesce(l.moved, 0)",
    "holds match open payments": "SELECT count(*) FROM accounts a LEFT JOIN (SELECT payer_id, sum(amount_paise) "
        "AS open FROM payments WHERE status IN ('RESERVED', 'IN_REVIEW') GROUP BY payer_id) p ON p.payer_id = a.id "
        "WHERE a.held_paise <> coalesce(p.open, 0)",
    "no payment is stuck": "SELECT count(*) FROM payments WHERE status IN ('PENDING', 'RESERVED')",
    "all events were published": "SELECT count(*) FROM outbox WHERE published_at IS NULL",
}


def decision_counts() -> Counter:
    """Count committed engine decisions per payment, straight from Kafka."""
    codec, counts = Codec(), Counter()
    reader = kafka.consumer("verify", **{"enable.auto.commit": False, "enable.partition.eof": True})
    partitions = [TopicPartition(config.DECISIONS, p, 0) for p in range(config.PARTITIONS)]
    reader.assign(partitions)
    unfinished = {p.partition for p in partitions}
    while unfinished:
        msg = reader.poll(30)
        if msg is None:
            raise SystemExit("Kafka did not answer in time")
        if msg.error():
            unfinished.discard(msg.partition())
            continue
        try:
            event = codec.decode(config.DECISIONS, msg.value())
        except PoisonMessage:
            continue
        if event["decided_by"] == "ENGINE":
            counts[event["payment_id"]] += 1
    reader.close()
    return counts


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("--opening-balance", type=int, default=50_000_000)
    args.add_argument("--skip-kafka", action="store_true", help="check only the database")
    a = args.parse_args()
    failed = False

    def report(name: str, violations: int) -> None:
        nonlocal failed
        failed |= violations > 0
        print(f"{'PASS' if violations == 0 else 'FAIL'}  {name}" + (f" ({violations})" if violations else ""))

    with db.connect() as conn:
        for name, sql in CHECKS.items():
            report(name, conn.execute(sql, {"opening": a.opening_balance}).fetchone()[0])
        total = conn.execute("SELECT count(*) FROM payments").fetchone()[0]
    if not a.skip_kafka:
        report("one fraud decision per payment in Kafka", sum(1 for n in decision_counts().values() if n > 1))
    print(f"checked {total} payments")
    sys.exit(failed)


if __name__ == "__main__":
    main()
