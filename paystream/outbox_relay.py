"""Publishes outbox rows to Kafka.

Writing to a database and to Kafka can't be one atomic step (the "dual write" problem).
So services write events to the outbox table in their own transaction, and this relay
copies them to Kafka. A crash after sending but before marking a row means it is sent
again: at-least-once. Consumers handle that by ignoring event ids they already know.
"""

import time

import psycopg
from confluent_kafka import KafkaException
from prometheus_client import Counter

from . import db, kafka
from .codec import Codec

LEADER_LOCK = 727_001  # any constant; only one relay may hold it, which keeps events in order
PUBLISHED = Counter("outbox_published_total", "Events published", ["topic"])


def publish_batch(conn, producer, codec, limit: int = 500) -> int:
    rows = conn.execute(
        "SELECT id, topic, key, payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT %s", (limit,)
    ).fetchall()
    if not rows:
        return 0
    kafka.send_all(producer, [
        {"topic": topic, "key": key, "value": codec.encode(topic, payload)} for _, topic, key, payload in rows
    ])
    conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", ([r[0] for r in rows],))
    for row in rows:
        PUBLISHED.labels(row[1]).inc()
    return len(rows)


def main() -> None:
    log = kafka.setup("outbox-relay")
    shutdown, producer, codec = kafka.Shutdown(), kafka.producer(), Codec()
    while shutdown.running:
        try:
            with db.connect() as conn:
                # A session lock: if this process dies, PostgreSQL frees it and a standby takes over.
                while shutdown.running and not conn.execute(
                    "SELECT pg_try_advisory_lock(%s)", (LEADER_LOCK,)
                ).fetchone()[0]:
                    time.sleep(1)
                log.info("this relay is now the leader")
                last_cleanup = 0.0
                while shutdown.running:
                    if not publish_batch(conn, producer, codec):
                        time.sleep(0.05)
                    if time.monotonic() - last_cleanup > 60:
                        conn.execute("DELETE FROM outbox WHERE published_at < now() - interval '1 hour'")
                        last_cleanup = time.monotonic()
        except (psycopg.OperationalError, KafkaException) as exc:
            log.warning("temporary problem, will retry: %s", exc)
            time.sleep(1)


if __name__ == "__main__":
    main()
