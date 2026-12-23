"""Kafka consumer for the ledger, with retry topics and a dead-letter queue.

Three kinds of failure, three responses:
  * database is down      -> wait and try again; every message would fail, so moving on is pointless
  * bytes are garbage     -> straight to the dead-letter queue; retrying can't help
  * anything unexpected   -> retry topic 1, then retry topic 2, then the dead-letter queue,
                             so that one bad message doesn't block the ones behind it
"""

import random
import time

import psycopg
from confluent_kafka import KafkaException, TopicPartition
from prometheus_client import Counter

from .. import config, db, kafka
from ..codec import REGISTRY_DOWN, Codec, PoisonMessage
from . import service

HANDLED = Counter("ledger_events_total", "Events handled", ["result"])
HANDLERS = {config.REQUESTED: service.reserve, config.DECISIONS: service.apply_decision}


class SimulatedFault(Exception):
    pass


def route_failure(topic: str, headers: dict[str, str], error: Exception, now: float) -> tuple[str, dict[str, str]]:
    """Decide where a failed message goes next. Returns (topic, headers)."""
    attempt = int(headers.get("x-attempt", 0))
    new = {
        **headers,
        "x-original-topic": headers.get("x-original-topic", topic),
        "x-error": f"{type(error).__name__}: {error}"[:500],
        "x-attempt": str(attempt + 1),
    }
    if isinstance(error, PoisonMessage) or attempt >= len(config.LEDGER_RETRIES):
        new.pop("x-not-before", None)
        return config.LEDGER_DLQ, new
    retry_topic, delay = config.LEDGER_RETRIES[attempt]
    new["x-not-before"] = str(now + delay)
    return retry_topic, new


class LedgerWorker:
    def __init__(self):
        self.log = kafka.setup("ledger")
        self.shutdown = kafka.Shutdown()
        self.codec = Codec()
        self.producer = kafka.producer()
        # An offset is stored only after its message is fully handled; the client commits
        # stored offsets in the background. After a crash we re-read, never skip.
        self.consumer = kafka.consumer("ledger", **{"enable.auto.offset.store": False})
        self.conn = None
        self.paused: dict[tuple[str, int], float] = {}  # retry partitions waiting for their time

    def handle(self, msg) -> None:
        headers = {k: (v or b"").decode() for k, v in msg.headers() or []}
        source = headers.get("x-original-topic", msg.topic())
        try:
            event = self.codec.decode(source, msg.value())
            if random.random() < config.FAULT_RATE:
                raise SimulatedFault("chaos testing")
            HANDLED.labels(self.with_database(HANDLERS[source], event)).inc()
        except (KafkaException, StoppedEarly, *REGISTRY_DOWN):
            raise
        except Exception as exc:  # noqa: BLE001 - whatever went wrong, the message must not be lost
            topic, new_headers = route_failure(msg.topic(), headers, exc, time.time())
            self.log.warning("event failed, sending to %s: %s", topic, new_headers["x-error"])
            kafka.send_all(self.producer, [
                {"topic": topic, "key": msg.key(), "value": msg.value(), "headers": new_headers}
            ])
            HANDLED.labels("dead_letter" if topic == config.LEDGER_DLQ else "retry").inc()

    def with_database(self, action, *args):
        """Run a database action, waiting out connection problems and deadlocks."""
        delay = 0.2
        while self.shutdown.running:
            try:
                if self.conn is None or self.conn.closed:
                    self.conn = db.connect()
                return action(self.conn, *args)
            except psycopg.OperationalError as exc:
                self.log.warning("database problem, trying again in %.1fs: %s", delay, exc)
                if self.conn:
                    self.conn.close()
                time.sleep(delay)
                delay = min(delay * 2, 10)
        raise StoppedEarly

    def not_due_yet(self, msg) -> bool:
        """Pause a retry partition until its first message is due, without blocking others."""
        not_before = float(dict(msg.headers() or []).get("x-not-before", b"0"))
        if msg.topic() == config.LEDGER_DLQ or not_before <= time.time():
            return False
        partition = TopicPartition(msg.topic(), msg.partition(), msg.offset())
        self.consumer.pause([partition])
        self.consumer.seek(partition)
        self.paused[(msg.topic(), msg.partition())] = not_before
        return True

    def resume_due(self) -> None:
        due = [key for key, when in self.paused.items() if when <= time.time()]
        for key in due:
            del self.paused[key]
            self.consumer.resume([TopicPartition(*key)])

    def on_revoke(self, _, partitions) -> None:
        # The client remembers a pause across rebalances. If we get the partition back later,
        # it would stay silent forever, so undo the pause before letting go of it.
        for p in partitions:
            if self.paused.pop((p.topic, p.partition), None):
                self.consumer.resume([TopicPartition(p.topic, p.partition)])

    def run(self) -> None:
        topics = [*HANDLERS, *(t for t, _ in config.LEDGER_RETRIES)]
        self.consumer.subscribe(topics, on_revoke=self.on_revoke)
        last_sweep = time.monotonic()
        try:
            while self.shutdown.running:
                self.resume_due()
                msg = self.consumer.poll(0.2)
                if msg is not None and msg.error():
                    if msg.error().fatal():
                        raise KafkaException(msg.error())
                    self.log.warning("kafka: %s", msg.error())
                elif msg is not None and not self.not_due_yet(msg):
                    self.handle(msg)
                    self.store_offset(msg)
                if time.monotonic() - last_sweep > 5:
                    expired = self.with_database(service.expire_stale_holds)
                    if expired:
                        self.log.info("released %d expired holds", expired)
                    last_sweep = time.monotonic()
        except StoppedEarly:
            pass
        finally:
            self.consumer.close()  # commits stored offsets and leaves the group at once

    def store_offset(self, msg) -> None:
        try:
            self.consumer.store_offsets(msg)
        except KafkaException as exc:
            # The partition moved to another worker meanwhile. It will redo this message,
            # and the inbox table will recognise it as a duplicate.
            self.log.warning("could not store offset: %s", exc)


class StoppedEarly(Exception):
    """Shutdown was requested while waiting for the database."""


if __name__ == "__main__":
    LedgerWorker().run()
