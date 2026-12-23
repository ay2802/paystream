"""Shared Kafka helpers: client settings, topic creation, clean shutdown."""

import logging
import signal

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import start_http_server

from . import config


def setup(name: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for noisy in ("httpx", "httpx2"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    if config.METRICS_PORT:
        start_http_server(config.METRICS_PORT)
    return logging.getLogger(name)


class Shutdown:
    """`while shutdown.running:` ends cleanly on Ctrl+C or `docker stop`."""

    def __init__(self):
        self.running = True
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, self._stop)

    def _stop(self, *_):
        self.running = False


def producer(**extra) -> Producer:
    return Producer(
        {
            "bootstrap.servers": config.BOOTSTRAP,
            "enable.idempotence": True,  # no duplicates or reordering on network retries
            "acks": "all",  # wait for the in-sync replicas
            "linger.ms": 5,
            "compression.type": "lz4",
            **extra,
        }
    )


def consumer(group: str, **extra) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": config.BOOTSTRAP,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",  # never see aborted transactions
            "session.timeout.ms": 10_000,
            **extra,
        }
    )


def send_all(p: Producer, messages: list[dict]) -> None:
    """Send messages and wait until Kafka has confirmed every one, or raise."""
    errors = []
    for m in messages:
        while True:
            try:
                p.produce(**m, on_delivery=lambda err, _: errors.append(err) if err else None)
                break
            except BufferError:  # local queue is full: let it drain
                p.poll(0.1)
    if p.flush(30) or errors:
        raise KafkaException(errors[0] if errors else KafkaError(KafkaError._TIMED_OUT))


def create_topics() -> None:
    admin = AdminClient({"bootstrap.servers": config.BOOTSTRAP})
    durable = {"min.insync.replicas": str(max(1, config.REPLICATION - 1))}
    names = [config.REQUESTED, config.RESERVED, config.DECISIONS, config.COMPLETED,
             config.FRAUD_DLQ, config.LEDGER_DLQ, *(t for t, _ in config.LEDGER_RETRIES)]
    topics = [NewTopic(n, config.PARTITIONS, config.REPLICATION, config=durable) for n in names]
    # Compaction keeps the newest value per key, so restoring state stays fast.
    topics.append(NewTopic(config.FRAUD_STATE, config.PARTITIONS, config.REPLICATION,
                           config={**durable, "cleanup.policy": "compact"}))
    for name, future in admin.create_topics(topics, request_timeout=30).items():
        try:
            future.result()
            print(f"created topic {name}")
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
