"""Exactly-once stream processor: payments.reserved -> fraud.decisions.

One Kafka transaction covers three things: the decisions, the updated customer profiles
and the input offsets. Either all of them happen or none do, so a crash at any point
can't lose a decision, make one twice, or count a payment twice in a profile.
"""

import time
import uuid

from confluent_kafka import KafkaException, TopicPartition
from prometheus_client import Counter, Histogram

from .. import config, kafka
from ..codec import Codec, PoisonMessage
from .rules import evaluate
from .state import StateStore, restore

DECIDED = Counter("fraud_decisions_total", "Decisions made", ["decision"])
RULE_HITS = Counter("fraud_rule_hits_total", "Rules triggered", ["rule"])
ABORTED = Counter("fraud_transactions_aborted_total", "Transactions rolled back")
BATCH_SECONDS = Histogram("fraud_batch_seconds", "Time to process and commit one batch")

BATCH_SIZE = 200
BATCH_WAIT = 0.05


class FraudEngine:
    def __init__(self, consumer, producer, codec, restore_state=restore):
        self.consumer, self.producer, self.codec = consumer, producer, codec
        self.restore_state = restore_state
        self.store = StateStore()

    def on_assign(self, _, partitions) -> None:
        for p in partitions:
            self.store.add_partition(p.partition, self.restore_state(p.partition))

    def on_revoke(self, _, partitions) -> None:
        # Called from consume(), so never in the middle of a transaction.
        for p in partitions:
            self.store.drop_partition(p.partition)

    def process(self, msg) -> None:
        try:
            event = self.codec.decode(msg.topic(), msg.value())
        except PoisonMessage as exc:
            self.producer.produce(config.FRAUD_DLQ, key=msg.key(), value=msg.value(),
                                  headers={"x-original-topic": msg.topic(), "x-error": str(exc)[:500]})
            return
        customer = event["payer_id"]
        profile = self.store.get(msg.partition(), customer)
        if event["payment_id"] in profile.seen:
            return  # the outbox relay may send an event twice
        decision, points, reasons = evaluate(profile, event)
        self.store.put(msg.partition(), customer, profile)
        value = self.codec.encode(config.DECISIONS, {
            # Derived from the payment id, so a repeated decision always has the same id
            "event_id": str(uuid.uuid5(uuid.NAMESPACE_OID, f"decision:{event['payment_id']}")),
            "payment_id": event["payment_id"],
            "payer_id": customer,
            "decision": decision,
            "score": points,
            "reasons": reasons,
            "decided_by": "ENGINE",
            "event_time_ms": int(time.time() * 1000),
        })
        self.producer.produce(config.DECISIONS, key=customer, value=value)
        DECIDED.labels(decision).inc()
        for rule in reasons:
            RULE_HITS.labels(rule).inc()

    def process_batch(self, messages) -> bool:
        """Returns False if the transaction was rolled back; the messages are then read again."""
        self.producer.begin_transaction()
        try:
            for msg in messages:
                self.process(msg)
            for partition, customer, raw in self.store.staged():
                self.producer.produce(config.FRAUD_STATE, key=customer, value=raw, partition=partition)
            # The offsets travel inside the transaction. The group metadata lets Kafka reject
            # a "zombie" worker that lost its partitions but doesn't know it yet.
            self.producer.send_offsets_to_transaction(
                next_offsets(messages), self.consumer.consumer_group_metadata(), 30)
            self.commit()
        except KafkaException as exc:
            if not exc.args[0].txn_requires_abort():
                raise  # fatal, for example fenced by a newer worker: stop and restart clean
            ABORTED.inc()
            self.store.rollback()
            self.producer.abort_transaction(30)
            self.rewind(messages)
            return False
        self.store.commit()
        return True

    def commit(self) -> None:
        while True:
            try:
                return self.producer.commit_transaction(30)
            except KafkaException as exc:
                if not exc.args[0].retriable():
                    raise

    def rewind(self, messages) -> None:
        first: dict[tuple[str, int], int] = {}
        for m in messages:
            first.setdefault((m.topic(), m.partition()), m.offset())
        for (topic, partition), offset in first.items():
            try:
                self.consumer.seek(TopicPartition(topic, partition, offset))
            except KafkaException:
                pass  # no longer ours: the new owner continues from the committed offset

    def run(self, shutdown, log) -> None:
        self.producer.init_transactions(60)  # also ends any transaction a crashed run left open
        self.consumer.subscribe([config.RESERVED], on_assign=self.on_assign, on_revoke=self.on_revoke)
        log.info("fraud engine ready")
        try:
            while shutdown.running:
                batch = []
                for msg in self.consumer.consume(BATCH_SIZE, BATCH_WAIT):
                    if not msg.error():
                        batch.append(msg)
                    elif msg.error().fatal():
                        raise KafkaException(msg.error())
                    else:
                        log.warning("kafka: %s", msg.error())
                if batch:
                    with BATCH_SECONDS.time():
                        if not self.process_batch(batch):
                            log.warning("transaction rolled back, reading %d messages again", len(batch))
        finally:
            self.consumer.close()


def next_offsets(messages) -> list[TopicPartition]:
    latest = {(m.topic(), m.partition()): m.offset() + 1 for m in messages}
    return [TopicPartition(t, p, o) for (t, p), o in latest.items()]


def main() -> None:
    log = kafka.setup("fraud-engine")
    engine = FraudEngine(
        consumer=kafka.consumer("fraud-engine", **{"enable.auto.commit": False}),
        producer=kafka.producer(**{
            # Must be unique per running worker, and stay the same when that worker restarts
            "transactional.id": f"fraud-engine-{config.INSTANCE_ID}",
            "transaction.timeout.ms": 30_000,
        }),
        codec=Codec(),
    )
    engine.run(kafka.Shutdown(), log)


if __name__ == "__main__":
    main()
