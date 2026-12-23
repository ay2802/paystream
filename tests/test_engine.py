"""Transaction logic of the fraud engine, using fakes so that failures can be forced."""

import json

import pytest
from confluent_kafka import KafkaException

from paystream import config
from paystream.codec import PoisonMessage
from paystream.fraud.engine import FraudEngine


class FakeError:
    def __init__(self, abort=False, retry=False):
        self.abort, self.retry = abort, retry

    def txn_requires_abort(self):
        return self.abort

    def retriable(self):
        return self.retry


class FakeProducer:
    def __init__(self):
        self.open, self.committed, self.commit_errors = [], [], []

    def begin_transaction(self):
        self.open = []

    def produce(self, topic, key=None, value=None, **_):
        self.open.append((topic, value))

    def send_offsets_to_transaction(self, offsets, *_):
        self.open.append(("offsets", [(o.partition, o.offset) for o in offsets]))

    def commit_transaction(self, _):
        if self.commit_errors:
            raise KafkaException(self.commit_errors.pop(0))
        self.committed += self.open

    def abort_transaction(self, _):
        self.open = []

    def topic(self, name):
        return [v for t, v in self.committed if t == name]


class FakeConsumer:
    def __init__(self):
        self.seeks = []

    def consumer_group_metadata(self):
        return None

    def seek(self, tp):
        self.seeks.append((tp.partition, tp.offset))


class JsonCodec:
    def encode(self, _, value):
        return json.dumps(value)

    def decode(self, _, data):
        if data == b"bad":
            raise PoisonMessage("bad")
        return json.loads(data)


class Msg:
    def __init__(self, offset, payment="p1", raw=None):
        self._offset = offset
        self._value = raw or json.dumps({
            "payment_id": payment, "payer_id": "alice", "amount_paise": 100, "device_id": "d",
            "lat": 0.0, "lon": 0.0, "event_time_ms": 1000 + offset * 60_000}).encode()

    def topic(self):
        return config.RESERVED

    def partition(self):
        return 0

    def offset(self):
        return self._offset

    def key(self):
        return b"alice"

    def value(self):
        return self._value


@pytest.fixture
def engine():
    e = FraudEngine(FakeConsumer(), FakeProducer(), JsonCodec())
    e.store.add_partition(0, {})
    return e


def test_output_state_and_offsets_commit_together(engine):
    assert engine.process_batch([Msg(0, "p1"), Msg(1, "p2")])
    assert len(engine.producer.topic(config.DECISIONS)) == 2
    assert len(engine.producer.topic(config.FRAUD_STATE)) == 1  # one customer, one new profile
    assert engine.producer.topic("offsets") == [[(0, 2)]]


def test_abort_undoes_everything_and_reads_again(engine):
    engine.producer.commit_errors = [FakeError(abort=True)]
    batch = [Msg(5, "p1"), Msg(6, "p2")]
    assert not engine.process_batch(batch)
    assert engine.producer.committed == []
    assert engine.store.get(0, "alice").count == 0  # the profile forgot the failed attempt
    assert engine.consumer.seeks == [(0, 5)]
    assert engine.process_batch(batch)
    assert engine.store.get(0, "alice").count == 2  # counted once, not twice


def test_commit_timeout_is_retried(engine):
    engine.producer.commit_errors = [FakeError(retry=True)]
    assert engine.process_batch([Msg(0)])


def test_fenced_worker_stops(engine):
    engine.producer.commit_errors = [FakeError()]
    with pytest.raises(KafkaException):
        engine.process_batch([Msg(0)])


def test_duplicate_payment_gets_one_decision(engine):
    engine.process_batch([Msg(0, "same")])
    engine.process_batch([Msg(1, "same")])
    assert len(engine.producer.topic(config.DECISIONS)) == 1


def test_bad_message_goes_to_dlq_and_the_rest_continue(engine):
    assert engine.process_batch([Msg(0, raw=b"bad"), Msg(1, "ok")])
    assert engine.producer.topic(config.FRAUD_DLQ) == [b"bad"]
    assert len(engine.producer.topic(config.DECISIONS)) == 1
