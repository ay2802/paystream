"""Customer profiles held in memory and backed up to a compacted Kafka topic.

This is what Kafka Streams does inside its state stores, written out so you can see it:
  * each input partition has its own store, so scaling out splits the memory too
  * changes are staged first, and only become real if the Kafka transaction commits
  * a worker that takes over a partition rebuilds the store from the changelog topic
"""

import json
import time

from confluent_kafka import KafkaError, KafkaException, TopicPartition

from .. import config, kafka
from .rules import Profile

RESTORE_TIMEOUT = 120


class StateStore:
    def __init__(self):
        self._committed: dict[int, dict[str, str]] = {}  # partition -> customer -> profile as JSON
        self._staged: dict[tuple[int, str], str] = {}

    def add_partition(self, partition: int, data: dict[str, str]) -> None:
        self._committed[partition] = data

    def drop_partition(self, partition: int) -> None:
        self._committed.pop(partition, None)

    def get(self, partition: int, customer: str) -> Profile:
        raw = self._staged.get((partition, customer)) or self._committed[partition].get(customer)
        return Profile(**json.loads(raw)) if raw else Profile()

    def put(self, partition: int, customer: str, profile: Profile) -> None:
        self._staged[(partition, customer)] = json.dumps(profile.to_dict(), separators=(",", ":"))

    def staged(self) -> list[tuple[int, str, str]]:
        return [(p, customer, raw) for (p, customer), raw in self._staged.items()]

    def commit(self) -> None:
        for (partition, customer), raw in self._staged.items():
            self._committed[partition][customer] = raw
        self._staged.clear()

    def rollback(self) -> None:
        self._staged.clear()


def restore(partition: int) -> dict[str, str]:
    """Rebuild one partition's profiles by reading its changelog from the start."""
    start = TopicPartition(config.FRAUD_STATE, partition, 0)
    # The true end of the log, including a transaction that a crashed worker left open.
    # We must read up to there, or we could miss a change that is about to be committed.
    probe = kafka.consumer("fraud-restore", **{"isolation.level": "read_uncommitted", "enable.auto.commit": False})
    try:
        low, end = probe.get_watermark_offsets(start, timeout=30, cached=False)
    finally:
        probe.close()
    if low >= end:
        return {}

    data: dict[str, str] = {}
    start.offset = low
    reader = kafka.consumer("fraud-restore", **{"enable.partition.eof": True, "enable.auto.commit": False})
    reader.assign([start])
    deadline = time.monotonic() + RESTORE_TIMEOUT
    try:
        while time.monotonic() < deadline:
            msg = reader.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    raise KafkaException(msg.error())
                if msg.offset() >= end:
                    return data
                continue  # end of committed data, but a transaction is still open: wait for it
            data[msg.key().decode()] = msg.value().decode()
            if msg.offset() + 1 >= end:
                return data
    finally:
        reader.close()
    raise TimeoutError(f"could not restore state for partition {partition}")
