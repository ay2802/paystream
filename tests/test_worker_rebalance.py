"""A retry partition that is paused during a rebalance must start again afterwards.

Found by the chaos test: the client remembers a pause even after the partition is taken
away and given back, so half of the delayed messages were never read.
"""

import threading
import time

from dev.local_cluster import LocalCluster
from paystream import config, kafka
from paystream.ledger import worker


def wait_until(condition, seconds):
    end = time.monotonic() + seconds
    while not condition() and time.monotonic() < end:
        time.sleep(0.1)


def test_paused_partition_survives_a_rebalance(monkeypatch):
    class Running:
        running = True

    received = set()

    def start():
        w = worker.LedgerWorker()
        w.handle = lambda msg: received.add(msg.value())
        w.with_database = lambda *_: 0
        thread = threading.Thread(target=w.run, daemon=True)
        thread.start()
        return w, thread

    def stop(w, thread):
        w.shutdown.running = False
        thread.join(15)

    with LocalCluster() as cluster:
        monkeypatch.setattr(config, "BOOTSTRAP", cluster.bootstrap)
        monkeypatch.setattr(worker, "Codec", lambda: None)
        monkeypatch.setattr(kafka, "Shutdown", Running)
        retry_topic = config.LEDGER_RETRIES[0][0]
        cluster.create_topics([*worker.HANDLERS, *(t for t, _ in config.LEDGER_RETRIES)])

        first = start()
        due = str(time.time() + 12)
        kafka.send_all(kafka.producer(), [
            {"topic": retry_topic, "key": str(i), "value": str(i), "headers": {"x-not-before": due}}
            for i in range(100)])
        wait_until(lambda: len(first[0].paused) == 4, 11)
        assert len(first[0].paused) == 4
        second = start()  # forces a rebalance while everything is paused
        wait_until(lambda: not first[0].paused, 20)
        stop(*second)
        wait_until(lambda: len(received) == 100, 40)
        stop(*first)
    assert len(received) == 100
