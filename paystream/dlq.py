"""Dead-letter queue tool.

    python -m paystream.dlq list      show what failed and why
    python -m paystream.dlq replay    send failed messages back, after you fixed the cause
    python -m paystream.dlq inject    put a corrupt message on a topic, to see the DLQ work
"""

import argparse

from . import config, kafka


def read(group: str, commit: bool):
    """Yield DLQ messages until none arrive for a few seconds."""
    c = kafka.consumer(group, **{"enable.auto.commit": False})
    c.subscribe([config.LEDGER_DLQ])
    first = True
    try:
        while (msg := c.poll(15 if first else 3)) is not None:
            if msg.error():
                continue
            first = False
            yield msg, {k: (v or b"").decode() for k, v in msg.headers() or []}
            if commit:
                c.commit(msg, asynchronous=False)
    finally:
        c.close()


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("command", choices=["list", "replay", "inject"])
    command = args.parse_args().command
    producer = kafka.producer()
    if command == "inject":
        kafka.send_all(producer, [{"topic": config.REQUESTED, "key": "acc-0001", "value": b"this is not avro"}])
        print(f"sent a corrupt message to {config.REQUESTED}")
        return
    count = 0
    # "list" never commits, so it can be repeated. "replay" remembers what it has sent back.
    for msg, headers in read(f"dlq-{command}", commit=command == "replay"):
        count += 1
        print(f"{msg.topic()}[{msg.partition()}]@{msg.offset()} from {headers.get('x-original-topic')}: "
              f"{headers.get('x-error')}")
        if command == "replay":
            kafka.send_all(producer, [{"topic": headers["x-original-topic"], "key": msg.key(), "value": msg.value()}])
    print(f"{count} message(s) {'sent back' if command == 'replay' else 'found'}")


if __name__ == "__main__":
    main()
