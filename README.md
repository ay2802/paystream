# PayStream

[![Real Kafka test](https://github.com/ayushyadavvv/paystream/actions/workflows/real-kafka.yml/badge.svg)](https://github.com/ayushyadavvv/paystream/actions/workflows/real-kafka.yml)

An event-driven payment platform with real-time fraud detection, written in Python on Apache Kafka.

A payment request enters through an HTTP API. The ledger puts the money on hold, a stateful stream
processor scores the payment for fraud, and the ledger then moves the money or gives it back.
You can kill any service at any moment without losing or duplicating money.

```mermaid
flowchart LR
    C[Client] -->|HTTP + Idempotency-Key| API
    API -->|payment + event, one transaction| DB[(PostgreSQL)]
    DB --> R[Outbox relay]
    R -->|payments.requested| L[Ledger]
    L -->|hold, settle, release| DB
    R -->|payments.reserved| F[Fraud engine]
    F -->|fraud.decisions| L
    F <-->|profiles| S[(fraud.state.changelog)]
    L -.->|failures| T[Retry topics] -.-> L
    T -.-> D[Dead-letter queue]
    R -->|payments.completed| X[Other systems]
```

## Proof that it works

Every push starts 3 real Kafka brokers on GitHub Actions, sends 3,000 payments, kills the fraud engine and stops
a broker midway, then checks that no money was lost and that Kafka holds one fraud decision per payment.
Open the **Actions** tab to see it, or press **Run workflow** there to start it yourself.

### Tested with 10 lakh (1 million) payments

[One run](https://github.com/ayushyadavvv/paystream/actions/runs/51625198240) on a single 4-core GitHub Actions
machine, with 3 Kafka brokers, the fraud engine killed partway and a broker stopped for 90 seconds:

| Measure | Result |
|---|---|
| Payments | 1,000,000 |
| Time | 78.4 minutes (213 payments per second) |
| Time per payment (p50 / p95 / p99) | 6.5s / 36.4s / 38.1s, including queueing |
| Money checks | all 8 passed |

The money and the fraud are simulated. Run it yourself from **Actions → Million payment load test**.

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) with about 4 GB of memory
available to it, and Python 3.11 or newer for the simulator.

```bash
docker compose up --build -d     # the first start downloads images and takes a few minutes
docker compose ps -a             # wait until "setup" has exited with code 0
```

**Only 8 GB of memory?** Use one broker instead of three:
`docker compose -f docker-compose.yml -f docker-compose.light.yml up --build -d`

**On Windows** you can instead double-click `run_real_kafka.bat`. It uses the light setup, sends payments, kills the
fraud engine halfway and audits the result.

Create a virtual environment and send some traffic:

```bash
python -m venv .venv
.venv\Scripts\activate           # Windows
source .venv/bin/activate        # Mac or Linux
pip install -r requirements.txt
python -m paystream.simulator --payments 2000 --rate 40
```

| Open | What it shows |
|---|---|
| http://localhost:8000 | Live dashboard, with a review queue where you are the fraud analyst |
| http://localhost:8000/docs | API documentation you can try in the browser |
| http://localhost:8080 | Kafka UI: topics, messages, consumer lag |
| http://localhost:9090 | Prometheus metrics, for example `rate(fraud_decisions_total[1m])` |

Then audit the money. Every line should say PASS:

```bash
docker compose exec api python -m paystream.verify
```

To stop and erase everything: `docker compose down -v`

## Break it on purpose

Run these while the simulator is going, then run the audit again.

```bash
docker compose kill -s SIGKILL ledger && docker compose up -d ledger    # crash a service
docker compose stop kafka-2                                             # lose a broker: 2 of 3 is enough
docker compose restart postgres                                         # lose the database for a moment
docker compose up -d --scale fraud-engine=3 --scale ledger=3            # scale out, watch the rebalance
docker compose exec api python -m paystream.dlq inject                  # send a corrupt message
docker compose exec api python -m paystream.dlq list                    # and find it in the DLQ
```

## Where each idea lives

| Idea | Problem it solves | File |
|---|---|---|
| Idempotency key | A client retries and would pay twice | `api.py` |
| Transactional outbox | A crash between the database write and the Kafka write loses an event | `db.py`, `outbox_relay.py` |
| Saga with compensation | No transaction spans several services | `ledger/service.py` |
| Inbox (idempotent consumer) | Kafka delivers a message again after a crash | `ledger/service.py` |
| Exactly-once stream processing | A crash duplicates output or counts a payment twice | `fraud/engine.py` |
| State store and changelog topic | A worker's memory is lost when it dies or moves | `fraud/state.py` |
| Event time | Late or replayed events give wrong answers | `fraud/rules.py` |
| Retry topics and DLQ | One bad message blocks all those behind it | `ledger/worker.py` |
| Avro and Schema Registry | One team changes a message and breaks another | `codec.py`, `schemas/` |
| Partition key | Events of one customer are handled out of order | the key is always `payer_id` |

## Read the code in this order

1. `fraud/rules.py`: plain Python, no Kafka
2. `api.py` and `schema.sql`: how a payment starts
3. `outbox_relay.py`: a simple producer
4. `ledger/service.py`, then `ledger/worker.py`: a consumer, and what to do when it fails
5. `fraud/state.py`, then `fraud/engine.py`: the hard part, Kafka transactions

## Tests

```bash
docker compose up -d postgres
docker compose exec postgres createdb -U paystream paystream_test
pytest
```

**Chaos test.** It starts two copies of each worker, kills one at random every few seconds, makes 2% of ledger
events fail, replays the dead letters and audits the result. Some payments may end as EXPIRED: when workers die faster
than Kafka notices (10 seconds), the decision comes too late and the money goes back to the payer. It needs an empty database:

```bash
docker compose exec postgres createdb -U paystream chaos
# Windows PowerShell:  $env:DATABASE_URL="postgresql://paystream:paystream@localhost:5433/chaos"
export DATABASE_URL=postgresql://paystream:paystream@localhost:5433/chaos
docker compose stop api          # frees port 8000
python -m dev.chaos
```

This uses the mock cluster built into the Kafka client library. It has no real transaction isolation, so the
exactly-once guarantee itself is only proven on real Kafka. To do that, start from a clean stack
(`docker compose down -v`, then `up`), run the simulator, break things as above, and run `paystream.verify`,
which also counts the committed decisions in Kafka.

## Questions an interviewer may ask

**If the fraud engine is exactly-once, why does the ledger need an inbox?**
Kafka transactions cover only Kafka. The ledger writes to PostgreSQL, so a crash after the database commit but
before the offset commit means the event comes again. The inbox makes the second time harmless.

**Why not write to Kafka directly from the API?**
The API could crash between the two writes, leaving a payment nobody hears about, or an event for a payment
that doesn't exist. The outbox turns two writes into one.

**What limits the throughput?**
Partitions cap the number of parallel workers (4 here). The single relay is the next limit. A common
replacement is change data capture with Debezium.

**What happens if one customer is extremely active?**
All their events go to one partition, a "hot key". Ordering per customer is worth that cost here.

**Why not Kafka Streams or Flink?**
Kafka Streams is only for Java and Scala. Flink suits larger state. Building the pattern by hand shows how both
work inside.

## Known limits

This is a learning and portfolio project, not a bank.

- No login, TLS or access control. `/review` in particular would need them.
- The API and ledger share one database. Larger teams would split them.
- Fraud profiles live in memory. Millions of customers would need an on-disk store such as RocksDB.
- Fraud thresholds are hand-picked, and the simulator's fraud is easier to spot than the real thing.
- The first five payments of a burst get through before the velocity rule triggers.
