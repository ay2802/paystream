"""All settings in one place. Every value can be overridden by an environment variable."""

import os
import socket

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://paystream:paystream@localhost:5433/paystream")
INSTANCE_ID = os.getenv("INSTANCE_ID", socket.gethostname())
METRICS_PORT = int(os.getenv("METRICS_PORT", "0"))  # 0 = metrics off

ACCOUNTS = int(os.getenv("ACCOUNTS", "200"))
PARTITIONS = int(os.getenv("PARTITIONS", "4"))
REPLICATION = int(os.getenv("REPLICATION", "3"))

# Topics
REQUESTED = "payments.requested"  # a client asked to pay
RESERVED = "payments.reserved"  # the money is on hold, ready for a fraud check
DECISIONS = "fraud.decisions"  # APPROVE / REVIEW / DECLINE
COMPLETED = "payments.completed"  # final outcome, for any downstream system
FRAUD_STATE = "fraud.state.changelog"  # compacted backup of the fraud engine's memory
FRAUD_DLQ = "fraud.dlq"
LEDGER_DLQ = "ledger.dlq"
# Retry topics, each with a longer delay than the last: (topic, delay in seconds)
LEDGER_RETRIES = [
    ("ledger.retry.1", float(os.getenv("RETRY_1_SECONDS", "5"))),
    ("ledger.retry.2", float(os.getenv("RETRY_2_SECONDS", "30"))),
]

# Saga timeouts: a hold must never lock a customer's money forever
HOLD_TIMEOUT_SECONDS = float(os.getenv("HOLD_TIMEOUT_SECONDS", "120"))
REVIEW_TIMEOUT_SECONDS = float(os.getenv("REVIEW_TIMEOUT_SECONDS", "86400"))

# Lets the simulator set the time of a payment, so it can squeeze hours of customer
# behaviour into a minute. Never enable this for real clients: they could dodge the rules.
SIMULATION_MODE = os.getenv("SIMULATION_MODE", "0") == "1"

# Chaos testing: chance (0 to 1) that the ledger raises an artificial error
FAULT_RATE = float(os.getenv("FAULT_RATE", "0"))
