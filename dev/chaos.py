"""Chaos test: kill services at random under load, then prove that no money was lost.

    python -m dev.chaos                  uses the built-in stand-in for Kafka
    KAFKA_BOOTSTRAP=... python -m dev.chaos --external    uses a real cluster

It needs an EMPTY PostgreSQL database in DATABASE_URL and creates its own tables there.
"""

import argparse
import contextlib
import os
import random
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).parent.parent
LOGS = ROOT / ".logs"
SERVICES = {
    "api": ["uvicorn", "paystream.api:app", "--port", "8000", "--log-level", "warning"],
    "relay-1": ["paystream.outbox_relay"],
    "relay-2": ["paystream.outbox_relay"],
    "fraud-1": ["paystream.fraud.engine"],
    "fraud-2": ["paystream.fraud.engine"],
    "ledger-1": ["paystream.ledger.worker"],
    "ledger-2": ["paystream.ledger.worker"],
}


def start(name: str, env: dict) -> subprocess.Popen:
    with open(LOGS / f"{name}.log", "a") as out:
        return subprocess.Popen([sys.executable, "-m", *SERVICES[name]], cwd=ROOT, stdout=out, stderr=out,
                                env={**env, "INSTANCE_ID": name})


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("--external", action="store_true")
    args.add_argument("--payments", type=int, default=1500)
    args.add_argument("--rate", type=float, default=40)
    args.add_argument("--kill-every", type=float, default=4, help="seconds; 0 = never")
    args.add_argument("--fault-rate", type=float, default=0.02)
    args.add_argument("--seed", type=int, default=7)
    a = args.parse_args()
    LOGS.mkdir(exist_ok=True)
    for old in LOGS.glob("*.log"):
        old.unlink()

    # Imported here so that the settings below can come from the environment
    from dev.local_cluster import LocalCluster
    from paystream import config, db, kafka

    with db.connect() as conn:
        if conn.execute("SELECT to_regclass('payments')").fetchone()[0] and conn.execute(
                "SELECT count(*) FROM payments").fetchone()[0]:
            sys.exit("this database already has payments in it; use an empty one")
    db.create_tables()
    db.seed_accounts()

    with contextlib.nullcontext() if a.external else LocalCluster() as local:
        env = {**os.environ, "PYTHONUNBUFFERED": "1", "SIMULATION_MODE": "1", "FAULT_RATE": str(a.fault_rate),
               "RETRY_1_SECONDS": "1", "RETRY_2_SECONDS": "3", "HOLD_TIMEOUT_SECONDS": "60"}
        if local:
            env |= {"KAFKA_BOOTSTRAP": local.bootstrap, "SCHEMA_REGISTRY_URL": local.registry_url}
            local.create_topics([config.REQUESTED, config.RESERVED, config.DECISIONS, config.COMPLETED,
                                 config.FRAUD_STATE, config.FRAUD_DLQ, config.LEDGER_DLQ,
                                 *(t for t, _ in config.LEDGER_RETRIES)])
        else:
            kafka.create_topics()

        running = {name: start(name, env) for name in SERVICES}
        rng, kills = random.Random(a.seed), 0
        try:
            sim = subprocess.Popen(
                [sys.executable, "-m", "paystream.simulator", "--payments", str(a.payments),
                 "--rate", str(a.rate), "--seed", str(a.seed), "--wait", "150"], cwd=ROOT, env=env)
            load_ends = time.monotonic() + a.payments / a.rate
            next_kill = time.monotonic() + 8
            while sim.poll() is None:
                time.sleep(0.2)
                if a.kill_every and next_kill < time.monotonic() < load_ends:
                    victim = rng.choice(list(running))
                    running[victim].kill()  # SIGKILL: no chance to clean up
                    print(f"  killed {victim}", flush=True)
                    kills += 1
                    next_kill = time.monotonic() + a.kill_every
                for name, process in running.items():  # act as the supervisor
                    if process.poll() is not None:
                        running[name] = start(name, env)
            time.sleep(6)  # let the last retries and events drain
            # Injected faults can push an event through every retry into the DLQ. Do what an operator would.
            subprocess.run([sys.executable, "-m", "paystream.dlq", "replay"], cwd=ROOT, env=env, check=False)
            time.sleep(8)
            print(f"\n{kills} processes were killed. Auditing:")
            # The stand-in can't hide aborted transactions, so the Kafka check needs a real cluster
            audit = [sys.executable, "-m", "paystream.verify"] + ([] if a.external else ["--skip-kafka"])
            result = subprocess.run(audit, cwd=ROOT, env=env, check=False).returncode or sim.returncode
        finally:
            for process in running.values():
                process.terminate()
            for process in running.values():
                try:
                    process.wait(15)
                except subprocess.TimeoutExpired:
                    process.kill()
    sys.exit(result)


if __name__ == "__main__":
    main()
