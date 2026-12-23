"""PostgreSQL access and the transactional outbox helper."""

from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from . import config


def connect() -> psycopg.Connection:
    # autocommit=True means transactions are always explicit: `with conn.transaction():`
    return psycopg.connect(config.DATABASE_URL, autocommit=True, connect_timeout=5)


def create_tables() -> None:
    with connect() as conn:
        conn.execute((Path(__file__).parent / "schema.sql").read_text())


def seed_accounts(count: int = 200, balance_paise: int = 50_000_000) -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO accounts (id, balance_paise) VALUES (%s, %s) ON CONFLICT DO NOTHING",
            [(f"acc-{i:04d}", balance_paise) for i in range(count)],
        )


def add_to_outbox(conn: psycopg.Connection, topic: str, key: str, payload: dict) -> None:
    """Call this inside the transaction that makes the business change."""
    conn.execute("INSERT INTO outbox (topic, key, payload) VALUES (%s, %s, %s)", (topic, key, Jsonb(payload)))
