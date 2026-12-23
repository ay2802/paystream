import os

import psycopg
import pytest

URL = os.getenv("TEST_DATABASE_URL", "postgresql://paystream:paystream@localhost:5433/paystream_test")
os.environ["DATABASE_URL"] = URL  # must be set before paystream.config is imported


@pytest.fixture
def conn():
    """A clean database with three accounts holding 1000 rupees each."""
    from paystream import db

    try:
        connection = db.connect()
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL is not running")
    with connection:
        connection.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
        db.create_tables()
        db.seed_accounts(3, 100_000)
        yield connection
