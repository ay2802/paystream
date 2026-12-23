"""One-time setup: python -m paystream.setup"""

from . import db, kafka

if __name__ == "__main__":
    kafka.create_topics()
    db.create_tables()
    db.seed_accounts()
    print("setup finished: topics, tables and 200 demo accounts are ready")
