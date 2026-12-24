"""One-time setup: python -m paystream.setup"""

from . import config, db, kafka

if __name__ == "__main__":
    kafka.create_topics()
    db.create_tables()
    db.seed_accounts(config.ACCOUNTS)
    print(f"setup finished: topics, tables and {config.ACCOUNTS} demo accounts are ready")
