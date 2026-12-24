CREATE TABLE IF NOT EXISTS accounts (
    id            text PRIMARY KEY,
    balance_paise bigint NOT NULL CHECK (balance_paise >= 0),
    held_paise    bigint NOT NULL DEFAULT 0 CHECK (held_paise >= 0),
    CHECK (held_paise <= balance_paise)
);

CREATE TABLE IF NOT EXISTS payments (
    id              uuid PRIMARY KEY,
    idempotency_key text NOT NULL,
    payer_id        text NOT NULL REFERENCES accounts(id),
    payee_id        text NOT NULL REFERENCES accounts(id),
    amount_paise    bigint NOT NULL CHECK (amount_paise > 0),
    device_id       text NOT NULL,
    lat             double precision NOT NULL,
    lon             double precision NOT NULL,
    status          text NOT NULL DEFAULT 'PENDING' CHECK (status IN
        ('PENDING', 'RESERVED', 'IN_REVIEW', 'SETTLED', 'DECLINED', 'EXPIRED', 'REJECTED')),
    score           int,
    reasons         text[] NOT NULL DEFAULT '{}',
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CHECK (payer_id <> payee_id),
    UNIQUE (payer_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS payments_open ON payments (updated_at) WHERE status IN ('RESERVED', 'IN_REVIEW');
CREATE INDEX IF NOT EXISTS payments_unfinished ON payments (id) WHERE status IN ('PENDING', 'RESERVED');
CREATE INDEX IF NOT EXISTS payments_recent ON payments (created_at DESC);

-- Double-entry ledger: every settled payment has one debit and one credit that sum to zero.
CREATE TABLE IF NOT EXISTS ledger_entries (
    payment_id   uuid NOT NULL REFERENCES payments(id),
    account_id   text NOT NULL REFERENCES accounts(id),
    amount_paise bigint NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (payment_id, account_id)
);

-- Outbox: events waiting to be published. Written in the same transaction as the business change.
CREATE TABLE IF NOT EXISTS outbox (
    id           bigserial PRIMARY KEY,
    topic        text NOT NULL,
    key          text NOT NULL,
    payload      jsonb NOT NULL,
    published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_waiting ON outbox (id) WHERE published_at IS NULL;

-- Inbox: ids of events already handled, so a redelivered event has no effect.
CREATE TABLE IF NOT EXISTS inbox (
    event_id   text PRIMARY KEY,
    handled_at timestamptz NOT NULL DEFAULT now()
);
