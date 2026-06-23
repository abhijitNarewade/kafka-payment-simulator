CREATE TABLE IF NOT EXISTS payment_event_store (
    sequence_id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR(80) NOT NULL UNIQUE,
    payment_id VARCHAR(80) NOT NULL,
    event_type VARCHAR(80) NOT NULL,
    event_payload JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_event_store_payment_id ON payment_event_store(payment_id);
CREATE INDEX IF NOT EXISTS idx_event_store_type ON payment_event_store(event_type);

CREATE TABLE IF NOT EXISTS payment_projection (
    payment_id VARCHAR(80) PRIMARY KEY,
    payment_type VARCHAR(20) NOT NULL,
    payment_status VARCHAR(80) NOT NULL,
    amount NUMERIC(18, 2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    debtor_account VARCHAR(32) NOT NULL,
    creditor_account VARCHAR(32) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
