-- payment_db

CREATE TABLE payments (
    id         UUID PRIMARY KEY,
    booking_id UUID NOT NULL UNIQUE,          -- one payment per booking (also protects from duplicates)
    user_id    TEXT NOT NULL,
    amount     NUMERIC(10,2) NOT NULL,
    status     TEXT NOT NULL,                 -- SUCCEEDED / FAILED / REFUNDED
    reason     TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP
);

CREATE TABLE outbox (
    id         BIGSERIAL PRIMARY KEY,
    topic      TEXT NOT NULL,
    msg_key    TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP,
    sent_at    TIMESTAMP
);
CREATE INDEX idx_outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

CREATE TABLE processed_events (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP
);
