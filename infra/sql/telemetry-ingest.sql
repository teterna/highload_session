CREATE TABLE IF NOT EXISTS telemetry_offsets (
    partition_id INT PRIMARY KEY,
    last_offset  BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS connector_state (
    partition_id INT  NOT NULL,
    connector_id TEXT NOT NULL,
    status       TEXT NOT NULL,
    PRIMARY KEY (partition_id, connector_id)
);

CREATE TABLE IF NOT EXISTS outbox (
    id         BIGSERIAL PRIMARY KEY,
    topic      TEXT NOT NULL,
    msg_key    TEXT NOT NULL,
    payload    TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP,
    sent_at    TIMESTAMP
);
