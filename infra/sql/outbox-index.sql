CREATE INDEX IF NOT EXISTS idx_outbox_unsent ON outbox (id) WHERE sent_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_outbox_unsent_key ON outbox (topic, msg_key, id) WHERE sent_at IS NULL;
