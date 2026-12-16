
CREATE TABLE messaging_interruption_outbox (
    message_id UUID PRIMARY KEY REFERENCES message(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    kind VARCHAR(8) NOT NULL CHECK (kind IN ('MESSAGE', 'REQUEST')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    claimed_until TIMESTAMPTZ,
    claim_id UUID,
    finished_at TIMESTAMPTZ
);

CREATE INDEX idx_messaging_interruption_pending
    ON messaging_interruption_outbox(created_at, message_id) WHERE finished_at IS NULL;

CREATE INDEX idx_messaging_interruption_retention ON messaging_interruption_outbox(created_at);
