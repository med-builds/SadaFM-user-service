CREATE TABLE messaging_event_outbox (
    user_id UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    revision BIGINT NOT NULL CHECK (revision > 0),
    kind VARCHAR(32) NOT NULL CHECK (kind IN (
        'MESSAGE_CREATED', 'READ_CHANGED', 'REQUEST_CREATED', 'REQUEST_CHANGED', 'RESTRICTION_CHANGED'
    )),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at TIMESTAMPTZ,
    PRIMARY KEY (user_id, revision)
);

CREATE INDEX idx_messaging_event_unpublished
    ON messaging_event_outbox (created_at, user_id, revision) WHERE published_at IS NULL;
CREATE INDEX idx_messaging_event_published
    ON messaging_event_outbox (published_at) WHERE published_at IS NOT NULL;
