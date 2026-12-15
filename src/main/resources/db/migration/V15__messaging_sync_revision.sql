CREATE TABLE messaging_sync_revision (
    user_id UUID PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    revision BIGINT NOT NULL CHECK (revision > 0)
);
