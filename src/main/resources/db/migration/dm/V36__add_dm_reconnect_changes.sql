ALTER TABLE dm_schema.dm_conversations ADD COLUMN last_change_sequence BIGINT NOT NULL DEFAULT 0;

CREATE TABLE dm_schema.dm_thread_changes (
    conversation_id UUID NOT NULL REFERENCES dm_schema.dm_conversations(id) ON DELETE CASCADE,
    sequence BIGINT NOT NULL,
    kind TEXT NOT NULL,
    message_id UUID,
    audience_user_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (conversation_id, sequence)
);

CREATE INDEX idx_dm_thread_changes_retention ON dm_schema.dm_thread_changes (created_at, conversation_id, sequence);

ALTER TABLE dm_schema.dm_messages ADD COLUMN client_payload_hash VARCHAR(64);
