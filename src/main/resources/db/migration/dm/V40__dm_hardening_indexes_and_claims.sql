-- 1. Prevent voice-note object key reuse across multiple DM messages.
CREATE UNIQUE INDEX IF NOT EXISTS idx_dm_messages_media_object_key_unique
    ON dm_schema.dm_messages (media_object_key)
    WHERE media_object_key IS NOT NULL;

-- 2. Support indexed batched tombstone purging without full-table scans on dm_messages.
CREATE INDEX IF NOT EXISTS idx_dm_messages_deleted_at
    ON dm_schema.dm_messages (deleted_at)
    WHERE deleted_at IS NOT NULL;

-- 3. Keep DM room invitation deduplication claims strictly inside dm_schema (zero cross-schema writes).
CREATE TABLE IF NOT EXISTS dm_schema.dm_room_invitation_claims (
    recipient_id UUID NOT NULL,
    room_id UUID NOT NULL,
    claimed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (recipient_id, room_id)
);
