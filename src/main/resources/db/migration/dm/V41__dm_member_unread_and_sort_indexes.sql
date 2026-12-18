-- Denormalize per-member unread counts and inbox sort timestamp so paginated inbox reads and unread badge queries
-- avoid per-row correlated COUNT(*) subqueries and sort steps on Hikari max=3 / 0.1 vCPU.

ALTER TABLE dm_schema.dm_conversation_members
    ADD COLUMN IF NOT EXISTS unread_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS sort_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

UPDATE dm_schema.dm_conversation_members m
SET sort_at = c.last_message_at,
    unread_count = (
        SELECT COUNT(*)::integer
        FROM dm_schema.dm_messages msg
        WHERE msg.conversation_id = m.conversation_id
          AND msg.sender_id <> m.user_id
          AND msg.deleted_at IS NULL
          AND NOT (m.user_id = ANY(msg.hidden_for_user_ids))
          AND (m.last_read_at IS NULL OR (msg.created_at, msg.id) > (m.last_read_at, m.last_read_message_id))
    )
FROM dm_schema.dm_conversations c
WHERE c.id = m.conversation_id;

CREATE INDEX IF NOT EXISTS idx_dm_members_inbox_order
    ON dm_schema.dm_conversation_members (user_id, archived_at, sort_at DESC, conversation_id DESC);

CREATE INDEX IF NOT EXISTS idx_dm_members_unread
    ON dm_schema.dm_conversation_members (user_id)
    WHERE archived_at IS NULL AND unread_count > 0;
