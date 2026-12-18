ALTER TABLE dm_schema.dm_conversations
    ADD COLUMN declined_until TIMESTAMPTZ,
    ADD COLUMN pending_message_count INTEGER NOT NULL DEFAULT 0 CHECK (pending_message_count >= 0);

UPDATE dm_schema.dm_conversations c
SET request_expires_at = c.created_at + INTERVAL '14 days',
    pending_message_count = (SELECT COUNT(*) FROM dm_schema.dm_messages m
        WHERE m.conversation_id = c.id AND m.sender_id = c.requested_by_id)
WHERE c.state = 'PENDING_REQUEST';

UPDATE dm_schema.dm_conversations
SET declined_until = NOW() + INTERVAL '30 days'
WHERE state = 'DECLINED';

ALTER TABLE dm_schema.dm_messages
    ADD COLUMN reaction_low VARCHAR(16),
    ADD COLUMN reaction_high VARCHAR(16);

UPDATE dm_schema.dm_messages m
SET reaction_low = (SELECT r.emoji FROM dm_schema.dm_message_reactions r
                   WHERE r.message_id = m.id AND r.user_id = c.user_low_id),
    reaction_high = (SELECT r.emoji FROM dm_schema.dm_message_reactions r
                    WHERE r.message_id = m.id AND r.user_id = c.user_high_id)
FROM dm_schema.dm_conversations c
WHERE c.id = m.conversation_id AND m.deleted_at IS NULL
  AND EXISTS (SELECT 1 FROM dm_schema.dm_message_reactions r WHERE r.message_id = m.id);

DROP TABLE dm_schema.dm_message_reactions;
