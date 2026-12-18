ALTER TABLE dm_schema.dm_conversations ADD COLUMN request_expires_at TIMESTAMPTZ;
UPDATE dm_schema.dm_conversations
SET request_expires_at = created_at + INTERVAL '7 days'
WHERE state = 'PENDING_REQUEST';

ALTER TABLE dm_schema.dm_conversations DROP CONSTRAINT chk_dm_state,
    ADD CONSTRAINT chk_dm_state CHECK (state IN ('ACTIVE', 'PENDING_REQUEST', 'DECLINED', 'EXPIRED')),
    ADD CONSTRAINT chk_dm_pending_expiry CHECK (state <> 'PENDING_REQUEST' OR request_expires_at IS NOT NULL);

CREATE INDEX idx_dm_requests_expiry ON dm_schema.dm_conversations (request_expires_at, id)
    WHERE state = 'PENDING_REQUEST';

ALTER TABLE dm_schema.dm_messages ADD COLUMN reply_to_message_id UUID
    REFERENCES dm_schema.dm_messages (id) ON DELETE SET NULL;

CREATE INDEX idx_dm_reply_target ON dm_schema.dm_messages (reply_to_message_id)
    WHERE reply_to_message_id IS NOT NULL;

CREATE TABLE dm_schema.dm_message_reactions (
    message_id UUID NOT NULL REFERENCES dm_schema.dm_messages (id) ON DELETE CASCADE,
    user_id UUID NOT NULL,
    emoji TEXT NOT NULL,
    PRIMARY KEY (message_id, user_id),
    CONSTRAINT chk_dm_reaction_emoji CHECK (emoji IN ('❤️', '👍', '😂', '👏', '😊', '🔥'))
);

ALTER TABLE dm_schema.dm_messages ADD COLUMN room_invitation_json TEXT,
    DROP CONSTRAINT chk_dm_kind,
    ADD CONSTRAINT chk_dm_kind CHECK (kind IN ('TEXT', 'CORRECTION', 'GIF', 'VOICE_NOTE', 'ROOM_INVITE')),
    ADD CONSTRAINT chk_dm_invitation_payload CHECK ((kind = 'ROOM_INVITE') = (room_invitation_json IS NOT NULL));
