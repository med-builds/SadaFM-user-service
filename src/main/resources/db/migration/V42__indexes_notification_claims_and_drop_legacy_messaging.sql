-- 1. Move room invitation claims into notifications_schema to eliminate cross-schema SQL from notification/.
CREATE TABLE IF NOT EXISTS notifications_schema.room_invitation_claims (
    recipient_id UUID NOT NULL,
    room_id      UUID NOT NULL,
    PRIMARY KEY (recipient_id, room_id)
);

INSERT INTO notifications_schema.room_invitation_claims (recipient_id, room_id)
SELECT recipient_id, room_id
FROM user_service.room_invitation_claim
ON CONFLICT DO NOTHING;

-- 2. Missing composite/retention indexes for nightly notification pruning and keyset following rebuilds.
CREATE INDEX IF NOT EXISTS idx_notifications_created_at
    ON notifications_schema.notifications (created_at);

CREATE INDEX IF NOT EXISTS idx_follows_follower_cursor
    ON user_service.follows (follower_id, created_at DESC, following_id DESC);

-- 3. Drop the 12 superseded V14-V24 legacy messaging tables in user_service (replaced by dm_schema in V34).
DROP TABLE IF EXISTS
    user_service.messaging_interruption_outbox,
    user_service.message_voice,
    user_service.messaging_account_policy,
    user_service.messaging_event_outbox,
    user_service.messaging_report,
    user_service.messaging_sync_revision,
    user_service.message_request,
    user_service.message_visibility,
    user_service.message_reaction,
    user_service.message,
    user_service.conversation_member,
    user_service.conversation
CASCADE;
