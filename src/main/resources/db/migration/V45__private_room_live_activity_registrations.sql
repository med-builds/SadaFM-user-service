-- ActivityKit update tokens are distinct from FCM device tokens. Never expose
-- these rows via the notification inbox or general device-token APIs.
CREATE TABLE notifications_schema.room_live_activities (
    activity_id VARCHAR(32) PRIMARY KEY CHECK (activity_id ~ '^[0-9a-f]{32}$'),
    room_id UUID NOT NULL,
    user_id UUID NOT NULL REFERENCES user_service.users(id) ON DELETE CASCADE,
    device_id UUID NOT NULL REFERENCES notifications_schema.push_device_tokens(id) ON DELETE CASCADE,
    push_token VARCHAR(512) NOT NULL CHECK (push_token ~ '^[0-9a-f]+$' AND length(push_token) BETWEEN 32 AND 512 AND length(push_token) % 2 = 0),
    push_token_digest CHAR(64) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '8 hours',
    end_requested_at TIMESTAMPTZ,
    next_attempt_at TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    claim_id UUID,
    locked_until TIMESTAMPTZ
);
CREATE INDEX idx_room_live_activity_room ON notifications_schema.room_live_activities(room_id, user_id);
CREATE INDEX idx_room_live_activity_device ON notifications_schema.room_live_activities(device_id);
CREATE INDEX idx_room_live_activity_expiry ON notifications_schema.room_live_activities(expires_at);
CREATE INDEX idx_room_live_activity_pending ON notifications_schema.room_live_activities(next_attempt_at)
    WHERE end_requested_at IS NOT NULL;

-- Serializing a registration/revocation on the existing user row means
-- DELETE can execute even if the corresponding PUT has not arrived yet.
CREATE TABLE notifications_schema.room_live_activity_revocations (
    user_id UUID NOT NULL REFERENCES user_service.users(id) ON DELETE CASCADE,
    room_id UUID NOT NULL,
    activity_id VARCHAR(32) NOT NULL CHECK (activity_id ~ '^[0-9a-f]{32}$'),
    expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '8 hours',
    PRIMARY KEY (user_id, room_id, activity_id)
);
CREATE INDEX idx_room_live_activity_revocation_expiry
    ON notifications_schema.room_live_activity_revocations(expires_at);

-- A registration token may be transferred on a new login. Drop old activity
-- bindings on reassignment; never associate them with the incoming account.
ALTER TABLE notifications_schema.push_device_tokens
    ADD COLUMN live_activity_register_after TIMESTAMPTZ;
CREATE FUNCTION notifications_schema.revoke_reassigned_live_activities() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.user_id IS DISTINCT FROM NEW.user_id OR OLD.platform IS DISTINCT FROM NEW.platform THEN
        DELETE FROM notifications_schema.room_live_activities WHERE device_id = NEW.id;
        NEW.live_activity_register_after := NULL;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER revoke_reassigned_live_activities BEFORE UPDATE OF user_id, platform
    ON notifications_schema.push_device_tokens FOR EACH ROW
    EXECUTE FUNCTION notifications_schema.revoke_reassigned_live_activities();

-- Persist terminal states even when no push token has arrived yet.
CREATE TABLE notifications_schema.room_live_activity_terminal_rooms (
    room_id UUID PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '8 hours'
);
CREATE TABLE notifications_schema.room_live_activity_terminal_members (
    room_id UUID NOT NULL,
    user_id UUID NOT NULL REFERENCES user_service.users(id) ON DELETE CASCADE,
    expires_at TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '8 hours',
    PRIMARY KEY (room_id, user_id)
);
CREATE INDEX idx_room_live_activity_terminal_room_expiry ON notifications_schema.room_live_activity_terminal_rooms(expires_at);
CREATE INDEX idx_room_live_activity_terminal_member_expiry ON notifications_schema.room_live_activity_terminal_members(expires_at);
