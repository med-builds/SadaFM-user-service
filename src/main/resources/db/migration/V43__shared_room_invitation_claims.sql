-- Admission for room invitations only. Chat messages and alert rows remain independent.
CREATE SCHEMA IF NOT EXISTS room_invitation_schema;

CREATE TABLE room_invitation_schema.claims (
    recipient_id UUID NOT NULL,
    room_id UUID NOT NULL,
    PRIMARY KEY (recipient_id, room_id)
);

-- Prevent an old replica claiming between the historical copy and trigger installation.
LOCK TABLE user_service.room_invitation_claim, dm_schema.dm_room_invitation_claims,
    notifications_schema.room_invitation_claims
    IN SHARE ROW EXCLUSIVE MODE;

INSERT INTO room_invitation_schema.claims (recipient_id, room_id)
SELECT recipient_id, room_id FROM user_service.room_invitation_claim
UNION
SELECT recipient_id, room_id FROM dm_schema.dm_room_invitation_claims
UNION
SELECT recipient_id, room_id FROM notifications_schema.room_invitation_claims
ON CONFLICT DO NOTHING;

-- Old replicas/rollback builds may still write a channel-local claim. The canonical claim
-- participates in their delivery transaction and rejects a second claim before delivery.
CREATE FUNCTION room_invitation_schema.claim_legacy_invitation() RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO room_invitation_schema.claims (recipient_id, room_id)
    VALUES (NEW.recipient_id, NEW.room_id) ON CONFLICT DO NOTHING;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER arbitrate_dm_room_invitation
BEFORE INSERT ON dm_schema.dm_room_invitation_claims
FOR EACH ROW EXECUTE FUNCTION room_invitation_schema.claim_legacy_invitation();

CREATE TRIGGER arbitrate_alert_room_invitation
BEFORE INSERT ON notifications_schema.room_invitation_claims
FOR EACH ROW EXECUTE FUNCTION room_invitation_schema.claim_legacy_invitation();

CREATE TRIGGER arbitrate_original_room_invitation
BEFORE INSERT ON user_service.room_invitation_claim
FOR EACH ROW EXECUTE FUNCTION room_invitation_schema.claim_legacy_invitation();
