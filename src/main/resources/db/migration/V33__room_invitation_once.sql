-- Alerts and chat are two delivery routes for the same room invitation.
CREATE TABLE user_service.room_invitation_claim (
    recipient_id UUID NOT NULL REFERENCES user_service.users (id) ON DELETE CASCADE,
    room_id UUID NOT NULL,
    PRIMARY KEY (recipient_id, room_id)
);

-- Include existing invitations that are still represented in either history.
INSERT INTO user_service.room_invitation_claim (recipient_id, room_id)
SELECT recipient.id, notice.reference_id
FROM notifications_schema.notifications notice
JOIN user_service.users recipient ON recipient.id = notice.recipient_id
WHERE notice.type = 'ROOM_DIRECT_INVITE' AND notice.reference_id IS NOT NULL
ON CONFLICT DO NOTHING;

INSERT INTO user_service.room_invitation_claim (recipient_id, room_id)
SELECT CASE WHEN thread.user_low = msg.sender_id THEN thread.user_high ELSE thread.user_low END,
       (msg.content ->> 'invitedRoomId')::uuid
FROM user_service.message msg
JOIN user_service.conversation thread ON thread.id = msg.conversation_id
WHERE msg.content ->> 'invitedRoomId' IS NOT NULL
ON CONFLICT DO NOTHING;
