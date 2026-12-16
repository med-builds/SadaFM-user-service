ALTER TABLE message_reaction ADD COLUMN conversation_id UUID;

UPDATE message_reaction AS reaction
SET conversation_id = message.conversation_id
FROM message
WHERE message.id = reaction.message_id;

ALTER TABLE message_reaction
    ALTER COLUMN conversation_id SET NOT NULL,
    ADD CONSTRAINT message_reaction_emoji_check
        CHECK (reaction IN ('❤️', '👍', '😂', '👏', '😊', '🔥')),
    ADD CONSTRAINT message_reaction_conversation_message_fkey
        FOREIGN KEY (conversation_id, message_id) REFERENCES message (conversation_id, id) ON DELETE CASCADE,
    ADD CONSTRAINT message_reaction_conversation_member_fkey
        FOREIGN KEY (conversation_id, user_id) REFERENCES conversation_member (conversation_id, user_id) ON DELETE CASCADE,
    DROP CONSTRAINT message_reaction_message_id_fkey,
    DROP CONSTRAINT message_reaction_user_id_fkey;

CREATE INDEX idx_message_reaction_member
    ON message_reaction (conversation_id, user_id);
