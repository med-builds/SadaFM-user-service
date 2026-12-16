ALTER TABLE user_service.conversation_member
    ADD COLUMN muted_indefinitely boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT conversation_member_mute_exclusive
        CHECK (NOT muted_indefinitely OR muted_until IS NULL);
