ALTER TABLE message DROP CONSTRAINT message_type_check;
ALTER TABLE message ADD CONSTRAINT message_type_check
    CHECK (type IN ('TEXT', 'GIF', 'VOICE', 'ROOM_SHARE', 'ROOM_INVITATION', 'SYSTEM'));

CREATE TABLE message_voice (
    message_id UUID PRIMARY KEY REFERENCES message (id) ON DELETE CASCADE,
    audio BYTEA NOT NULL CHECK (octet_length(audio) BETWEEN 1 AND 1048576),
    media_type TEXT NOT NULL CHECK (media_type IN ('audio/webm', 'audio/ogg', 'audio/mp4'))
);
