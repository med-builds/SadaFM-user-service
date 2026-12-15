ALTER TABLE user_service.message
    ADD CONSTRAINT message_voice_waveform_check CHECK (
        NOT (content ? 'waveform') OR
        CASE WHEN type = 'VOICE' AND jsonb_typeof(content -> 'waveform') = 'array'
             THEN jsonb_array_length(content -> 'waveform') <= 32
                  AND NOT jsonb_path_exists(content -> 'waveform',
                       'strict $[*] ? (@.type() != "number" || @ < 0 || @ > 1)')
             ELSE false END
    );
