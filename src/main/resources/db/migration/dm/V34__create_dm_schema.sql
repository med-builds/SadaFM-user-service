CREATE SCHEMA IF NOT EXISTS dm_schema;

CREATE TABLE dm_schema.dm_conversations (
    id                   UUID        PRIMARY KEY,
    user_low_id          UUID        NOT NULL,
    user_high_id         UUID        NOT NULL,
    state                VARCHAR(24) NOT NULL DEFAULT 'PENDING_REQUEST',
    requested_by_id      UUID        NOT NULL,
    last_message_id      UUID,
    last_message_kind    VARCHAR(24),
    last_message_preview VARCHAR(160),
    last_message_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_dm_pair UNIQUE (user_low_id, user_high_id),
    CONSTRAINT chk_dm_pair_order CHECK (user_low_id < user_high_id),
    CONSTRAINT chk_dm_state CHECK (state IN ('ACTIVE', 'PENDING_REQUEST'))
);

CREATE INDEX idx_dm_conv_low_order  ON dm_schema.dm_conversations (user_low_id, last_message_at DESC, id DESC);
CREATE INDEX idx_dm_conv_high_order ON dm_schema.dm_conversations (user_high_id, last_message_at DESC, id DESC);

CREATE TABLE dm_schema.dm_conversation_members (
    conversation_id      UUID        NOT NULL REFERENCES dm_schema.dm_conversations(id) ON DELETE CASCADE,
    user_id              UUID        NOT NULL,
    last_read_message_id UUID,
    last_read_at         TIMESTAMPTZ,
    muted_until          TIMESTAMPTZ,
    archived_at          TIMESTAMPTZ,
    PRIMARY KEY (conversation_id, user_id)
);

CREATE INDEX idx_dm_members_user_active ON dm_schema.dm_conversation_members (user_id, archived_at);

CREATE TABLE dm_schema.dm_messages (
    id                   UUID        PRIMARY KEY,
    conversation_id      UUID        NOT NULL REFERENCES dm_schema.dm_conversations(id) ON DELETE CASCADE,
    sender_id            UUID        NOT NULL,
    client_msg_id        UUID        NOT NULL,
    kind                 VARCHAR(24) NOT NULL,
    body                 TEXT,
    corrected_body       TEXT,
    media_url            TEXT,
    media_object_key     TEXT,
    voice_duration_ms    INTEGER,
    voice_codec          VARCHAR(32),
    voice_waveform_json  TEXT,
    hidden_for_user_ids  UUID[]      NOT NULL DEFAULT '{}',
    edited_at            TIMESTAMPTZ,
    deleted_at           TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_dm_sender_client_msg UNIQUE (sender_id, client_msg_id),
    CONSTRAINT chk_dm_kind CHECK (kind IN ('TEXT', 'CORRECTION', 'GIF', 'VOICE_NOTE'))
);

CREATE INDEX idx_dm_messages_cursor ON dm_schema.dm_messages (conversation_id, created_at DESC, id DESC);
CREATE INDEX idx_dm_messages_unread ON dm_schema.dm_messages (conversation_id, created_at, id)
    WHERE deleted_at IS NULL;

CREATE TABLE dm_schema.dm_message_reports (
    id            UUID        PRIMARY KEY,
    message_id    UUID        NOT NULL,
    reporter_id   UUID        NOT NULL,
    reason        VARCHAR(64) NOT NULL,
    snapshot_json TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_dm_report_once UNIQUE (message_id, reporter_id)
);

CREATE INDEX idx_dm_reports_reporter ON dm_schema.dm_message_reports (reporter_id, created_at DESC);

CREATE TABLE dm_schema.dm_media_cleanup_queue (
    object_key   TEXT        PRIMARY KEY,
    reason       VARCHAR(32) NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
