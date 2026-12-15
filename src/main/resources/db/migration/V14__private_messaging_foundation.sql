CREATE TABLE social_pair_guards (
    user_low  UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    user_high UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    PRIMARY KEY (user_low, user_high),
    CHECK (user_low < user_high)
);

CREATE TABLE conversation (
    id            UUID         PRIMARY KEY,
    user_low      UUID         NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    user_high     UUID         NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    status        VARCHAR(20)  NOT NULL CHECK (status IN ('ACTIVE', 'PENDING', 'CLOSED', 'RESTRICTED')),
    next_sequence BIGINT       NOT NULL DEFAULT 1 CHECK (next_sequence > 0),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (user_low, user_high),
    CHECK (user_low < user_high)
);

CREATE TABLE conversation_member (
    conversation_id       UUID         NOT NULL REFERENCES conversation (id) ON DELETE CASCADE,
    user_id               UUID         NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    last_read_sequence    BIGINT       NOT NULL DEFAULT 0 CHECK (last_read_sequence >= 0),
    unread_count          BIGINT       NOT NULL DEFAULT 0 CHECK (unread_count >= 0),
    last_activity_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    muted_until           TIMESTAMPTZ,
    archived_at           TIMESTAMPTZ,
    cleared_before_sequence BIGINT     NOT NULL DEFAULT 0 CHECK (cleared_before_sequence >= 0),
    PRIMARY KEY (conversation_id, user_id)
);

CREATE INDEX idx_conversation_member_inbox
    ON conversation_member (user_id, last_activity_at DESC, conversation_id DESC);

CREATE TABLE message (
    id                  UUID         PRIMARY KEY,
    conversation_id     UUID         NOT NULL REFERENCES conversation (id) ON DELETE CASCADE,
    sequence            BIGINT       NOT NULL CHECK (sequence > 0),
    sender_id           UUID         NOT NULL,
    client_message_id   UUID         NOT NULL,
    type                VARCHAR(24)  NOT NULL CHECK (type IN ('TEXT', 'GIF', 'ROOM_SHARE', 'ROOM_INVITATION', 'SYSTEM')),
    content             JSONB        NOT NULL CHECK (JSONB_TYPEOF(content) = 'object'),
    reply_to_message_id UUID,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    edited_at           TIMESTAMPTZ,
    deleted_at          TIMESTAMPTZ,
    UNIQUE (conversation_id, sequence),
    UNIQUE (sender_id, client_message_id),
    UNIQUE (conversation_id, id),
    FOREIGN KEY (conversation_id, sender_id)
        REFERENCES conversation_member (conversation_id, user_id) ON DELETE CASCADE,
    FOREIGN KEY (conversation_id, reply_to_message_id)
        REFERENCES message (conversation_id, id)
);

CREATE INDEX idx_message_history
    ON message (conversation_id, sequence DESC);

CREATE TABLE message_reaction (
    message_id UUID         NOT NULL REFERENCES message (id) ON DELETE CASCADE,
    user_id    UUID         NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    reaction   VARCHAR(32)  NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (message_id, user_id)
);

CREATE TABLE message_visibility (
    message_id UUID        NOT NULL REFERENCES message (id) ON DELETE CASCADE,
    user_id    UUID        NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    hidden_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (message_id, user_id)
);

CREATE TABLE message_request (
    conversation_id UUID         PRIMARY KEY REFERENCES conversation (id) ON DELETE CASCADE,
    requester_id    UUID         NOT NULL,
    recipient_id    UUID         NOT NULL,
    status          VARCHAR(20)  NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'DECLINED', 'EXPIRED')),
    expires_at      TIMESTAMPTZ  NOT NULL,
    responded_at    TIMESTAMPTZ,
    CHECK (requester_id <> recipient_id),
    FOREIGN KEY (conversation_id, requester_id)
        REFERENCES conversation_member (conversation_id, user_id) ON DELETE CASCADE,
    FOREIGN KEY (conversation_id, recipient_id)
        REFERENCES conversation_member (conversation_id, user_id) ON DELETE CASCADE
);

CREATE INDEX idx_message_request_recipient_pending
    ON message_request (recipient_id, expires_at)
    WHERE status = 'PENDING';
