CREATE TABLE messaging_report (
    message_id UUID NOT NULL REFERENCES message (id) ON DELETE CASCADE,
    reporter_id UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    reason VARCHAR(20) NOT NULL CHECK (reason IN ('SPAM', 'HARASSMENT', 'UNSAFE_CONTENT', 'OTHER')),
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (message_id, reporter_id)
);
