CREATE INDEX idx_message_request_expiry
    ON message_request (expires_at, conversation_id) WHERE status = 'PENDING';
