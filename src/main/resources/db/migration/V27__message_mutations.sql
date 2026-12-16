ALTER TABLE user_service.message ADD COLUMN original_text_digest BYTEA;
ALTER TABLE user_service.messaging_event_outbox DROP CONSTRAINT messaging_event_outbox_kind_check;
ALTER TABLE user_service.messaging_event_outbox ADD CONSTRAINT messaging_event_outbox_kind_check
    CHECK (kind IN ('MESSAGE_CREATED', 'MESSAGE_CHANGED', 'READ_CHANGED', 'REQUEST_CREATED',
                   'REQUEST_CHANGED', 'RESTRICTION_CHANGED'));
