-- Scope only live message-creation hints; prior outbox rows stay unscoped.
ALTER TABLE user_service.messaging_event_outbox ADD COLUMN conversation_id UUID;
