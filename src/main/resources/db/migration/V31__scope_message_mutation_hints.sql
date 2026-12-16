-- Keep the changed message ID in durable hints. Old events still use full recovery.
ALTER TABLE user_service.messaging_event_outbox ADD COLUMN message_id UUID;
