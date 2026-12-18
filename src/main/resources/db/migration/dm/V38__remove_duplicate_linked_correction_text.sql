-- A linked correction's original is only its viewer-scoped reply.
-- Remove old copies before tombstone cleanup can null out the linking FK.
UPDATE dm_schema.dm_messages
SET body = NULL
WHERE kind = 'CORRECTION' AND reply_to_message_id IS NOT NULL AND body IS NOT NULL;

UPDATE dm_schema.dm_conversations AS conversation
SET last_message_preview = 'Correction'
FROM dm_schema.dm_messages AS message
WHERE message.id = conversation.last_message_id
  AND message.conversation_id = conversation.id
  AND message.kind = 'CORRECTION'
  AND (message.reply_to_message_id IS NOT NULL OR message.body IS NULL);
