package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationPreviewResponse;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import jakarta.inject.Singleton;

import java.util.Optional;
import java.util.UUID;

@Singleton
public final class MessagingNotificationPreviewStore {
    private final JdbcOperations jdbc;

    MessagingNotificationPreviewStore(JdbcOperations jdbc) {
        this.jdbc = jdbc;
    }

    /** Fetch only the exact, still unread message, never an arbitrary latest inbox preview. */
    public Optional<MessagingNotificationPreviewResponse> find(
            UUID recipientId, UUID conversationId, UUID messageId) {
        return jdbc.execute(connection -> {
            try (var query = connection.prepareStatement("""
                    SELECT sender.display_name, sender.avatar_url,
                           CASE WHEN msg.type = 'TEXT'
                                THEN left(btrim(regexp_replace(msg.content ->> 'text', '[[:space:]]+', ' ', 'g')), 140)
                           END AS text,
                           CASE WHEN msg.type = 'VOICE' AND msg.content ->> 'durationMs' ~ '^[0-9]{1,5}$'
                                THEN LEAST((msg.content ->> 'durationMs')::integer, 60000)
                           END AS duration_ms
                    FROM user_service.message msg
                    JOIN user_service.conversation chat ON chat.id = msg.conversation_id
                    JOIN user_service.conversation_member member ON member.conversation_id = chat.id
                    JOIN user_service.users recipient ON recipient.id = member.user_id AND recipient.status = 'ACTIVE'
                    JOIN user_service.users sender ON sender.id = msg.sender_id AND sender.status = 'ACTIVE'
                    JOIN user_service.user_preferences prefs ON prefs.user_id = recipient.id
                    WHERE member.user_id = ? AND chat.id = ? AND msg.id = ?
                      AND msg.sender_id <> member.user_id AND msg.deleted_at IS NULL
                      AND msg.sequence > GREATEST(member.last_read_sequence, member.cleared_before_sequence)
                      AND NOT member.muted_indefinitely
                      AND (member.muted_until IS NULL OR member.muted_until <= CURRENT_TIMESTAMP)
                      AND prefs.preferences #> '{notifications,messagePreviews}' = 'true'::jsonb
                      AND (chat.status = 'ACTIVE' OR (chat.status = 'PENDING' AND EXISTS (
                          SELECT 1 FROM user_service.message_request request
                          WHERE request.conversation_id = chat.id AND request.recipient_id = member.user_id
                            AND request.requester_id = msg.sender_id AND request.status = 'PENDING'
                            AND request.expires_at > CURRENT_TIMESTAMP AND msg.sequence = 1
                      )))
                      AND NOT EXISTS (
                          SELECT 1 FROM user_service.message_visibility visibility
                          WHERE visibility.message_id = msg.id AND visibility.user_id = member.user_id
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM user_service.blocks block
                          WHERE (block.blocker_id = member.user_id AND block.blocked_id = msg.sender_id)
                             OR (block.blocker_id = msg.sender_id AND block.blocked_id = member.user_id)
                      )
                    """)) {
                query.setObject(1, recipientId);
                query.setObject(2, conversationId);
                query.setObject(3, messageId);
                try (var row = query.executeQuery()) {
                    return row.next() ? Optional.of(new MessagingNotificationPreviewResponse(
                            row.getString(1), row.getString(2), row.getString(3), row.getObject(4, Integer.class))) : Optional.empty();
                }
            }
        });
    }
}
