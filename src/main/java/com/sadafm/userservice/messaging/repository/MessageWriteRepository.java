package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import jakarta.inject.Singleton;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

/** JDBC RETURNING operations that join the surrounding use-case transaction. */
@Singleton
class MessageWriteRepository {
    private final JdbcOperations jdbc;

    MessageWriteRepository(JdbcOperations jdbc) {
        this.jdbc = jdbc;
    }

    Optional<Long> allocateSequence(UUID conversationId, Instant at) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE user_service.conversation SET next_sequence = next_sequence + 1, updated_at = ?
                    WHERE id = ? RETURNING next_sequence - 1
                    """)) {
                statement.setObject(1, at.atOffset(ZoneOffset.UTC));
                statement.setObject(2, conversationId);
                try (var rows = statement.executeQuery()) {
                    return rows.next() ? Optional.of(rows.getLong(1)) : Optional.empty();
                }
            }
        });
    }

    Optional<ChatMessageRow> insertMessage(UUID id, UUID conversationId, long sequence, UUID senderId,
                                          UUID clientMessageId, String text, Instant at) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    INSERT INTO user_service.message
                        (id, conversation_id, sequence, sender_id, client_message_id, type, content, created_at)
                    VALUES (?, ?, ?, ?, ?, 'TEXT', jsonb_build_object('text', ?::text), ?)
                    ON CONFLICT (sender_id, client_message_id) DO NOTHING
                    RETURNING id, conversation_id, sequence, sender_id, client_message_id,
                              content ->> 'text' AS text, created_at, edited_at, deleted_at
                    """)) {
                statement.setObject(1, id);
                statement.setObject(2, conversationId);
                statement.setLong(3, sequence);
                statement.setObject(4, senderId);
                statement.setObject(5, clientMessageId);
                statement.setString(6, text);
                statement.setObject(7, at.atOffset(ZoneOffset.UTC));
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    return Optional.of(new ChatMessageRow(rows.getObject("id", UUID.class),
                            rows.getObject("conversation_id", UUID.class), rows.getLong("sequence"),
                            rows.getObject("sender_id", UUID.class), rows.getObject("client_message_id", UUID.class),
                            rows.getString("text"), timestamp(rows, "created_at"), timestamp(rows, "edited_at"),
                            timestamp(rows, "deleted_at")));
                }
            }
        });
    }

    boolean report(UUID reporterId, UUID conversationId, UUID messageId, String reason, Instant createdAt) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    WITH eligible_message AS (
                        SELECT message.id FROM user_service.message message
                        JOIN user_service.conversation_member member ON member.conversation_id = message.conversation_id
                                                                   AND member.user_id = ?
                        WHERE message.id = ? AND message.conversation_id = ?
                          AND message.sender_id <> member.user_id
                          AND message.sequence > member.cleared_before_sequence
                          AND message.deleted_at IS NULL
                          AND NOT EXISTS (SELECT 1 FROM user_service.message_visibility hidden
                                          WHERE hidden.message_id = message.id AND hidden.user_id = member.user_id)
                    ), saved AS (
                        INSERT INTO user_service.messaging_report (message_id, reporter_id, reason, created_at)
                        SELECT id, ?, ?, ? FROM eligible_message
                        ON CONFLICT (message_id, reporter_id) DO NOTHING RETURNING message_id
                    )
                    SELECT EXISTS (SELECT 1 FROM eligible_message)
                    """)) {
                statement.setObject(1, reporterId);
                statement.setObject(2, messageId);
                statement.setObject(3, conversationId);
                statement.setObject(4, reporterId);
                statement.setString(5, reason);
                statement.setObject(6, createdAt.atOffset(ZoneOffset.UTC));
                try (var rows = statement.executeQuery()) {
                    return rows.next() && rows.getBoolean(1);
                }
            }
        });
    }

    private static Instant timestamp(ResultSet rows, String column) throws SQLException {
        OffsetDateTime value = rows.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}
