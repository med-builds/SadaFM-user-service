package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import com.sadafm.userservice.messaging.domain.MessagePayload;
import com.sadafm.userservice.messaging.domain.VoiceMedia;
import com.sadafm.userservice.messaging.domain.VoiceWaveform;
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
public class MessageWriteStore {
    public record AppendedMessage(ChatMessageRow message, long senderUnread) {}
    public record ReadAdvance(long sequence, long unreadCount, boolean moved) {}

    private final JdbcOperations jdbc;
    private final VoiceWaveform waveformCodec;

    MessageWriteStore(JdbcOperations jdbc, VoiceWaveform waveformCodec) {
        this.jdbc = jdbc;
        this.waveformCodec = waveformCodec;
    }

    public Optional<AppendedMessage> appendMessage(UUID id, UUID conversationId, UUID senderId,
            UUID recipientId, UUID clientMessageId, MessagePayload body, Instant at, boolean incrementUnread) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    WITH locked_thread AS (
                        SELECT id, next_sequence, status FROM user_service.conversation
                        WHERE id = ? FOR NO KEY UPDATE
                    ), inserted AS (
                        INSERT INTO user_service.message AS message
                            (id, conversation_id, sequence, sender_id, client_message_id, type, content, created_at, reply_to_message_id)
                        SELECT ?, locked_thread.id, locked_thread.next_sequence, ?, ?, ?,
                            jsonb_strip_nulls(jsonb_build_object(
                                'text', ?::text, 'ref', ?::text, 'url', ?::text, 'previewUrl', ?::text, 'altText', ?::text,
                                'durationMs', ?::integer, 'mediaType', ?::text, 'waveform', ?::jsonb,
                                'gifWidth', ?::integer, 'gifHeight', ?::integer,
                                'previewWidth', ?::integer, 'previewHeight', ?::integer)), ?, ?
                        FROM locked_thread
                        ON CONFLICT (sender_id, client_message_id) DO NOTHING
                        RETURNING message.*
                    ), advanced AS (
                        UPDATE user_service.conversation AS thread
                        SET next_sequence = message.sequence + 1, updated_at = message.created_at
                        FROM inserted AS message
                        WHERE thread.id = message.conversation_id
                        RETURNING thread.id
                    ), updated_members AS (
                        UPDATE user_service.conversation_member member
                        SET last_activity_at = message.created_at,
                            unread_count = member.unread_count + CASE WHEN member.user_id = ? AND ? THEN 1 ELSE 0 END
                        FROM inserted message JOIN advanced ON advanced.id = message.conversation_id
                        WHERE member.conversation_id = message.conversation_id AND member.user_id IN (message.sender_id, ?)
                        RETURNING member.user_id, member.unread_count
                    ), revisions AS (
                        INSERT INTO user_service.messaging_sync_revision AS sync (user_id, revision)
                        SELECT user_id, 1 FROM updated_members ORDER BY user_id
                        ON CONFLICT (user_id) DO UPDATE SET revision = sync.revision + 1
                        RETURNING user_id, revision
                    ), events AS (
                        INSERT INTO user_service.messaging_event_outbox (user_id, revision, kind, conversation_id)
                        SELECT revisions.user_id, revisions.revision,
                               CASE WHEN locked_thread.status = 'PENDING' THEN 'REQUEST_CREATED' ELSE 'MESSAGE_CREATED' END,
                               CASE WHEN locked_thread.status = 'ACTIVE' THEN message.conversation_id END
                        FROM revisions CROSS JOIN inserted message CROSS JOIN locked_thread
                    ), notice AS (
                        INSERT INTO user_service.messaging_interruption_outbox (message_id, user_id, kind)
                        SELECT message.id, member.user_id,
                               CASE WHEN locked_thread.status = 'PENDING' THEN 'REQUEST' ELSE 'MESSAGE' END
                        FROM inserted message CROSS JOIN locked_thread CROSS JOIN updated_members member
                        WHERE member.user_id <> message.sender_id
                        ON CONFLICT (message_id) DO NOTHING
                    )
                    SELECT
                    """ + MessageSql.PROJECTION + """
                    , (SELECT COUNT(*) FROM updated_members) AS updated_members,
                      (SELECT unread_count FROM updated_members WHERE user_id = message.sender_id) AS sender_unread
                    FROM inserted message JOIN advanced ON advanced.id = message.conversation_id
                    """)) {
                statement.setObject(1, conversationId);
                statement.setObject(2, id);
                statement.setObject(3, senderId);
                statement.setObject(4, clientMessageId);
                statement.setString(5, body.kind());
                statement.setString(6, body.text());
                statement.setString(7, body.reference());
                statement.setString(8, body.url());
                statement.setString(9, body.previewUrl());
                statement.setString(10, body.altText());
                statement.setObject(11, body.durationMs());
                statement.setString(12, body.mediaType());
                statement.setString(13, waveformCodec.serialize(body.waveform()));
                var gif = body.gifSize();
                var preview = body.previewSize();
                statement.setObject(14, gif == null ? null : gif.width());
                statement.setObject(15, gif == null ? null : gif.height());
                statement.setObject(16, preview == null ? null : preview.width());
                statement.setObject(17, preview == null ? null : preview.height());
                statement.setObject(18, at.atOffset(ZoneOffset.UTC));
                statement.setObject(19, body.replyToMessageId());
                statement.setObject(20, recipientId);
                statement.setBoolean(21, incrementUnread);
                statement.setObject(22, recipientId);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    if (rows.getLong("updated_members") != 2) {
                        throw new IllegalStateException("Expected exactly two conversation members");
                    }
                    var message = new ChatMessageRow(rows.getObject("id", UUID.class),
                            rows.getObject("conversation_id", UUID.class), rows.getLong("sequence"),
                            rows.getObject("sender_id", UUID.class), rows.getObject("client_message_id", UUID.class),
                            rows.getString("text"), timestamp(rows, "created_at"), timestamp(rows, "edited_at"),
                            timestamp(rows, "deleted_at"), rows.getString("kind"), rows.getString("media_reference"),
                            rows.getString("media_url"), rows.getString("preview_url"), rows.getString("alt_text"),
                            rows.getObject("duration_ms", Integer.class), rows.getString("media_type"), rows.getString("waveform_json"),
                            rows.getObject("gif_width", Integer.class), rows.getObject("gif_height", Integer.class),
                            rows.getObject("preview_width", Integer.class), rows.getObject("preview_height", Integer.class),
                            rows.getObject("reply_to_message_id", UUID.class));
                    return Optional.of(new AppendedMessage(message, rows.getLong("sender_unread")));
                }
            }
        });
    }

    public void saveVoice(UUID id, byte[] bytes, String mediaType) {
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement(
                    "INSERT INTO user_service.message_voice (message_id, audio, media_type) VALUES (?, ?, ?)")) {
                statement.setObject(1, id);
                statement.setBytes(2, bytes);
                statement.setString(3, mediaType);
                statement.executeUpdate();
                return null;
            }
        });
    }

    public Optional<VoiceMedia> readVoice(UUID id) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT audio, media_type FROM user_service.message_voice WHERE message_id = ?")) {
                statement.setObject(1, id);
                try (var rows = statement.executeQuery()) {
                    return rows.next() ? Optional.of(new VoiceMedia(rows.getBytes(1), rows.getString(2))) : Optional.empty();
                }
            }
        });
    }

    public boolean report(UUID reporterId, UUID conversationId, UUID messageId, String reason, Instant createdAt) {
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

    public Optional<ReadAdvance> advanceRead(UUID conversationId, UUID userId, long throughSequence) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    WITH boundary AS (
                        SELECT member.conversation_id, member.user_id,
                               member.last_read_sequence AS previous_sequence, member.unread_count AS previous_unread,
                               conversation.next_sequence - 1 AS latest_sequence,
                               GREATEST(member.last_read_sequence, member.cleared_before_sequence,
                                   COALESCE(visible.sequence, member.last_read_sequence)) AS target_sequence
                        FROM user_service.conversation_member member
                        JOIN user_service.conversation conversation
                          ON conversation.id = member.conversation_id AND conversation.status = 'ACTIVE'
                        LEFT JOIN LATERAL (
                            SELECT message.sequence
                            FROM user_service.message message
                            WHERE message.conversation_id = member.conversation_id
                              AND message.sequence <= ?
                              AND message.sequence > GREATEST(member.last_read_sequence, member.cleared_before_sequence)
                              AND message.deleted_at IS NULL
                              AND NOT EXISTS (
                                  SELECT 1 FROM user_service.message_visibility visibility
                                  WHERE visibility.message_id = message.id AND visibility.user_id = member.user_id
                              )
                            ORDER BY message.sequence DESC LIMIT 1
                        ) visible ON TRUE
                        WHERE member.conversation_id = ? AND member.user_id = ?
                    ), advanced AS (
                        UPDATE user_service.conversation_member member
                        SET last_read_sequence = boundary.target_sequence,
                            unread_count = CASE WHEN boundary.target_sequence >= boundary.latest_sequence THEN 0 ELSE (
                                SELECT COUNT(*)
                                FROM user_service.message message
                                WHERE message.conversation_id = member.conversation_id
                                  AND message.sender_id <> member.user_id
                                  AND message.sequence > boundary.target_sequence
                                  AND message.deleted_at IS NULL
                                  AND NOT EXISTS (
                                      SELECT 1 FROM user_service.message_visibility visibility
                                      WHERE visibility.message_id = message.id AND visibility.user_id = member.user_id
                                  )
                            ) END
                        FROM boundary
                        WHERE member.conversation_id = boundary.conversation_id AND member.user_id = boundary.user_id
                          AND boundary.target_sequence > boundary.previous_sequence
                        RETURNING member.user_id, member.last_read_sequence, member.unread_count
                    ), revisions AS (
                        INSERT INTO user_service.messaging_sync_revision AS sync (user_id, revision)
                        SELECT user_id, 1 FROM advanced
                        ON CONFLICT (user_id) DO UPDATE SET revision = sync.revision + 1
                        RETURNING user_id, revision
                    ), events AS (
                        INSERT INTO user_service.messaging_event_outbox (user_id, revision, kind, conversation_id)
                        SELECT user_id, revision, 'READ_CHANGED', NULL FROM revisions
                    )
                    SELECT last_read_sequence, unread_count, TRUE FROM advanced
                    UNION ALL
                    SELECT previous_sequence, previous_unread, FALSE FROM boundary
                    WHERE target_sequence = previous_sequence
                    """)) {
                statement.setLong(1, throughSequence);
                statement.setObject(2, conversationId);
                statement.setObject(3, userId);
                try (var rows = statement.executeQuery()) {
                    return rows.next()
                            ? Optional.of(new ReadAdvance(rows.getLong(1), rows.getLong(2), rows.getBoolean(3)))
                            : Optional.empty();
                }
            }
        });
    }

    private static Instant timestamp(ResultSet rows, String column) throws SQLException {
        OffsetDateTime value = rows.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}

