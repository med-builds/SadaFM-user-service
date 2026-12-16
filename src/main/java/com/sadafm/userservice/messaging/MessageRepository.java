package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.MessagingModels.ChatMessageRow;
import com.sadafm.userservice.messaging.MessagingModels.Conversation;
import com.sadafm.userservice.messaging.MessagingModels.ConversationInboxRow;
import com.sadafm.userservice.messaging.MessagingModels.ConversationMemberState;
import com.sadafm.userservice.messaging.MessagingModels.ConversationRow;
import com.sadafm.userservice.messaging.MessagingModels.ConversationStatus;
import com.sadafm.userservice.messaging.MessagingModels.ConversationUnreadSummaryResponse;
import com.sadafm.userservice.messaging.MessagingModels.MessageMutationTarget;
import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.messaging.MessagingModels.MessageQuoteRow;
import com.sadafm.userservice.messaging.MessagingModels.MessageReactionSummary;
import com.sadafm.userservice.messaging.MessagingModels.MessageRequestRow;
import com.sadafm.userservice.messaging.MessagingModels.MessageRequestStatus;
import com.sadafm.userservice.messaging.MessagingModels.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.MessagingModels.MessagingContactPolicy;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationPreviewResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestRow;
import com.sadafm.userservice.messaging.MessagingModels.SendPreflight;
import com.sadafm.userservice.messaging.MessagingModels.VoiceMedia;
import com.sadafm.userservice.messaging.MessagingService.VoiceWaveform;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.GenericRepository;
import jakarta.inject.Singleton;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import lombok.RequiredArgsConstructor;

/** Message-specific native queries and transaction-bound returning statements. */
@JdbcRepository(dialect = Dialect.POSTGRES)
public interface MessageRepository extends GenericRepository<Conversation, UUID> {

    // Available for any message/anchor alias named "message" with the recipient's "member" row joined.
    String VIEWER_VISIBILITY = """
            message.sequence > member.cleared_before_sequence
            AND NOT EXISTS (SELECT 1 FROM user_service.message_visibility visibility
                            WHERE visibility.message_id = message.id AND visibility.user_id = member.user_id)
            """;

    String PROJECTION = """
            message.id, message.conversation_id AS conversation_id, message.sequence,
            message.sender_id AS sender_id, message.client_message_id AS client_message_id,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'text' END AS text,
            message.created_at AS created_at,
            message.edited_at AS edited_at, message.deleted_at AS deleted_at,
            message.type AS kind,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'ref' END AS media_reference,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'url' END AS media_url,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'previewUrl' END AS preview_url,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'altText' END AS alt_text,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'durationMs')::integer END AS duration_ms,
            CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'mediaType' END AS media_type,
            CASE WHEN message.deleted_at IS NULL THEN (message.content -> 'waveform')::text END AS waveform_json,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'gifWidth')::integer END AS gif_width,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'gifHeight')::integer END AS gif_height,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'previewWidth')::integer END AS preview_width,
            CASE WHEN message.deleted_at IS NULL THEN (message.content ->> 'previewHeight')::integer END AS preview_height,
            CASE WHEN message.deleted_at IS NULL THEN message.reply_to_message_id END AS reply_to_message_id
            """;

    @Query(value = "SELECT " + PROJECTION + """
            FROM user_service.message
            WHERE sender_id = :senderId AND client_message_id = :clientMessageId
            """, nativeQuery = true)
    Optional<ChatMessageRow> findMessage(UUID senderId, UUID clientMessageId);

    String VIEWER_HISTORY = "SELECT " + PROJECTION + """
            FROM user_service.message message
            JOIN user_service.conversation_member member
              ON member.conversation_id = message.conversation_id AND member.user_id = :userId
            WHERE message.conversation_id = :conversationId
              AND
            """ + VIEWER_VISIBILITY;

    @Query(value = VIEWER_HISTORY + """
            AND message.sequence < :beforeSequence
            ORDER BY message.sequence DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<ChatMessageRow> history(UUID conversationId, UUID userId, long beforeSequence, int limit);

    @Query(value = VIEWER_HISTORY + """
            AND message.sequence > :afterSequence
            ORDER BY message.sequence ASC
            LIMIT :limit
            """, nativeQuery = true)
    List<ChatMessageRow> newerMessages(UUID conversationId, UUID userId, long afterSequence, int limit);

    @Query(value = """
            SELECT message.id AS message_id, message.sender_id, message.type AS kind,
                   CASE WHEN message.type = 'TEXT' THEN left(message.content->>'text', 160) END AS text
              FROM user_service.message message
              JOIN user_service.conversation_member member
                ON member.conversation_id = message.conversation_id AND member.user_id = :userId
             WHERE message.conversation_id = :conversationId AND message.id IN (:messageIds)
               AND message.deleted_at IS NULL AND
            """ + VIEWER_VISIBILITY, nativeQuery = true)
    List<MessageQuoteRow> findQuotes(UUID conversationId, UUID userId, List<UUID> messageIds);

    @Query(value = """
            WITH member AS (
                SELECT conversation_id, user_id, cleared_before_sequence
                FROM user_service.conversation_member WHERE conversation_id = :conversationId AND user_id = :userId
            ), anchor AS (
                SELECT message.* FROM user_service.message message CROSS JOIN member
                 WHERE message.conversation_id = :conversationId AND message.id = :messageId
                   AND message.deleted_at IS NULL AND
            """ + VIEWER_VISIBILITY + """
            ), surrounding AS (
                (SELECT message.* FROM user_service.message message CROSS JOIN member CROSS JOIN anchor
                  WHERE message.conversation_id = :conversationId AND message.sequence < anchor.sequence AND
            """ + VIEWER_VISIBILITY + """
                  ORDER BY message.sequence DESC LIMIT :sideLimit)
                UNION ALL
                (SELECT message.* FROM user_service.message message CROSS JOIN member CROSS JOIN anchor
                  WHERE message.conversation_id = :conversationId AND message.sequence > anchor.sequence AND
            """ + VIEWER_VISIBILITY + """
                  ORDER BY message.sequence ASC LIMIT :sideLimit)
                UNION ALL SELECT * FROM anchor
            )
            SELECT
            """ + PROJECTION + """
            FROM surrounding message ORDER BY message.sequence
            """, nativeQuery = true)
    List<ChatMessageRow> context(UUID conversationId, UUID userId, UUID messageId, int sideLimit);

    @Query(value = """
            SELECT EXISTS (
                SELECT 1 FROM user_service.message message
                JOIN user_service.conversation_member member
                  ON member.conversation_id = message.conversation_id AND member.user_id = :userId
                WHERE message.id = :messageId AND message.conversation_id = :conversationId
                  AND message.sequence > member.cleared_before_sequence AND message.deleted_at IS NULL
                  AND NOT EXISTS (SELECT 1 FROM user_service.message_visibility hidden
                                  WHERE hidden.message_id = message.id AND hidden.user_id = :userId)
            )
            """, nativeQuery = true)
    boolean isMessageVisible(UUID conversationId, UUID userId, UUID messageId);

    @Query(value = """
            SELECT m.sender_id, m.type AS kind, m.content ->> 'text' AS text, m.created_at, m.edited_at,
                   m.deleted_at IS NOT NULL AS deleted,
                   EXISTS (SELECT 1 FROM user_service.message_visibility visibility
                           WHERE visibility.message_id = m.id AND visibility.user_id = member.user_id) AS hidden
            FROM user_service.message m
            JOIN user_service.conversation_member member
              ON member.conversation_id = m.conversation_id AND member.user_id = :viewerId
            WHERE m.id = :messageId AND m.conversation_id = :conversationId
              AND m.sequence > member.cleared_before_sequence
            """, nativeQuery = true)
    Optional<MessageMutationTarget> findMutationTarget(UUID conversationId, UUID messageId, UUID viewerId);

    @Query(value = """
            UPDATE user_service.message
            SET original_text_digest = COALESCE(original_text_digest, sha256(convert_to(content ->> 'text', 'UTF8'))),
                content = jsonb_set(content, '{text}', to_jsonb(CAST(:text AS text))), edited_at = :editedAt
            WHERE id = :messageId AND conversation_id = :conversationId AND sender_id = :actorId
              AND deleted_at IS NULL AND type = 'TEXT'
            """, nativeQuery = true)
    int updateMessageTextRow(UUID conversationId, UUID messageId, UUID actorId, String text, Instant editedAt);

    @Query(value = """
            WITH hidden AS (
                INSERT INTO user_service.message_visibility (message_id, user_id)
                VALUES (:messageId, :actorId)
                ON CONFLICT (message_id, user_id) DO NOTHING
                RETURNING message_id, user_id
            ), adjusted AS (
                UPDATE user_service.conversation_member member
                SET unread_count = member.unread_count - 1
                FROM hidden JOIN user_service.message message ON message.id = hidden.message_id
                WHERE member.conversation_id = message.conversation_id AND member.user_id = hidden.user_id
                  AND member.unread_count > 0 AND message.sender_id <> member.user_id
                  AND message.deleted_at IS NULL
                  AND message.sequence > GREATEST(member.last_read_sequence, member.cleared_before_sequence)
            )
            SELECT EXISTS (SELECT 1 FROM hidden)
            """, nativeQuery = true)
    boolean hideMessage(UUID messageId, UUID actorId);

    @Query(value = """
            WITH tombstoned AS (
                UPDATE user_service.message
                SET deleted_at = :deletedAt, content = '{}'::jsonb, original_text_digest = NULL
                WHERE id = :messageId AND conversation_id = :conversationId AND sender_id = :actorId
                  AND deleted_at IS NULL
                RETURNING id, conversation_id, sender_id, sequence
            ), adjusted AS (
                UPDATE user_service.conversation_member member
                SET unread_count = member.unread_count - 1
                FROM tombstoned message
                WHERE member.conversation_id = message.conversation_id AND member.user_id <> message.sender_id
                  AND member.unread_count > 0
                  AND message.sequence > GREATEST(member.last_read_sequence, member.cleared_before_sequence)
                  AND NOT EXISTS (SELECT 1 FROM user_service.message_visibility visibility
                                  WHERE visibility.message_id = message.id AND visibility.user_id = member.user_id)
            ), removed_audio AS (
                DELETE FROM user_service.message_voice voice
                USING tombstoned message WHERE voice.message_id = message.id
            )
            SELECT EXISTS (SELECT 1 FROM tombstoned)
            """, nativeQuery = true)
    boolean tombstoneMessage(UUID conversationId, UUID messageId, UUID actorId, Instant deletedAt);

    @Query(value = """
            SELECT EXISTS (SELECT 1 FROM user_service.message
                           WHERE id = :messageId AND deleted_at IS NULL
                             AND original_text_digest = sha256(convert_to(:originalText, 'UTF8')))
            """, nativeQuery = true)
    boolean matchesOriginalText(UUID messageId, String originalText);

    default boolean updateMessageText(UUID conversationId, UUID messageId, UUID actorId, String text, Instant editedAt) {
        return updateMessageTextRow(conversationId, messageId, actorId, text, editedAt) == 1;
    }

    default List<MessageQuoteRow> quotes(UUID conversationId, UUID userId, List<UUID> ids) {
        return ids.isEmpty() ? List.of() : findQuotes(conversationId, userId, ids);
    }

    /** JDBC RETURNING operations that join the surrounding use-case transaction. */
    @Query(value = """
            INSERT INTO user_service.message_reaction (conversation_id, message_id, user_id, reaction)
            VALUES (:conversationId, :messageId, :actorId, :emoji)
            ON CONFLICT (message_id, user_id) DO UPDATE SET reaction = EXCLUDED.reaction
            WHERE message_reaction.reaction IS DISTINCT FROM EXCLUDED.reaction
            """, nativeQuery = true)
    int upsertReaction(UUID conversationId, UUID messageId, UUID actorId, String emoji);

    @Query(value = """
            DELETE FROM user_service.message_reaction
            WHERE conversation_id = :conversationId AND message_id = :messageId AND user_id = :actorId
            """, nativeQuery = true)
    int deleteReaction(UUID conversationId, UUID messageId, UUID actorId);

    /** Fetch only the exact, still unread message, never an arbitrary latest inbox preview. */
    @Query(value = """
            SELECT sender.display_name AS sender_name, sender.avatar_url AS sender_avatar_url,
                   CASE WHEN msg.type = 'TEXT'
                        THEN left(btrim(regexp_replace(msg.content ->> 'text', '[[:space:]]+', ' ', 'g')), 140)
                   END AS text,
                   CASE WHEN msg.type = 'VOICE' AND msg.content ->> 'durationMs' ~ '^[0-9]{1,5} {
        public record AppendedMessage(ChatMessageRow message, long senderUnread) {}
        public record ReadAdvance(long sequence, long unreadCount, boolean moved) {}

        private final JdbcOperations jdbc;
        private final VoiceWaveform waveformCodec;

        Writes(JdbcOperations jdbc, VoiceWaveform waveformCodec) {
            this.jdbc = jdbc;
            this.waveformCodec = waveformCodec;
        }

        public Optional<AppendedMessage> appendMessage(UUID conversationId, UUID senderId,
                UUID recipientId, UUID clientMessageId, MessagePayload body, Instant at, boolean incrementUnread) {
            return jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement("""
                        WITH locked_thread AS (
                            SELECT id, next_sequence, status FROM user_service.conversation
                            WHERE id = ? FOR NO KEY UPDATE
                        ), inserted AS (
                            INSERT INTO user_service.message AS message
                                (conversation_id, sequence, sender_id, client_message_id, type, content, created_at, reply_to_message_id)
                            SELECT locked_thread.id, locked_thread.next_sequence, ?, ?, ?,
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
                        """ + PROJECTION + """
                        , (SELECT COUNT(*) FROM updated_members) AS updated_members,
                          (SELECT unread_count FROM updated_members WHERE user_id = message.sender_id) AS sender_unread
                        FROM inserted message JOIN advanced ON advanced.id = message.conversation_id
                        """)) {
                    statement.setObject(1, conversationId);
                    statement.setObject(2, senderId);
                    statement.setObject(3, clientMessageId);
                    statement.setString(4, body.kind());
                    statement.setString(5, body.text());
                    statement.setString(6, body.reference());
                    statement.setString(7, body.url());
                    statement.setString(8, body.previewUrl());
                    statement.setString(9, body.altText());
                    statement.setObject(10, body.durationMs());
                    statement.setString(11, body.mediaType());
                    statement.setString(12, waveformCodec.serialize(body.waveform()));
                    var gif = body.gifSize();
                    var preview = body.previewSize();
                    statement.setObject(13, gif == null ? null : gif.width());
                    statement.setObject(14, gif == null ? null : gif.height());
                    statement.setObject(15, preview == null ? null : preview.width());
                    statement.setObject(16, preview == null ? null : preview.height());
                    statement.setObject(17, at.atOffset(ZoneOffset.UTC));
                    statement.setObject(18, body.replyToMessageId());
                    statement.setObject(19, recipientId);
                    statement.setBoolean(20, incrementUnread);
                    statement.setObject(21, recipientId);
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
                            SELECT user_id, 1 FROM advanced ORDER BY user_id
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

        /** Only pass message IDs already visible to this viewer under the messaging policy. */
        public Map<UUID, List<MessageReactionSummary>> summaries(List<UUID> messageIds, UUID viewerId) {
            if (messageIds.isEmpty()) return Map.of();
            return jdbc.execute(connection -> {
                var ids = connection.createArrayOf("uuid", messageIds.toArray(UUID[]::new));
                try (var stmt = connection.prepareStatement("""
                        SELECT reaction.message_id, reaction.reaction, COUNT(*) AS reaction_count,
                               BOOL_OR(reaction.user_id = ?) AS reacted_by_me
                        FROM user_service.message_reaction reaction
                        JOIN user_service.message message ON message.id = reaction.message_id
                        WHERE reaction.message_id = ANY(?)
                          AND message.deleted_at IS NULL
                        GROUP BY reaction.message_id, reaction.reaction
                        ORDER BY reaction.message_id, reaction.reaction COLLATE "C"
                        """)) {
                    stmt.setObject(1, viewerId);
                    stmt.setArray(2, ids);
                    try (var rows = stmt.executeQuery()) {
                        Map<UUID, List<MessageReactionSummary>> results = new HashMap<>();
                        while (rows.next()) {
                            results.computeIfAbsent(rows.getObject("message_id", UUID.class), ignored -> new ArrayList<>())
                                    .add(new MessageReactionSummary(rows.getString("reaction"),
                                            rows.getLong("reaction_count"), rows.getBoolean("reacted_by_me")));
                        }
                        results.replaceAll((id, summaries) -> List.copyOf(summaries));
                        return Map.copyOf(results);
                    }
                } finally {
                    ids.free();
                }
            });
        }


    }
}

                        THEN LEAST((msg.content ->> 'durationMs')::integer, 60000)
                   END AS duration_ms
            FROM user_service.message msg
            JOIN user_service.conversation chat ON chat.id = msg.conversation_id
            JOIN user_service.conversation_member member ON member.conversation_id = chat.id
            JOIN user_service.users recipient ON recipient.id = member.user_id AND recipient.status = 'ACTIVE'
            JOIN user_service.users sender ON sender.id = msg.sender_id AND sender.status = 'ACTIVE'
            JOIN user_service.user_preferences prefs ON prefs.user_id = recipient.id
            WHERE member.user_id = :recipientId AND chat.id = :conversationId AND msg.id = :messageId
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
            """, nativeQuery = true)
    Optional<MessagingNotificationPreviewResponse> findNotificationPreview(UUID recipientId, UUID conversationId, UUID messageId);

    @Singleton
    public static class Writes {
        public record AppendedMessage(ChatMessageRow message, long senderUnread) {}
        public record ReadAdvance(long sequence, long unreadCount, boolean moved) {}

        private final JdbcOperations jdbc;
        private final VoiceWaveform waveformCodec;

        Writes(JdbcOperations jdbc, VoiceWaveform waveformCodec) {
            this.jdbc = jdbc;
            this.waveformCodec = waveformCodec;
        }

        public Optional<AppendedMessage> appendMessage(UUID conversationId, UUID senderId,
                UUID recipientId, UUID clientMessageId, MessagePayload body, Instant at, boolean incrementUnread) {
            return jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement("""
                        WITH locked_thread AS (
                            SELECT id, next_sequence, status FROM user_service.conversation
                            WHERE id = ? FOR NO KEY UPDATE
                        ), inserted AS (
                            INSERT INTO user_service.message AS message
                                (conversation_id, sequence, sender_id, client_message_id, type, content, created_at, reply_to_message_id)
                            SELECT locked_thread.id, locked_thread.next_sequence, ?, ?, ?,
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
                        """ + PROJECTION + """
                        , (SELECT COUNT(*) FROM updated_members) AS updated_members,
                          (SELECT unread_count FROM updated_members WHERE user_id = message.sender_id) AS sender_unread
                        FROM inserted message JOIN advanced ON advanced.id = message.conversation_id
                        """)) {
                    statement.setObject(1, conversationId);
                    statement.setObject(2, senderId);
                    statement.setObject(3, clientMessageId);
                    statement.setString(4, body.kind());
                    statement.setString(5, body.text());
                    statement.setString(6, body.reference());
                    statement.setString(7, body.url());
                    statement.setString(8, body.previewUrl());
                    statement.setString(9, body.altText());
                    statement.setObject(10, body.durationMs());
                    statement.setString(11, body.mediaType());
                    statement.setString(12, waveformCodec.serialize(body.waveform()));
                    var gif = body.gifSize();
                    var preview = body.previewSize();
                    statement.setObject(13, gif == null ? null : gif.width());
                    statement.setObject(14, gif == null ? null : gif.height());
                    statement.setObject(15, preview == null ? null : preview.width());
                    statement.setObject(16, preview == null ? null : preview.height());
                    statement.setObject(17, at.atOffset(ZoneOffset.UTC));
                    statement.setObject(18, body.replyToMessageId());
                    statement.setObject(19, recipientId);
                    statement.setBoolean(20, incrementUnread);
                    statement.setObject(21, recipientId);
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
                            SELECT user_id, 1 FROM advanced ORDER BY user_id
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

        /** Only pass message IDs already visible to this viewer under the messaging policy. */
        public Map<UUID, List<MessageReactionSummary>> summaries(List<UUID> messageIds, UUID viewerId) {
            if (messageIds.isEmpty()) return Map.of();
            return jdbc.execute(connection -> {
                var ids = connection.createArrayOf("uuid", messageIds.toArray(UUID[]::new));
                try (var stmt = connection.prepareStatement("""
                        SELECT reaction.message_id, reaction.reaction, COUNT(*) AS reaction_count,
                               BOOL_OR(reaction.user_id = ?) AS reacted_by_me
                        FROM user_service.message_reaction reaction
                        JOIN user_service.message message ON message.id = reaction.message_id
                        WHERE reaction.message_id = ANY(?)
                          AND message.deleted_at IS NULL
                        GROUP BY reaction.message_id, reaction.reaction
                        ORDER BY reaction.message_id, reaction.reaction COLLATE "C"
                        """)) {
                    stmt.setObject(1, viewerId);
                    stmt.setArray(2, ids);
                    try (var rows = stmt.executeQuery()) {
                        Map<UUID, List<MessageReactionSummary>> results = new HashMap<>();
                        while (rows.next()) {
                            results.computeIfAbsent(rows.getObject("message_id", UUID.class), ignored -> new ArrayList<>())
                                    .add(new MessageReactionSummary(rows.getString("reaction"),
                                            rows.getLong("reaction_count"), rows.getBoolean("reacted_by_me")));
                        }
                        results.replaceAll((id, summaries) -> List.copyOf(summaries));
                        return Map.copyOf(results);
                    }
                } finally {
                    ids.free();
                }
            });
        }


    }
}
