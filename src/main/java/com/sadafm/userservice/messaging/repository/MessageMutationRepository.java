package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.domain.Conversation;
import com.sadafm.userservice.messaging.domain.MessageMutationTarget;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.GenericRepository;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface MessageMutationRepository extends GenericRepository<Conversation, UUID> {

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
    Optional<MessageMutationTarget> findTarget(UUID conversationId, UUID messageId, UUID viewerId);

    @Query(value = """
            UPDATE user_service.message
            SET original_text_digest = COALESCE(original_text_digest, sha256(convert_to(content ->> 'text', 'UTF8'))),
                content = jsonb_set(content, '{text}', to_jsonb(CAST(:text AS text))), edited_at = :editedAt
            WHERE id = :messageId AND conversation_id = :conversationId AND sender_id = :actorId
              AND deleted_at IS NULL AND type = 'TEXT'
            """, nativeQuery = true)
    int updateText(UUID conversationId, UUID messageId, UUID actorId, String text, Instant editedAt);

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
    boolean hide(UUID messageId, UUID actorId);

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
    boolean tombstone(UUID conversationId, UUID messageId, UUID actorId, Instant deletedAt);

    @Query(value = """
            SELECT EXISTS (SELECT 1 FROM user_service.message
                           WHERE id = :messageId AND deleted_at IS NULL
                             AND original_text_digest = sha256(convert_to(:originalText, 'UTF8')))
            """, nativeQuery = true)
    boolean matchesOriginalText(UUID messageId, String originalText);

}
