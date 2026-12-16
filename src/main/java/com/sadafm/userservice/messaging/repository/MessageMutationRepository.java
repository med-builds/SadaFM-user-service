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
            INSERT INTO user_service.message_visibility (message_id, user_id)
            VALUES (:messageId, :actorId)
            ON CONFLICT (message_id, user_id) DO NOTHING
            """, nativeQuery = true)
    int hide(UUID messageId, UUID actorId);

    @Query(value = """
            UPDATE user_service.message
            SET deleted_at = :deletedAt, content = '{}'::jsonb, original_text_digest = NULL
            WHERE id = :messageId AND conversation_id = :conversationId AND sender_id = :actorId
              AND deleted_at IS NULL
            """, nativeQuery = true)
    int tombstone(UUID conversationId, UUID messageId, UUID actorId, Instant deletedAt);

    @Query(value = """
            SELECT EXISTS (SELECT 1 FROM user_service.message
                           WHERE id = :messageId AND deleted_at IS NULL
                             AND original_text_digest = sha256(convert_to(:originalText, 'UTF8')))
            """, nativeQuery = true)
    boolean matchesOriginalText(UUID messageId, String originalText);

    @Query(value = "DELETE FROM user_service.message_voice WHERE message_id = :messageId", nativeQuery = true)
    int removeVoice(UUID messageId);
}
