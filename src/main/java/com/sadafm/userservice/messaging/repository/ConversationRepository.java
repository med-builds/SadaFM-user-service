package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.domain.Conversation;
import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import com.sadafm.userservice.messaging.domain.ConversationInboxRow;
import com.sadafm.userservice.messaging.domain.ConversationRow;
import com.sadafm.userservice.messaging.domain.MessageRequestRow;
import com.sadafm.userservice.messaging.domain.PendingMessageRequestRow;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.GenericRepository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface ConversationRepository extends GenericRepository<Conversation, UUID> {

    String INBOX_SELECT = """
            SELECT c.id AS "conversationId", c.status, other.user_id AS "participantId",
                   preview.text AS "lastMessagePreview", member.last_activity_at AS "lastActivityAt",
                   member.unread_count AS "unreadCount"
            FROM user_service.conversation_member member
            JOIN user_service.conversation c ON c.id = member.conversation_id
            JOIN user_service.conversation_member other
              ON other.conversation_id = c.id AND other.user_id <> member.user_id
            LEFT JOIN LATERAL (
                SELECT m.content ->> 'text' AS text
                FROM user_service.message m
                WHERE m.conversation_id = c.id
                  AND m.sequence > member.cleared_before_sequence
                  AND m.deleted_at IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM user_service.message_visibility visibility
                      WHERE visibility.message_id = m.id AND visibility.user_id = member.user_id
                  )
                ORDER BY m.sequence DESC
                LIMIT 1
            ) preview ON TRUE
            WHERE member.user_id = :userId AND c.status <> 'PENDING'
            """;

    @Query(value = """
            INSERT INTO user_service.conversation (id, user_low, user_high, status, next_sequence, created_at, updated_at)
            VALUES (:id, :userLow, :userHigh, :status, 1, :createdAt, :createdAt)
            ON CONFLICT (user_low, user_high) DO NOTHING
            """, nativeQuery = true)
    int insertConversation(UUID id, UUID userLow, UUID userHigh, String status, Instant createdAt);

    @Query(value = """
            SELECT id, user_low AS "userLow", user_high AS "userHigh", status, next_sequence AS "nextSequence",
                   0::BIGINT AS "clearedBeforeSequence"
            FROM user_service.conversation
            WHERE user_low = :userLow AND user_high = :userHigh
            """, nativeQuery = true)
    Optional<ConversationRow> findByPair(UUID userLow, UUID userHigh);

    @Query(value = """
            SELECT c.id, c.user_low AS "userLow", c.user_high AS "userHigh", c.status,
                   c.next_sequence AS "nextSequence", member.cleared_before_sequence AS "clearedBeforeSequence"
            FROM user_service.conversation c
            JOIN user_service.conversation_member member ON member.conversation_id = c.id
            WHERE c.id = :conversationId AND member.user_id = :userId
            """, nativeQuery = true)
    Optional<ConversationRow> findForMember(UUID conversationId, UUID userId);

    @Query(value = """
            INSERT INTO user_service.conversation_member (conversation_id, user_id, last_activity_at)
            VALUES (:conversationId, :userId, :createdAt)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int insertMember(UUID conversationId, UUID userId, Instant createdAt);

    @Query(value = """
            INSERT INTO user_service.message_request (conversation_id, requester_id, recipient_id, status, expires_at)
            VALUES (:conversationId, :requesterId, :recipientId, 'PENDING', :expiresAt)
            ON CONFLICT (conversation_id) DO NOTHING
            """, nativeQuery = true)
    int insertRequest(UUID conversationId, UUID requesterId, UUID recipientId, Instant expiresAt);

    @Query(value = """
            SELECT conversation_id AS "conversationId", requester_id AS "requesterId", recipient_id AS "recipientId",
                   status, expires_at AS "expiresAt"
            FROM user_service.message_request
            WHERE conversation_id = :conversationId AND recipient_id = :recipientId
            """, nativeQuery = true)
    Optional<MessageRequestRow> findRequestForRecipient(UUID conversationId, UUID recipientId);

    @Query(value = """
            SELECT request.conversation_id AS "conversationId", request.requester_id AS "requesterId",
                   request.expires_at AS "expiresAt", message.id AS "messageId", message.sequence,
                   message.client_message_id AS "clientMessageId",
                   CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'text' END AS text,
                   message.created_at AS "createdAt"
            FROM user_service.message_request request
            JOIN user_service.message message
              ON message.conversation_id = request.conversation_id AND message.sequence = 1
            WHERE request.recipient_id = :recipientId AND request.status = 'PENDING'
              AND request.expires_at > :now
            ORDER BY request.expires_at ASC, request.conversation_id ASC
            LIMIT :limit
            """, nativeQuery = true)
    List<PendingMessageRequestRow> findPendingRequests(UUID recipientId, Instant now, int limit);

    @Query(value = """
            UPDATE user_service.message_request
            SET status = :status, responded_at = :respondedAt
            WHERE conversation_id = :conversationId AND recipient_id = :recipientId AND status = 'PENDING'
            """, nativeQuery = true)
    int updateRequestStatus(UUID conversationId, UUID recipientId, String status, Instant respondedAt);

    @Query(value = """
            UPDATE user_service.conversation
            SET status = :status, updated_at = :updatedAt
            WHERE id = :conversationId
            """, nativeQuery = true)
    int updateConversationStatus(UUID conversationId, String status, Instant updatedAt);

    @Query(value = """
            UPDATE user_service.conversation
            SET next_sequence = next_sequence + 1, updated_at = :createdAt
            WHERE id = :conversationId
            """, nativeQuery = true)
    int allocateSequence(UUID conversationId, Instant createdAt);

    @Query(value = "SELECT next_sequence - 1 FROM user_service.conversation WHERE id = :conversationId", nativeQuery = true)
    Optional<Long> findAllocatedSequence(UUID conversationId);

    @Query(value = """
            INSERT INTO user_service.message
                (id, conversation_id, sequence, sender_id, client_message_id, type, content, created_at)
            VALUES (:id, :conversationId, :sequence, :senderId, :clientMessageId, 'TEXT', jsonb_build_object('text', :text), :createdAt)
            ON CONFLICT (sender_id, client_message_id) DO NOTHING
            """, nativeQuery = true)
    int insertMessage(UUID id, UUID conversationId, long sequence, UUID senderId,
                      UUID clientMessageId, String text, Instant createdAt);

    @Query(value = """
            SELECT message.id, message.conversation_id AS "conversationId", message.sequence,
                   message.sender_id AS "senderId", message.client_message_id AS "clientMessageId",
                   CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'text' END AS text,
                   message.created_at AS "createdAt",
                   message.edited_at AS "editedAt", message.deleted_at AS "deletedAt"
            FROM user_service.message
            WHERE sender_id = :senderId AND client_message_id = :clientMessageId
            """, nativeQuery = true)
    Optional<ChatMessageRow> findBySenderAndClientMessageId(UUID senderId, UUID clientMessageId);

    @Query(value = """
            UPDATE user_service.conversation_member
            SET last_activity_at = :createdAt
            WHERE conversation_id = :conversationId AND user_id = :senderId
            """, nativeQuery = true)
    int updateSenderActivity(UUID conversationId, UUID senderId, Instant createdAt);

    @Query(value = """
            UPDATE user_service.conversation_member
            SET last_activity_at = :createdAt, unread_count = unread_count + 1
            WHERE conversation_id = :conversationId AND user_id = :recipientId
            """, nativeQuery = true)
    int updateRecipientActivity(UUID conversationId, UUID recipientId, Instant createdAt);

    @Query(value = """
            UPDATE user_service.conversation_member
            SET last_activity_at = :createdAt
            WHERE conversation_id = :conversationId AND user_id = :recipientId
            """, nativeQuery = true)
    int updateRecipientRequestActivity(UUID conversationId, UUID recipientId, Instant createdAt);

    @Query(value = """
            UPDATE user_service.conversation_member member
            SET unread_count = (
                SELECT COUNT(*)
                FROM user_service.message message
                WHERE message.conversation_id = member.conversation_id
                  AND message.sender_id <> member.user_id
                  AND message.sequence > member.last_read_sequence
                  AND message.sequence > member.cleared_before_sequence
                  AND message.deleted_at IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM user_service.message_visibility visibility
                      WHERE visibility.message_id = message.id AND visibility.user_id = member.user_id
                  )
            )
            WHERE member.conversation_id = :conversationId AND member.user_id = :recipientId
            """, nativeQuery = true)
    int refreshUnreadCount(UUID conversationId, UUID recipientId);

    @Query(value = INBOX_SELECT + """
            ORDER BY member.last_activity_at DESC, c.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<ConversationInboxRow> findInbox(UUID userId, int limit);

    @Query(value = INBOX_SELECT + """
              AND (member.last_activity_at, c.id) < (:beforeActivityAt, :beforeConversationId)
            ORDER BY member.last_activity_at DESC, c.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<ConversationInboxRow> findInboxBefore(UUID userId, Instant beforeActivityAt, UUID beforeConversationId, int limit);

    @Query(value = """
            SELECT message.id, message.conversation_id AS "conversationId", message.sequence,
                   message.sender_id AS "senderId", message.client_message_id AS "clientMessageId",
                   CASE WHEN message.deleted_at IS NULL THEN message.content ->> 'text' END AS text,
                   message.created_at AS "createdAt",
                   message.edited_at AS "editedAt", message.deleted_at AS "deletedAt"
            FROM user_service.message message
            JOIN user_service.conversation_member member
              ON member.conversation_id = message.conversation_id AND member.user_id = :userId
            WHERE message.conversation_id = :conversationId
              AND message.sequence < :beforeSequence
              AND message.sequence > member.cleared_before_sequence
              AND NOT EXISTS (
                  SELECT 1 FROM user_service.message_visibility visibility
                  WHERE visibility.message_id = message.id AND visibility.user_id = :userId
              )
            ORDER BY message.sequence DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<ChatMessageRow> findHistory(UUID conversationId, UUID userId, long beforeSequence, int limit);

    @Query(value = """
            WITH boundary AS (
                SELECT member.conversation_id, member.user_id,
                       GREATEST(member.last_read_sequence, member.cleared_before_sequence,
                           LEAST(:throughSequence, COALESCE(visible.max_sequence, member.last_read_sequence))) AS target_sequence
                FROM user_service.conversation_member member
                LEFT JOIN LATERAL (
                    SELECT MAX(message.sequence) AS max_sequence
                    FROM user_service.message message
                    WHERE message.conversation_id = member.conversation_id
                      AND message.sequence <= :throughSequence
                      AND message.deleted_at IS NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM user_service.message_visibility visibility
                          WHERE visibility.message_id = message.id AND visibility.user_id = member.user_id
                      )
                ) visible ON TRUE
                WHERE member.conversation_id = :conversationId AND member.user_id = :userId
                  AND EXISTS (
                      SELECT 1 FROM user_service.conversation conversation
                      WHERE conversation.id = member.conversation_id AND conversation.status = 'ACTIVE'
                  )
            )
            UPDATE user_service.conversation_member member
            SET last_read_sequence = boundary.target_sequence,
                unread_count = (
                    SELECT COUNT(*)
                    FROM user_service.message message
                    WHERE message.conversation_id = member.conversation_id
                      AND message.sender_id <> member.user_id
                      AND message.sequence > boundary.target_sequence
                      AND message.sequence > member.cleared_before_sequence
                      AND message.deleted_at IS NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM user_service.message_visibility visibility
                          WHERE visibility.message_id = message.id AND visibility.user_id = member.user_id
                      )
                )
            FROM boundary
            WHERE member.conversation_id = boundary.conversation_id AND member.user_id = boundary.user_id
            """, nativeQuery = true)
    int advanceReadCursor(UUID conversationId, UUID userId, long throughSequence);

    @Query(value = """
            SELECT last_read_sequence
            FROM user_service.conversation_member
            WHERE conversation_id = :conversationId AND user_id = :userId
            """, nativeQuery = true)
    Optional<Long> findLastReadSequence(UUID conversationId, UUID userId);
}
