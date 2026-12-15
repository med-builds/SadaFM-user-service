package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import com.sadafm.userservice.messaging.domain.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.domain.MessagingContactPolicy;
import com.sadafm.userservice.messaging.domain.Conversation;
import com.sadafm.userservice.messaging.domain.ConversationInboxRow;
import com.sadafm.userservice.messaging.domain.ConversationRow;
import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.domain.MessageRequestRow;
import com.sadafm.userservice.messaging.domain.MessageRequestStatus;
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

    @Query(value = "SELECT contact_policy FROM user_service.messaging_account_policy WHERE user_id = :userId",
            nativeQuery = true)
    Optional<MessagingAccountPolicy> findPolicy(UUID userId);

    @Query(value = """
            SELECT contact_policy FROM user_service.messaging_account_policy
            WHERE user_id = :recipientId FOR SHARE
            """, nativeQuery = true)
    Optional<MessagingAccountPolicy> lockRecipientPolicy(UUID recipientId);

    @Query(value = """
            INSERT INTO user_service.messaging_account_policy (user_id, contact_policy)
            VALUES (:userId, :policy)
            ON CONFLICT (user_id) DO UPDATE SET contact_policy = EXCLUDED.contact_policy
            """, nativeQuery = true)
    int updatePolicy(UUID userId, MessagingContactPolicy policy);

    String INBOX_SELECT = """
            SELECT c.id AS conversation_id, c.status, other.user_id AS participant_id,
                   preview.text AS last_message_preview, member.last_activity_at AS last_activity_at,
                   member.unread_count AS unread_count,
                   preview.kind AS last_message_kind, preview.duration_ms AS last_message_duration_ms
            FROM user_service.conversation_member member
            JOIN user_service.conversation c ON c.id = member.conversation_id
            JOIN user_service.conversation_member other
              ON other.conversation_id = c.id AND other.user_id <> member.user_id
            LEFT JOIN LATERAL (
                SELECT CASE m.type WHEN 'GIF' THEN 'GIF' WHEN 'VOICE' THEN 'Voice message' ELSE m.content ->> 'text' END AS text,
                       CASE WHEN m.type IN ('TEXT', 'GIF', 'VOICE') THEN m.type END AS kind,
                       CASE WHEN m.type = 'VOICE' THEN (m.content ->> 'durationMs')::integer END AS duration_ms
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
            WHERE member.user_id = :userId AND c.status NOT IN ('PENDING', 'RESTRICTED')
              AND EXISTS (SELECT 1 FROM user_service.users peer
                          WHERE peer.id = other.user_id AND peer.status = 'ACTIVE'
                            AND (:query = '' OR strpos(lower(peer.display_name), lower(:query)) > 0))
              AND (NOT :unreadOnly OR member.unread_count > 0)
              AND NOT EXISTS (SELECT 1 FROM user_service.blocks block
                              WHERE (block.blocker_id = :userId AND block.blocked_id = other.user_id)
                                 OR (block.blocked_id = :userId AND block.blocker_id = other.user_id))
            """;

    @Query(value = """
            INSERT INTO user_service.conversation (id, user_low, user_high, status, next_sequence, created_at, updated_at)
            VALUES (:id, :userLow, :userHigh, :status, 1, :createdAt, :createdAt)
            ON CONFLICT (user_low, user_high) DO NOTHING
            """, nativeQuery = true)
    int insertConversation(UUID id, UUID userLow, UUID userHigh, ConversationStatus status, Instant createdAt);

    @Query(value = """
            SELECT id, user_low AS user_low, user_high AS user_high, status
            FROM user_service.conversation
            WHERE user_low = :userLow AND user_high = :userHigh
            """, nativeQuery = true)
    Optional<ConversationRow> findByPair(UUID userLow, UUID userHigh);

    @Query(value = """
            SELECT c.id, c.user_low AS user_low, c.user_high AS user_high, c.status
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
            SELECT conversation_id AS conversation_id, requester_id AS requester_id, recipient_id AS recipient_id,
                   status, expires_at AS expires_at
            FROM user_service.message_request
            WHERE conversation_id = :conversationId AND recipient_id = :recipientId
            """, nativeQuery = true)
    Optional<MessageRequestRow> findRequestForRecipient(UUID conversationId, UUID recipientId);

    String PENDING_SELECT = """
            SELECT request.conversation_id AS conversation_id, request.requester_id AS requester_id,
                   request.expires_at AS expires_at, message.id AS message_id, message.sequence,
                   message.client_message_id AS client_message_id, message.content ->> 'text' AS text,
                   message.created_at AS created_at
            FROM user_service.message_request request
            JOIN user_service.conversation conversation ON conversation.id = request.conversation_id
            JOIN user_service.conversation_member member ON member.conversation_id = conversation.id
                                                       AND member.user_id = request.recipient_id
            JOIN user_service.message message ON message.conversation_id = request.conversation_id
                                             AND message.sequence = 1 AND message.sender_id = request.requester_id
            WHERE request.recipient_id = :recipientId AND request.status = 'PENDING'
              AND conversation.status = 'PENDING' AND request.expires_at > :now
              AND message.deleted_at IS NULL AND message.sequence > member.cleared_before_sequence
              AND EXISTS (SELECT 1 FROM user_service.users sender
                          WHERE sender.id = request.requester_id AND sender.status = 'ACTIVE')
              AND NOT EXISTS (SELECT 1 FROM user_service.blocks block
                              WHERE (block.blocker_id = :recipientId AND block.blocked_id = request.requester_id)
                                 OR (block.blocked_id = :recipientId AND block.blocker_id = request.requester_id))
              AND NOT EXISTS (SELECT 1 FROM user_service.message_visibility hidden
                              WHERE hidden.message_id = message.id AND hidden.user_id = :recipientId)
            """;

    String PENDING_ORDER = " ORDER BY request.expires_at, request.conversation_id LIMIT :limit";

    @Query(value = PENDING_SELECT + PENDING_ORDER, nativeQuery = true)
    List<PendingMessageRequestRow> findPendingRequests(UUID recipientId, Instant now, int limit);

    @Query(value = PENDING_SELECT + """
              AND (request.expires_at, request.conversation_id) > (:afterExpiresAt, :afterConversationId)
            """ + PENDING_ORDER, nativeQuery = true)
    List<PendingMessageRequestRow> findPendingRequestsAfter(UUID recipientId, Instant now,
                                                          Instant afterExpiresAt, UUID afterConversationId, int limit);

    @Query(value = """
            UPDATE user_service.message_request
            SET status = :status, responded_at = :respondedAt
            WHERE conversation_id = :conversationId AND recipient_id = :recipientId AND status = 'PENDING'
            """, nativeQuery = true)
    int updateRequestStatus(UUID conversationId, UUID recipientId, MessageRequestStatus status, Instant respondedAt);

    @Query(value = """
            UPDATE user_service.conversation
            SET status = :status, updated_at = :updatedAt
            WHERE id = :conversationId
            """, nativeQuery = true)
    int updateConversationStatus(UUID conversationId, ConversationStatus status, Instant updatedAt);

    @Query(value = """
            SELECT message.id, message.conversation_id AS conversation_id, message.sequence,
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
                   CASE WHEN message.deleted_at IS NULL THEN (message.content -> 'waveform')::text END AS waveform_json
            FROM user_service.message
            WHERE sender_id = :senderId AND client_message_id = :clientMessageId
            """, nativeQuery = true)
    Optional<ChatMessageRow> findBySenderAndClientMessageId(UUID senderId, UUID clientMessageId);

    @Query(value = """
            UPDATE user_service.conversation_member
            SET last_activity_at = :createdAt,
                unread_count = unread_count + CASE WHEN user_id = :recipientId AND :incrementUnread
                                                   THEN 1 ELSE 0 END
            WHERE conversation_id = :conversationId AND user_id IN (:senderId, :recipientId)
            """, nativeQuery = true)
    int updateMemberActivity(UUID conversationId, UUID senderId, UUID recipientId, Instant createdAt,
                             boolean incrementUnread);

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
    List<ConversationInboxRow> findInbox(UUID userId, int limit, boolean unreadOnly, String query);

    @Query(value = INBOX_SELECT + """
              AND (member.last_activity_at, c.id) < (:beforeActivityAt, :beforeConversationId)
            ORDER BY member.last_activity_at DESC, c.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<ConversationInboxRow> findInboxBefore(UUID userId, Instant beforeActivityAt, UUID beforeConversationId, int limit, boolean unreadOnly, String query);

    @Query(value = """
            SELECT message.id, message.conversation_id AS conversation_id, message.sequence,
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
                   CASE WHEN message.deleted_at IS NULL THEN (message.content -> 'waveform')::text END AS waveform_json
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
