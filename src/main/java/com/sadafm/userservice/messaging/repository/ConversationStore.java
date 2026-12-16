package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.MessagingModels.ConversationMemberState;
import com.sadafm.userservice.messaging.MessagingModels.MessageMutationTarget;
import com.sadafm.userservice.messaging.MessagingModels.ConversationUnreadSummaryResponse;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageRow;
import com.sadafm.userservice.messaging.MessagingModels.MessageQuoteRow;
import com.sadafm.userservice.messaging.MessagingModels.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.MessagingModels.MessagingContactPolicy;
import com.sadafm.userservice.messaging.MessagingModels.Conversation;
import com.sadafm.userservice.messaging.MessagingModels.ConversationInboxRow;
import com.sadafm.userservice.messaging.MessagingModels.ConversationRow;
import com.sadafm.userservice.messaging.MessagingModels.ConversationStatus;
import com.sadafm.userservice.messaging.MessagingModels.MessageRequestRow;
import com.sadafm.userservice.messaging.MessagingModels.MessageRequestStatus;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestRow;
import com.sadafm.userservice.messaging.MessagingModels.SendPreflight;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.GenericRepository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
public interface ConversationStore extends GenericRepository<Conversation, UUID> {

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
                   preview.kind AS last_message_kind, preview.duration_ms AS last_message_duration_ms,
                   member.muted_until, member.muted_indefinitely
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
    int createConversation(UUID id, UUID userLow, UUID userHigh, ConversationStatus status, Instant createdAt);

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
            SELECT peer.id
            FROM user_service.conversation c
            JOIN user_service.conversation_member member
              ON member.conversation_id = c.id AND member.user_id = :userId
            JOIN user_service.users actor ON actor.id = member.user_id AND actor.status = 'ACTIVE'
            JOIN user_service.users peer ON peer.id = CASE WHEN c.user_low = :userId
                THEN c.user_high ELSE c.user_low END AND peer.status = 'ACTIVE'
            WHERE c.id = :conversationId AND c.status = 'ACTIVE'
              AND NOT EXISTS (SELECT 1 FROM user_service.social_block_pairs block
                              WHERE (block.blocker_id = :userId AND block.blocked_id = peer.id)
                                 OR (block.blocked_id = :userId AND block.blocker_id = peer.id))
            """, nativeQuery = true)
    Optional<UUID> findActivePeer(UUID conversationId, UUID userId);


    @Query(value = """
            WITH pair AS (
                SELECT thread.status, CASE WHEN thread.user_low = :senderId
                    THEN thread.user_high ELSE thread.user_low END AS recipient_id
                FROM user_service.conversation thread
                JOIN user_service.conversation_member member ON member.conversation_id = thread.id
                WHERE thread.id = :conversationId AND member.user_id = :senderId
            )
            SELECT pair.recipient_id, pair.status,
                   sender.status = 'ACTIVE' AS sender_active, recipient.status = 'ACTIVE' AS recipient_active,
                   policy.contact_policy,
                   EXISTS (SELECT 1 FROM user_service.social_block_pairs block
                           WHERE (block.blocker_id = :senderId AND block.blocked_id = pair.recipient_id)
                              OR (block.blocker_id = pair.recipient_id AND block.blocked_id = :senderId)) AS blocked,
                   EXISTS (SELECT 1 FROM user_service.message message
                           WHERE message.sender_id = :senderId AND message.client_message_id = :clientMessageId)
                       AS retry_candidate
            FROM pair
            LEFT JOIN user_service.users sender ON sender.id = :senderId
            LEFT JOIN user_service.users recipient ON recipient.id = pair.recipient_id
            LEFT JOIN user_service.messaging_account_policy policy ON policy.user_id = pair.recipient_id
            """, nativeQuery = true)
    Optional<SendPreflight> findSendPreflight(UUID conversationId, UUID senderId, UUID clientMessageId);

    @Query(value = """
            INSERT INTO user_service.conversation_member (conversation_id, user_id, last_activity_at)
            VALUES (:conversationId, :userLow, :createdAt), (:conversationId, :userHigh, :createdAt)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int insertMembers(UUID conversationId, UUID userLow, UUID userHigh, Instant createdAt);

    @Query(value = """
            INSERT INTO user_service.message_request (conversation_id, requester_id, recipient_id, status, expires_at)
            VALUES (:conversationId, :requesterId, :recipientId, 'PENDING', :expiresAt)
            ON CONFLICT (conversation_id) DO NOTHING
            """, nativeQuery = true)
    int createRequest(UUID conversationId, UUID requesterId, UUID recipientId, Instant expiresAt);

    @Query(value = """
            SELECT conversation_id AS conversation_id, requester_id AS requester_id, recipient_id AS recipient_id,
                   status, expires_at AS expires_at
            FROM user_service.message_request
            WHERE conversation_id = :conversationId AND recipient_id = :recipientId
            """, nativeQuery = true)
    Optional<MessageRequestRow> findRequest(UUID conversationId, UUID recipientId);

    String PENDING_SELECT = """
            SELECT request.conversation_id AS conversation_id, request.requester_id AS requester_id,
                   request.expires_at AS expires_at, request.seen_at AS seen_at, message.id AS message_id, message.sequence,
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

    @Query(value = """
            WITH unread AS (
                SELECT COALESCE(SUM(member.unread_count), 0)::bigint AS unread_messages,
                       COUNT(*) AS unread_conversations
                FROM user_service.conversation_member member
                JOIN user_service.conversation conversation ON conversation.id = member.conversation_id
                JOIN user_service.users peer ON peer.id = CASE WHEN conversation.user_low = member.user_id
                                                           THEN conversation.user_high ELSE conversation.user_low END
                WHERE member.user_id = :recipientId AND member.unread_count > 0
                  AND conversation.status = 'ACTIVE' AND peer.status = 'ACTIVE'
                  AND NOT EXISTS (SELECT 1 FROM user_service.blocks block
                                  WHERE (block.blocker_id = :recipientId AND block.blocked_id = peer.id)
                                     OR (block.blocked_id = :recipientId AND block.blocker_id = peer.id))
            ), pending AS (
            """ + PENDING_SELECT + """
            )
            SELECT unread.unread_messages, unread.unread_conversations,
                   attention.pending_requests, attention.unseen_requests
            FROM unread
            CROSS JOIN (
                SELECT COUNT(*) AS pending_requests, COUNT(*) FILTER (WHERE seen_at IS NULL) AS unseen_requests
                FROM pending
            ) attention
            """, nativeQuery = true)
    ConversationUnreadSummaryResponse unreadSummary(UUID recipientId, Instant now);

    @Query(value = """
            SELECT last_read_sequence, muted_until, muted_indefinitely
            FROM user_service.conversation_member
            WHERE conversation_id = :conversationId AND user_id = :userId
            """, nativeQuery = true)
    Optional<ConversationMemberState> findMemberState(UUID conversationId, UUID userId);

    @Query(value = """
            UPDATE user_service.conversation_member
            SET muted_until = :mutedUntil, muted_indefinitely = :mutedIndefinitely
            WHERE conversation_id = :conversationId AND user_id = :userId
            """, nativeQuery = true)
    int updateMuteRow(UUID conversationId, UUID userId, @Nullable Instant mutedUntil, boolean mutedIndefinitely);

    @Query(value = PENDING_SELECT + """
              AND request.conversation_id = :conversationId
            """, nativeQuery = true)
    Optional<PendingMessageRequestRow> findVisiblePendingRequest(UUID recipientId, UUID conversationId, Instant now);

    @Query(value = """
            UPDATE user_service.message_request
            SET seen_at = :now
            WHERE conversation_id = :conversationId AND recipient_id = :recipientId AND seen_at IS NULL
              AND status = 'PENDING' AND expires_at > :now
            """, nativeQuery = true)
    int markRequestSeenRow(UUID recipientId, UUID conversationId, Instant now);

    String PENDING_ORDER = " ORDER BY request.expires_at, request.conversation_id LIMIT :limit";

    @Query(value = PENDING_SELECT + PENDING_ORDER, nativeQuery = true)
    List<PendingMessageRequestRow> pendingRequests(UUID recipientId, Instant now, int limit);

    @Query(value = PENDING_SELECT + """
              AND (request.expires_at, request.conversation_id) > (:afterExpiresAt, :afterConversationId)
            """ + PENDING_ORDER, nativeQuery = true)
    List<PendingMessageRequestRow> pendingRequestsAfter(UUID recipientId, Instant now,
                                                          Instant afterExpiresAt, UUID afterConversationId, int limit);

    @Query(value = """
            UPDATE user_service.message_request
            SET status = :status, responded_at = :respondedAt
            WHERE conversation_id = :conversationId AND recipient_id = :recipientId AND status = 'PENDING'
            """, nativeQuery = true)
    int updateRequest(UUID conversationId, UUID recipientId, MessageRequestStatus status, Instant respondedAt);

    @Query(value = """
            UPDATE user_service.conversation
            SET status = :status, updated_at = :updatedAt
            WHERE id = :conversationId
            """, nativeQuery = true)
    int updateStatus(UUID conversationId, ConversationStatus status, Instant updatedAt);

    @Query(value = "SELECT " + MessageSql.PROJECTION + """
            FROM user_service.message
            WHERE sender_id = :senderId AND client_message_id = :clientMessageId
            """, nativeQuery = true)
    Optional<ChatMessageRow> findMessage(UUID senderId, UUID clientMessageId);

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
            ORDER BY member.last_activity_at DESC, member.conversation_id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<ConversationInboxRow> findInbox(UUID userId, int limit, boolean unreadOnly, String query);

    @Query(value = INBOX_SELECT + """
              AND (member.last_activity_at, member.conversation_id) < (:beforeActivityAt, :beforeConversationId)
            ORDER BY member.last_activity_at DESC, member.conversation_id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<ConversationInboxRow> findInboxBefore(UUID userId, Instant beforeActivityAt, UUID beforeConversationId, int limit, boolean unreadOnly, String query);

    String VIEWER_HISTORY = "SELECT " + MessageSql.PROJECTION + """
            FROM user_service.message message
            JOIN user_service.conversation_member member
              ON member.conversation_id = message.conversation_id AND member.user_id = :userId
            WHERE message.conversation_id = :conversationId
              AND
            """ + MessageSql.VIEWER_VISIBILITY;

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
            """ + MessageSql.VIEWER_VISIBILITY, nativeQuery = true)
    List<MessageQuoteRow> findQuotes(UUID conversationId, UUID userId, List<UUID> messageIds);

    @Query(value = """
            WITH member AS (
                SELECT conversation_id, user_id, cleared_before_sequence
                FROM user_service.conversation_member WHERE conversation_id = :conversationId AND user_id = :userId
            ), anchor AS (
                SELECT message.* FROM user_service.message message CROSS JOIN member
                 WHERE message.conversation_id = :conversationId AND message.id = :messageId
                   AND message.deleted_at IS NULL AND
            """ + MessageSql.VIEWER_VISIBILITY + """
            ), surrounding AS (
                (SELECT message.* FROM user_service.message message CROSS JOIN member CROSS JOIN anchor
                  WHERE message.conversation_id = :conversationId AND message.sequence < anchor.sequence AND
            """ + MessageSql.VIEWER_VISIBILITY + """
                  ORDER BY message.sequence DESC LIMIT :sideLimit)
                UNION ALL
                (SELECT message.* FROM user_service.message message CROSS JOIN member CROSS JOIN anchor
                  WHERE message.conversation_id = :conversationId AND message.sequence > anchor.sequence AND
            """ + MessageSql.VIEWER_VISIBILITY + """
                  ORDER BY message.sequence ASC LIMIT :sideLimit)
                UNION ALL SELECT * FROM anchor
            )
            SELECT
            """ + MessageSql.PROJECTION + """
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

    default void addMembers(UUID conversationId, UUID userLow, UUID userHigh, Instant createdAt) {
        if (insertMembers(conversationId, userLow, userHigh, createdAt) != 2) {
            throw new IllegalStateException("Expected exactly two new conversation members");
        }
    }

    default boolean markRequestSeen(UUID recipientId, UUID conversationId, Instant now) {
        return markRequestSeenRow(recipientId, conversationId, now) == 1;
    }

    default boolean updateMute(UUID conversationId, UUID userId, @Nullable Instant until, boolean indefinitely) {
        return updateMuteRow(conversationId, userId, until, indefinitely) == 1;
    }

    default List<ConversationInboxRow> inbox(UUID userId, @Nullable Instant beforeActivityAt,
                                            @Nullable UUID beforeConversationId, int limit) {
        return inbox(userId, beforeActivityAt, beforeConversationId, limit, false, "");
    }

    default List<ConversationInboxRow> inbox(UUID userId, @Nullable Instant beforeActivityAt,
                                            @Nullable UUID beforeConversationId, int limit,
                                            boolean unreadOnly, String query) {
        return beforeActivityAt == null ? findInbox(userId, limit, unreadOnly, query)
                : findInboxBefore(userId, beforeActivityAt, beforeConversationId, limit, unreadOnly, query);
    }

    default List<MessageQuoteRow> quotes(UUID conversationId, UUID userId, List<UUID> ids) {
        return ids.isEmpty() ? List.of() : findQuotes(conversationId, userId, ids);
    }
}
