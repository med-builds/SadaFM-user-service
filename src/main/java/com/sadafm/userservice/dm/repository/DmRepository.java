package com.sadafm.userservice.dm.repository;

import com.sadafm.userservice.dm.domain.DmConversationRow;
import com.sadafm.userservice.dm.domain.DmMessageEntity;
import com.sadafm.userservice.dm.domain.InboxRow;
import com.sadafm.userservice.dm.domain.ReplyTargetRow;
import com.sadafm.userservice.dm.dto.ThreadChange;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.CrudRepository;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
public interface DmRepository extends CrudRepository<DmMessageEntity, UUID> {

    @Query("SELECT * FROM dm_schema.dm_conversations WHERE user_low_id = :lowId AND user_high_id = :highId")
    Optional<DmConversationRow> findConversationByPair(UUID lowId, UUID highId);

    @Query("SELECT * FROM dm_schema.dm_conversations WHERE id = :id")
    Optional<DmConversationRow> findConversationById(UUID id);

    @Query("""
        INSERT INTO dm_schema.dm_conversations
            (id, user_low_id, user_high_id, state, requested_by_id, last_message_at, request_expires_at)
        VALUES (:id, :lowId, :highId, :state, :requestedById, :now, :requestExpiresAt)
        ON CONFLICT (user_low_id, user_high_id) DO NOTHING
        """)
    void insertConversationIfAbsent(UUID id, UUID lowId, UUID highId, String state, UUID requestedById, Instant now, @Nullable Instant requestExpiresAt);

    @Query("""
        UPDATE dm_schema.dm_conversations SET state = :state, request_expires_at = NULL, declined_until = :declinedUntil
        WHERE id = :conversationId AND requested_by_id <> :recipientId
          AND state = 'PENDING_REQUEST' AND request_expires_at > NOW() AND last_message_id IS NOT NULL
        """)
    int resolveRequest(UUID conversationId, UUID recipientId, String state, @Nullable Instant declinedUntil);

    @Query("""
        WITH expired AS (
            UPDATE dm_schema.dm_conversations SET state = 'EXPIRED'
            WHERE id IN (SELECT id FROM dm_schema.dm_conversations
                WHERE state = 'PENDING_REQUEST' AND request_expires_at <= NOW()
                ORDER BY request_expires_at, id LIMIT :limit FOR UPDATE SKIP LOCKED)
            RETURNING id
        ), queued AS (
            INSERT INTO dm_schema.dm_media_cleanup_queue (object_key, reason)
            SELECT DISTINCT m.media_object_key, 'REQUEST_EXPIRED'
            FROM dm_schema.dm_messages m JOIN expired e ON e.id = m.conversation_id
            WHERE m.media_object_key IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM dm_schema.dm_message_reports r WHERE r.message_id = m.id)
            ON CONFLICT DO NOTHING
        )
        UPDATE dm_schema.dm_conversation_members m SET archived_at = COALESCE(m.archived_at, NOW())
        FROM expired e WHERE m.conversation_id = e.id
        """)
    int expireRequests(int limit);

    @Query("""
        UPDATE dm_schema.dm_conversations
        SET state = :state, requested_by_id = :actorId, request_expires_at = :expiresAt,
            declined_until = NULL, pending_message_count = 0, last_message_at = :now,
            last_message_id = NULL, last_message_kind = NULL, last_message_preview = NULL
        WHERE id = :conversationId AND (state = 'EXPIRED'
           OR (state = 'DECLINED' AND declined_until <= NOW())
           OR (state = 'PENDING_REQUEST' AND request_expires_at <= NOW()))
        """)
    int reopenRequest(UUID conversationId, UUID actorId, String state, @Nullable Instant expiresAt, Instant now);

    @Query("UPDATE dm_schema.dm_conversation_members SET archived_at = NULL, sort_at = :now, unread_count = 0 WHERE conversation_id = :conversationId")
    void unarchiveMembers(UUID conversationId, Instant now);

    @Query("""
        UPDATE dm_schema.dm_conversations SET pending_message_count = pending_message_count + 1
        WHERE id = :conversationId AND state = 'PENDING_REQUEST'
          AND request_expires_at > NOW() AND pending_message_count < :maxCount
        """)
    int reservePendingMessage(UUID conversationId, int maxCount);

    @Query("""
        INSERT INTO dm_schema.dm_conversation_members (conversation_id, user_id, sort_at)
        SELECT c.id, :userId, c.last_message_at
        FROM dm_schema.dm_conversations c
        WHERE c.id = :conversationId
        ON CONFLICT DO NOTHING
        """)
    void ensureMember(UUID conversationId, UUID userId);

    @Query("""
        WITH updated AS (
            UPDATE dm_schema.dm_conversation_members
            SET sort_at = GREATEST(sort_at, :createdAt),
                unread_count = CASE WHEN user_id <> :senderId THEN unread_count + 1 ELSE unread_count END,
                archived_at = CASE
                    WHEN :active AND user_id <> :senderId AND (muted_until IS NULL OR muted_until <= :createdAt)
                    THEN NULL ELSE archived_at END
            WHERE conversation_id = :conversationId
            RETURNING user_id, archived_at, muted_until
        )
        SELECT COALESCE(muted_until > :createdAt, FALSE) AS muted, archived_at IS NOT NULL AS archived
        FROM updated WHERE user_id <> :senderId
        """)
    MemberDelivery recordMemberMessageSent(UUID conversationId, UUID senderId, Instant createdAt, boolean active);

    @Introspected
    record MemberDelivery(boolean muted, boolean archived) {}

    @Query("""
        UPDATE dm_schema.dm_conversation_members member
        SET unread_count = (
            SELECT COUNT(*)::integer FROM dm_schema.dm_messages msg
            WHERE msg.conversation_id = member.conversation_id
              AND msg.sender_id <> member.user_id
              AND msg.deleted_at IS NULL
              AND NOT (member.user_id = ANY(msg.hidden_for_user_ids))
              AND (member.last_read_at IS NULL OR (msg.created_at, msg.id) > (member.last_read_at, member.last_read_message_id))
        )
        WHERE member.conversation_id = :conversationId AND member.user_id = :userId
        """)
    void recomputeMemberUnread(UUID conversationId, UUID userId);

    @Query("UPDATE dm_schema.dm_conversation_members SET muted_until = :mutedUntil WHERE conversation_id = :conversationId AND user_id = :userId")
    int updateMute(UUID conversationId, UUID userId, @Nullable Instant mutedUntil);

    @Query("UPDATE dm_schema.dm_conversation_members SET archived_at = :archivedAt WHERE conversation_id = :conversationId AND user_id = :userId")
    int updateArchive(UUID conversationId, UUID userId, @Nullable Instant archivedAt);

    @Query("""
        UPDATE dm_schema.dm_conversation_members member
        SET last_read_message_id = target.id,
            last_read_at = target.created_at,
            unread_count = (
                SELECT COUNT(*)::integer FROM dm_schema.dm_messages msg
                WHERE msg.conversation_id = member.conversation_id
                  AND msg.sender_id <> :userId
                  AND msg.deleted_at IS NULL
                  AND NOT (:userId = ANY(msg.hidden_for_user_ids))
                  AND (msg.created_at, msg.id) > (target.created_at, target.id)
            )
        FROM dm_schema.dm_messages target
        WHERE member.conversation_id = :conversationId AND member.user_id = :userId
          AND target.conversation_id = member.conversation_id AND target.id = :messageId
          AND target.deleted_at IS NULL AND NOT (:userId = ANY(target.hidden_for_user_ids))
          AND (member.last_read_message_id IS NULL
               OR (member.last_read_at, member.last_read_message_id) < (target.created_at, target.id))
        """)
    int advanceReadCursor(UUID conversationId, UUID userId, UUID messageId);

    String INBOX_PROJECTION = """
        SELECT c.id, c.user_low_id, c.user_high_id, c.state, c.requested_by_id,
               c.last_message_id,
               CASE WHEN last_msg.deleted_at IS NULL AND NOT (:userId = ANY(last_msg.hidden_for_user_ids))
                 THEN c.last_message_kind END AS last_message_kind,
               CASE WHEN last_msg.deleted_at IS NULL AND NOT (:userId = ANY(last_msg.hidden_for_user_ids))
                 THEN CASE WHEN last_msg.kind = 'CORRECTION' AND (last_msg.reply_to_message_id IS NOT NULL OR last_msg.body IS NULL)
                   THEN 'Correction' ELSE c.last_message_preview END
               END AS last_message_preview,
               c.last_message_at,
               m.last_read_message_id, m.muted_until, m.archived_at,
               m.unread_count, c.request_expires_at
        FROM dm_schema.dm_conversation_members m
        JOIN dm_schema.dm_conversations c
          ON c.id = m.conversation_id
        LEFT JOIN dm_schema.dm_messages last_msg
          ON last_msg.id = c.last_message_id AND last_msg.conversation_id = c.id
        """;

    @Query(INBOX_PROJECTION + """
        WHERE m.user_id = :userId
          AND (c.state = 'ACTIVE' OR (c.state = 'PENDING_REQUEST' AND c.request_expires_at > NOW())
            OR (:tab = 'ARCHIVED' AND c.state = 'EXPIRED'))
          AND (c.requested_by_id = :userId OR c.state IN ('ACTIVE', 'EXPIRED') OR c.last_message_id IS NOT NULL)
          AND (
               (:tab = 'ARCHIVED' AND m.archived_at IS NOT NULL)
            OR (:tab = 'REQUESTS' AND m.archived_at IS NULL AND c.state = 'PENDING_REQUEST' AND c.requested_by_id <> :userId)
            OR (:tab = 'PRIMARY'  AND m.archived_at IS NULL AND (c.state = 'ACTIVE' OR c.requested_by_id = :userId))
          )
          AND (CAST(:cursorAt AS timestamptz) IS NULL OR (m.sort_at, m.conversation_id) < (:cursorAt, :cursorId))
        ORDER BY m.sort_at DESC, m.conversation_id DESC
        LIMIT :limitPlusOne
        """)
    List<InboxRow> findInboxSlice(UUID userId, String tab, @Nullable Instant cursorAt, @Nullable UUID cursorId, int limitPlusOne);

    @Query(INBOX_PROJECTION + """
        WHERE m.conversation_id = :conversationId AND m.user_id = :userId
          AND (c.state IN ('ACTIVE', 'EXPIRED') OR
               (c.state = 'PENDING_REQUEST' AND c.request_expires_at > NOW()
                 AND (c.requested_by_id = :userId OR c.last_message_id IS NOT NULL)))
        """)
    Optional<InboxRow> findConversationSummary(UUID userId, UUID conversationId);

    @Query("""
        SELECT COUNT(*)
        FROM dm_schema.dm_conversation_members m
        JOIN dm_schema.dm_conversations c ON c.id = m.conversation_id
        WHERE m.user_id = :userId AND m.archived_at IS NULL AND m.unread_count > 0
          AND (c.state = 'ACTIVE' OR (c.state = 'PENDING_REQUEST' AND c.request_expires_at > NOW()))
        """)
    long countUnreadConversations(UUID userId);

    @Query("""
        INSERT INTO dm_schema.dm_messages
            (id, conversation_id, sender_id, client_msg_id, kind, body, corrected_body, media_url,
             media_object_key, voice_duration_ms, voice_codec, voice_waveform_json, created_at, reply_to_message_id, room_invitation_json, client_payload_hash)
        VALUES (:id, :conversationId, :senderId, :clientMsgId, :kind, :body, :correctedBody, :mediaUrl,
                :mediaObjectKey, :voiceDurationMs, :voiceCodec, :waveformJson, :createdAt, :replyToMessageId, :roomInvitationJson, :clientPayloadHash)
        ON CONFLICT (sender_id, client_msg_id) DO NOTHING
        """)
    int insertMessage(UUID id, UUID conversationId, UUID senderId, UUID clientMsgId, String kind,
                      @Nullable String body, @Nullable String correctedBody, @Nullable String mediaUrl,
                      @Nullable String mediaObjectKey, @Nullable Integer voiceDurationMs,
                      @Nullable String voiceCodec, @Nullable String waveformJson, Instant createdAt, @Nullable UUID replyToMessageId, @Nullable String roomInvitationJson, @Nullable String clientPayloadHash);

    @Query("""
        INSERT INTO room_invitation_schema.claims (recipient_id, room_id)
        VALUES (:recipientId, :roomId) ON CONFLICT DO NOTHING
        """)
    int claimRoomInvitation(UUID recipientId, UUID roomId);

    @Query("SELECT * FROM dm_schema.dm_messages WHERE sender_id = :senderId AND client_msg_id = :clientMsgId")
    Optional<DmMessageEntity> findBySenderAndClientMsgId(UUID senderId, UUID clientMsgId);

    @Query("""
        SELECT * FROM dm_schema.dm_messages
        WHERE conversation_id = :conversationId
          AND NOT (:userId = ANY(hidden_for_user_ids))
          AND (CAST(:cursorAt AS timestamptz) IS NULL OR (created_at, id) < (:cursorAt, :cursorId))
        ORDER BY created_at DESC, id DESC
        LIMIT :limitPlusOne
        """)
    List<DmMessageEntity> findMessagesSlice(UUID conversationId, UUID userId, @Nullable Instant cursorAt, @Nullable UUID cursorId, int limitPlusOne);

    @Query("""
        SELECT * FROM dm_schema.dm_messages
        WHERE conversation_id = :conversationId AND NOT (:userId = ANY(hidden_for_user_ids))
          AND (created_at, id) > (:cursorAt, :cursorId)
        ORDER BY created_at, id LIMIT :limitPlusOne
        """)
    List<DmMessageEntity> findNewerMessages(UUID conversationId, UUID userId, Instant cursorAt, UUID cursorId, int limitPlusOne);


    @Query("""
        SELECT * FROM dm_schema.dm_messages
        WHERE conversation_id = :conversationId AND id = :messageId
          AND deleted_at IS NULL AND NOT (:userId = ANY(hidden_for_user_ids))
        """)
    Optional<DmMessageEntity> findVisibleMessage(UUID conversationId, UUID userId, UUID messageId);

    @Query("""
        SELECT * FROM dm_schema.dm_messages
        WHERE conversation_id = :conversationId AND id = :messageId
          AND deleted_at IS NULL AND NOT (:userId = ANY(hidden_for_user_ids))
        FOR UPDATE
        """)
    Optional<DmMessageEntity> lockVisibleMessage(UUID conversationId, UUID userId, UUID messageId);

    @Query("""
        SELECT * FROM dm_schema.dm_messages
        WHERE conversation_id = :conversationId AND id = :messageId
          AND NOT (:userId = ANY(hidden_for_user_ids))
        FOR UPDATE
        """)
    Optional<DmMessageEntity> lockMessageForReaction(UUID conversationId, UUID userId, UUID messageId);


    @Query("""
        SELECT id, sender_id,
               CASE WHEN deleted_at IS NULL AND NOT (:viewer = ANY(hidden_for_user_ids)) THEN kind END AS kind,
               CASE WHEN deleted_at IS NULL AND NOT (:viewer = ANY(hidden_for_user_ids))
                      AND NOT (kind = 'CORRECTION' AND reply_to_message_id IS NOT NULL)
                 THEN body END AS body,
               CASE WHEN deleted_at IS NULL AND NOT (:viewer = ANY(hidden_for_user_ids))
                    THEN voice_duration_ms END AS voice_duration_ms
        FROM dm_schema.dm_messages WHERE conversation_id = :conversationId AND id IN (:messageIds)
        """)
    List<ReplyTargetRow> findReplyTargets(UUID conversationId, UUID viewer, List<UUID> messageIds);

    @Query("""
        WITH anchor AS (
            SELECT * FROM dm_schema.dm_messages
            WHERE conversation_id = :conversationId AND id = :anchorId
              AND NOT (:userId = ANY(hidden_for_user_ids))
        ), older AS (
            SELECT m.* FROM dm_schema.dm_messages m JOIN anchor a ON m.conversation_id = a.conversation_id
            WHERE NOT (:userId = ANY(m.hidden_for_user_ids)) AND (m.created_at, m.id) < (a.created_at, a.id)
            ORDER BY m.created_at DESC, m.id DESC LIMIT :limitPerSide
        ), newer AS (
            SELECT m.* FROM dm_schema.dm_messages m JOIN anchor a ON m.conversation_id = a.conversation_id
            WHERE NOT (:userId = ANY(m.hidden_for_user_ids)) AND (m.created_at, m.id) > (a.created_at, a.id)
            ORDER BY m.created_at, m.id LIMIT :limitPerSide
        )
        SELECT * FROM older UNION ALL SELECT * FROM anchor UNION ALL SELECT * FROM newer
        ORDER BY created_at, id
        """)
    List<DmMessageEntity> findMessageContext(UUID conversationId, UUID userId, UUID anchorId, int limitPerSide);

    @Query("""
        UPDATE dm_schema.dm_messages SET
            reaction_low = CASE WHEN :low THEN :emoji ELSE reaction_low END,
            reaction_high = CASE WHEN :low THEN reaction_high ELSE :emoji END
        WHERE id = :messageId AND deleted_at IS NULL
          AND (CASE WHEN :low THEN reaction_low ELSE reaction_high END) IS DISTINCT FROM :emoji
        """)
    int updateReaction(UUID messageId, boolean low, @Nullable String emoji);


    @Query("""
        UPDATE dm_schema.dm_messages
        SET body = :body, corrected_body = :correctedBody, edited_at = :now
        WHERE id = :messageId AND sender_id = :senderId AND deleted_at IS NULL
        """)
    int updateMessageBody(UUID messageId, UUID senderId, @Nullable String body, @Nullable String correctedBody, Instant now);

    @Query("""
        UPDATE dm_schema.dm_messages
        SET hidden_for_user_ids = array_append(hidden_for_user_ids, :userId)
        WHERE id = :messageId AND NOT (:userId = ANY(hidden_for_user_ids))
        """)
    int hideForUser(UUID messageId, UUID userId);

    @Query("""
        UPDATE dm_schema.dm_messages
        SET deleted_at = :now, body = NULL, corrected_body = NULL, media_url = NULL,
            reaction_low = NULL, reaction_high = NULL
        WHERE id = :messageId AND sender_id = :senderId AND deleted_at IS NULL
        """)
    int tombstoneMessage(UUID messageId, UUID senderId, Instant now);

    @Query("""
        UPDATE dm_schema.dm_conversations
        SET last_message_id = :messageId,
            last_message_kind = :kind,
            last_message_preview = :preview,
            last_message_at = :createdAt
        WHERE id = :conversationId
          AND (last_message_id IS NULL OR (last_message_at, last_message_id) < (:createdAt, :messageId))
        """)
    void updateConversationPreview(UUID conversationId, UUID messageId, String kind, String preview, Instant createdAt);

    @Query("""
        UPDATE dm_schema.dm_conversations
        SET last_message_preview = :preview
        WHERE id = :conversationId AND last_message_id = :messageId
        """)
    int updateLatestPreview(UUID conversationId, UUID messageId, String preview);

    @Query("SELECT EXISTS (SELECT 1 FROM dm_schema.dm_messages WHERE media_object_key = :mediaObjectKey)")
    boolean existsByMediaObjectKey(String mediaObjectKey);

    @Query("SELECT EXISTS (SELECT 1 FROM dm_schema.dm_message_reports WHERE message_id = :messageId)")
    boolean isMessageReported(UUID messageId);

    @Query("""
        INSERT INTO dm_schema.dm_message_reports (id, message_id, reporter_id, reason, snapshot_json)
        VALUES (:id, :messageId, :reporterId, :reason, :snapshotJson)
        ON CONFLICT DO NOTHING
        """)
    void insertReport(UUID id, UUID messageId, UUID reporterId, String reason, String snapshotJson);

    @Query("INSERT INTO dm_schema.dm_media_cleanup_queue (object_key, reason) VALUES (:objectKey, :reason) ON CONFLICT DO NOTHING")
    void enqueueMediaCleanup(String objectKey, String reason);

    @Query("""
        WITH next_change AS (
            UPDATE dm_schema.dm_conversations SET last_change_sequence = last_change_sequence + 1
            WHERE id = :conversationId RETURNING last_change_sequence
        ), recorded AS (
            INSERT INTO dm_schema.dm_thread_changes (conversation_id, sequence, kind, message_id, audience_user_id)
            SELECT :conversationId, last_change_sequence, :kind, :messageId, :audienceUserId FROM next_change
            RETURNING sequence
        )
        SELECT sequence FROM recorded
        """)
    long recordChange(UUID conversationId, String kind, @Nullable UUID messageId, @Nullable UUID audienceUserId);

    @Query("""
        SELECT * FROM dm_schema.dm_messages
        WHERE conversation_id = :conversationId AND id IN (:ids)
          AND NOT (:viewer = ANY(hidden_for_user_ids))
        ORDER BY created_at, id
        """)
    List<DmMessageEntity> findVisibleUpdates(UUID conversationId, UUID viewer, List<UUID> ids);

    @Query("SELECT COALESCE(MIN(sequence), 0) FROM dm_schema.dm_thread_changes WHERE conversation_id = :conversationId")
    long firstRetainedChange(UUID conversationId);

    @Query("""
        SELECT event.sequence, event.kind, event.message_id
        FROM dm_schema.dm_thread_changes event
        WHERE event.conversation_id = :conversationId AND event.sequence > :afterSequence
          AND event.sequence <= :watermark
          AND (event.audience_user_id IS NULL OR event.audience_user_id = :viewer)
          AND (event.message_id IS NULL OR event.audience_user_id = :viewer OR EXISTS (
              SELECT 1 FROM dm_schema.dm_messages m WHERE m.id = event.message_id
                AND m.conversation_id = event.conversation_id AND NOT (:viewer = ANY(m.hidden_for_user_ids))))
        ORDER BY event.sequence LIMIT :limit
        """)
    List<ThreadChange> listChanges(UUID conversationId, UUID viewer, long afterSequence, long watermark, int limit);

    @Query("""
        DELETE FROM dm_schema.dm_thread_changes old
        USING (SELECT conversation_id, sequence FROM dm_schema.dm_thread_changes
               WHERE created_at < :cutoff ORDER BY created_at, conversation_id, sequence LIMIT :limit) stale
        WHERE old.conversation_id = stale.conversation_id AND old.sequence = stale.sequence
        """)
    int pruneChanges(Instant cutoff, int limit);

    @Query("""
        SELECT q.object_key FROM dm_schema.dm_media_cleanup_queue q
        WHERE NOT EXISTS (
            SELECT 1 FROM dm_schema.dm_messages m
            JOIN dm_schema.dm_message_reports r ON r.message_id = m.id
            WHERE m.media_object_key = q.object_key
        )
        ORDER BY q.created_at ASC
        LIMIT :limit
        """)
    List<String> claimCleanupBatch(int limit);

    @Query("DELETE FROM dm_schema.dm_media_cleanup_queue WHERE object_key IN (:objectKeys)")
    int deleteCleanupEntries(List<String> objectKeys);

    @Query("""
        DELETE FROM dm_schema.dm_messages
        WHERE id IN (
            SELECT m.id FROM dm_schema.dm_messages m
            WHERE m.deleted_at IS NOT NULL
              AND m.deleted_at < :cutoff
              AND NOT EXISTS (SELECT 1 FROM dm_schema.dm_message_reports r WHERE r.message_id = m.id)
            ORDER BY m.deleted_at ASC
            LIMIT :limit
        )
        """)
    int purgeOldTombstones(Instant cutoff, int limit);

    @Query("""
        INSERT INTO dm_schema.dm_media_cleanup_queue (object_key, reason)
        SELECT DISTINCT m.media_object_key, 'ACCOUNT_DELETED'
        FROM dm_schema.dm_messages m
        WHERE m.sender_id = :userId
          AND m.media_object_key IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM dm_schema.dm_message_reports r WHERE r.message_id = m.id)
        ON CONFLICT DO NOTHING
        """)
    int enqueueVoiceNotesForDeletedUser(UUID userId);

    @Query("""
        UPDATE dm_schema.dm_messages
        SET deleted_at = :now, body = NULL, corrected_body = NULL, media_url = NULL,
            media_object_key = NULL, reaction_low = NULL, reaction_high = NULL
        WHERE sender_id = :userId AND deleted_at IS NULL
        """)
    int tombstoneMessagesByDeletedUser(UUID userId, Instant now);

    @Query("""
        UPDATE dm_schema.dm_conversation_members member
        SET unread_count = (
            SELECT COUNT(*)::integer FROM dm_schema.dm_messages msg
            WHERE msg.conversation_id = member.conversation_id
              AND msg.sender_id <> member.user_id
              AND msg.deleted_at IS NULL
              AND NOT (member.user_id = ANY(msg.hidden_for_user_ids))
              AND (member.last_read_at IS NULL OR (msg.created_at, msg.id) > (member.last_read_at, member.last_read_message_id))
        )
        WHERE member.conversation_id IN (
            SELECT conversation_id FROM dm_schema.dm_conversation_members WHERE user_id = :senderId
        ) AND member.user_id <> :senderId
        """)
    int recomputeUnreadForDeletedSender(UUID senderId);

    @Query("DELETE FROM dm_schema.dm_conversation_members WHERE user_id = :userId")
    int deleteMembershipsForDeletedUser(UUID userId);
}
