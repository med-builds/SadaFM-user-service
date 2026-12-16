package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.domain.ConversationMemberState;
import com.sadafm.userservice.messaging.dto.ConversationUnreadSummaryResponse;
import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import com.sadafm.userservice.messaging.domain.MessageQuoteRow;
import com.sadafm.userservice.messaging.domain.MessagePayload;
import com.sadafm.userservice.messaging.domain.VoiceMedia;
import com.sadafm.userservice.messaging.domain.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.domain.MessagingContactPolicy;
import com.sadafm.userservice.messaging.domain.ConversationInboxRow;
import com.sadafm.userservice.messaging.domain.ConversationRow;
import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.domain.MessageRequestRow;
import com.sadafm.userservice.messaging.domain.MessageRequestStatus;
import com.sadafm.userservice.messaging.domain.PendingMessageRequestRow;
import com.sadafm.userservice.messaging.domain.SendPreflight;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.messaging.domain.MessageMutationTarget;
import jakarta.inject.Singleton;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
public class ConversationStore {

    private final ConversationRepository conversations;
    private final MessageWriteRepository writes;
    private final MessageMutationRepository mutations;

    public Optional<MessageMutationTarget> findMutationTarget(UUID conversationId, UUID messageId, UUID viewerId) {
        return mutations.findTarget(conversationId, messageId, viewerId);
    }

    public boolean updateMessageText(UUID conversationId, UUID messageId, UUID actorId, String text, Instant editedAt) {
        return mutations.updateText(conversationId, messageId, actorId, text, editedAt) == 1;
    }

    public boolean hideMessage(UUID messageId, UUID actorId) {
        return mutations.hide(messageId, actorId) == 1;
    }

    public boolean tombstoneMessage(UUID conversationId, UUID messageId, UUID actorId, Instant deletedAt) {
        return mutations.tombstone(conversationId, messageId, actorId, deletedAt) == 1;
    }

    public void removePrivateVoice(UUID messageId) {
        mutations.removeVoice(messageId);
    }

    public boolean matchesOriginalText(UUID messageId, String originalText) {
        return mutations.matchesOriginalText(messageId, originalText);
    }

    public Optional<MessagingAccountPolicy> findPolicy(UUID userId) {
        return conversations.findPolicy(userId);
    }

    public Optional<MessagingAccountPolicy> lockRecipientPolicy(UUID recipientId) {
        return conversations.lockRecipientPolicy(recipientId);
    }

    public int updatePolicy(UUID userId, MessagingContactPolicy policy) {
        return conversations.updatePolicy(userId, policy);
    }

    public Optional<ConversationRow> findByPair(UUID userLow, UUID userHigh) {
        return conversations.findByPair(userLow, userHigh);
    }

    public Optional<ConversationRow> findForMember(UUID conversationId, UUID userId) {
        return conversations.findForMember(conversationId, userId);
    }

    public Optional<UUID> findActivePeer(UUID conversationId, UUID userId) {
        return conversations.findActivePeer(conversationId, userId);
    }

    public Optional<SendPreflight> findSendPreflight(UUID conversationId, UUID senderId, UUID clientMessageId) {
        return conversations.findSendPreflight(conversationId, senderId, clientMessageId);
    }

    public int createConversation(UUID id, UUID userLow, UUID userHigh, ConversationStatus status, Instant createdAt) {
        return conversations.insertConversation(id, userLow, userHigh, status, createdAt);
    }

    public void addMembers(UUID conversationId, UUID userLow, UUID userHigh, Instant createdAt) {
        if (conversations.insertMembers(conversationId, userLow, userHigh, createdAt) != 2) {
            throw new IllegalStateException("Expected exactly two new conversation members");
        }
    }

    public int createRequest(UUID conversationId, UUID requesterId, UUID recipientId, Instant expiresAt) {
        return conversations.insertRequest(conversationId, requesterId, recipientId, expiresAt);
    }

    public Optional<MessageRequestRow> findRequest(UUID conversationId, UUID recipientId) {
        return conversations.findRequestForRecipient(conversationId, recipientId);
    }

    public Optional<PendingMessageRequestRow> findVisiblePendingRequest(UUID recipientId, UUID conversationId,
                                                                       Instant now) {
        return conversations.findVisiblePendingRequest(recipientId, conversationId, now);
    }

    public boolean markRequestSeen(UUID recipientId, UUID conversationId, Instant now) {
        return conversations.markRequestSeen(recipientId, conversationId, now) == 1;
    }

    public List<PendingMessageRequestRow> pendingRequests(UUID recipientId, Instant now, int limit) {
        return conversations.findPendingRequests(recipientId, now, limit);
    }

    public List<PendingMessageRequestRow> pendingRequestsAfter(UUID recipientId, Instant now,
                                                                Instant afterExpiresAt, UUID afterConversationId, int limit) {
        return conversations.findPendingRequestsAfter(recipientId, now, afterExpiresAt, afterConversationId, limit);
    }

    public int updateRequest(UUID conversationId, UUID recipientId, MessageRequestStatus status, Instant respondedAt) {
        return conversations.updateRequestStatus(conversationId, recipientId, status, respondedAt);
    }

    public int updateStatus(UUID conversationId, ConversationStatus status, Instant updatedAt) {
        return conversations.updateConversationStatus(conversationId, status, updatedAt);
    }

    public void saveVoice(UUID messageId, byte[] bytes, String mediaType) {
        writes.saveVoice(messageId, bytes, mediaType);
    }

    public Optional<VoiceMedia> readVoice(UUID messageId) {
        return writes.readVoice(messageId);
    }

    /**
     * Locks the conversation counter and advances it only when this message is actually inserted.
     * Joins the enclosing send transaction, which also writes member state and durable sync.
     */
    public Optional<ChatMessageRow> appendMessageReturning(UUID id, UUID conversationId, UUID senderId,
                                                            UUID clientMessageId, MessagePayload body, Instant createdAt) {
        return writes.appendMessage(id, conversationId, senderId, clientMessageId, body, createdAt);
    }

    public Optional<ChatMessageRow> findMessage(UUID senderId, UUID clientMessageId) {
        return conversations.findBySenderAndClientMessageId(senderId, clientMessageId);
    }

    public long updateMemberActivity(UUID conversationId, UUID senderId, UUID recipientId, Instant createdAt,
                                     boolean incrementUnread) {
        return writes.updateMemberActivity(conversationId, senderId, recipientId, createdAt, incrementUnread);
    }

    public int refreshUnreadCount(UUID conversationId, UUID recipientId) {
        return conversations.refreshUnreadCount(conversationId, recipientId);
    }

    public List<ConversationInboxRow> inbox(UUID userId, @Nullable Instant beforeActivityAt,
                                             @Nullable UUID beforeConversationId, int limit) {
        return inbox(userId, beforeActivityAt, beforeConversationId, limit, false, "");
    }

    public List<ConversationInboxRow> inbox(UUID userId, @Nullable Instant beforeActivityAt,
                                            @Nullable UUID beforeConversationId, int limit,
                                             boolean unreadOnly, String query) {
        return beforeActivityAt == null
                ? conversations.findInbox(userId, limit, unreadOnly, query)
                : conversations.findInboxBefore(userId, beforeActivityAt, beforeConversationId, limit, unreadOnly, query);
    }

    public List<ChatMessageRow> history(UUID conversationId, UUID userId, long beforeSequence, int limit) {
        return conversations.findHistory(conversationId, userId, beforeSequence, limit);
    }

    public List<ChatMessageRow> newerMessages(UUID conversationId, UUID userId, long afterSequence, int limit) {
        return conversations.findNewerMessages(conversationId, userId, afterSequence, limit);
    }

    public List<ChatMessageRow> context(UUID conversationId, UUID userId, UUID messageId, int sideLimit) {
        return conversations.findContext(conversationId, userId, messageId, sideLimit);
    }

    public List<MessageQuoteRow> quotes(UUID conversationId, UUID userId, List<UUID> ids) {
        return ids.isEmpty() ? List.of() : conversations.findQuotes(conversationId, userId, ids);
    }

    public boolean isMessageVisible(UUID conversationId, UUID userId, UUID messageId) {
        return conversations.isMessageVisible(conversationId, userId, messageId);
    }

    public boolean report(UUID reporterId, UUID conversationId, UUID messageId, String reason, Instant createdAt) {
        return writes.report(reporterId, conversationId, messageId, reason, createdAt);
    }

    public ConversationUnreadSummaryResponse unreadSummary(UUID userId, Instant now) {
        return conversations.unreadSummary(userId, now);
    }

    public Optional<ConversationMemberState> findMemberState(UUID conversationId, UUID userId) {
        return conversations.findMemberState(conversationId, userId);
    }

    public boolean updateMute(UUID conversationId, UUID userId, @Nullable Instant until, boolean indefinitely) {
        return conversations.updateMute(conversationId, userId, until, indefinitely) == 1;
    }

    public record ReadAdvance(long sequence, long unreadCount, boolean moved) {}

    public Optional<ReadAdvance> advanceRead(UUID conversationId, UUID userId, long throughSequence) {
        return writes.advanceRead(conversationId, userId, throughSequence);
    }
}

