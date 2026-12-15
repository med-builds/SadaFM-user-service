package com.sadafm.userservice.messaging.repository;

import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import com.sadafm.userservice.messaging.domain.ConversationInboxRow;
import com.sadafm.userservice.messaging.domain.ConversationRow;
import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.domain.MessageRequestRow;
import com.sadafm.userservice.messaging.domain.MessageRequestStatus;
import com.sadafm.userservice.messaging.domain.PendingMessageRequestRow;
import io.micronaut.core.annotation.Nullable;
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

    public Optional<ConversationRow> findByPair(UUID userLow, UUID userHigh) {
        return conversations.findByPair(userLow, userHigh);
    }

    public Optional<ConversationRow> findForMember(UUID conversationId, UUID userId) {
        return conversations.findForMember(conversationId, userId);
    }

    public int createConversation(UUID id, UUID userLow, UUID userHigh, ConversationStatus status, Instant createdAt) {
        return conversations.insertConversation(id, userLow, userHigh, status, createdAt);
    }

    public int addMember(UUID conversationId, UUID userId, Instant createdAt) {
        return conversations.insertMember(conversationId, userId, createdAt);
    }

    public int createRequest(UUID conversationId, UUID requesterId, UUID recipientId, Instant expiresAt) {
        return conversations.insertRequest(conversationId, requesterId, recipientId, expiresAt);
    }

    public Optional<MessageRequestRow> findRequest(UUID conversationId, UUID recipientId) {
        return conversations.findRequestForRecipient(conversationId, recipientId);
    }

    public List<PendingMessageRequestRow> pendingRequests(UUID recipientId, Instant now, int limit) {
        return conversations.findPendingRequests(recipientId, now, limit);
    }

    public int updateRequest(UUID conversationId, UUID recipientId, MessageRequestStatus status, Instant respondedAt) {
        return conversations.updateRequestStatus(conversationId, recipientId, status, respondedAt);
    }

    public int updateStatus(UUID conversationId, ConversationStatus status, Instant updatedAt) {
        return conversations.updateConversationStatus(conversationId, status, updatedAt);
    }

    public Optional<Long> allocateSequence(UUID conversationId, Instant createdAt) {
        return conversations.allocateSequence(conversationId, createdAt) == 1
                ? conversations.findAllocatedSequence(conversationId)
                : Optional.empty();
    }

    public int insertMessage(UUID id, UUID conversationId, long sequence, UUID senderId,
                             UUID clientMessageId, String text, Instant createdAt) {
        return conversations.insertMessage(id, conversationId, sequence, senderId, clientMessageId, text, createdAt);
    }

    public Optional<ChatMessageRow> findMessage(UUID senderId, UUID clientMessageId) {
        return conversations.findBySenderAndClientMessageId(senderId, clientMessageId);
    }

    public int updateSenderActivity(UUID conversationId, UUID senderId, Instant createdAt) {
        return conversations.updateSenderActivity(conversationId, senderId, createdAt);
    }

    public int updateRecipientActivity(UUID conversationId, UUID recipientId, Instant createdAt) {
        return conversations.updateRecipientActivity(conversationId, recipientId, createdAt);
    }

    public int updateRecipientRequestActivity(UUID conversationId, UUID recipientId, Instant createdAt) {
        return conversations.updateRecipientRequestActivity(conversationId, recipientId, createdAt);
    }

    public int refreshUnreadCount(UUID conversationId, UUID recipientId) {
        return conversations.refreshUnreadCount(conversationId, recipientId);
    }

    public List<ConversationInboxRow> inbox(UUID userId, @Nullable Instant beforeActivityAt,
                                            @Nullable UUID beforeConversationId, int limit) {
        return beforeActivityAt == null
                ? conversations.findInbox(userId, limit)
                : conversations.findInboxBefore(userId, beforeActivityAt, beforeConversationId, limit);
    }

    public List<ChatMessageRow> history(UUID conversationId, UUID userId, long beforeSequence, int limit) {
        return conversations.findHistory(conversationId, userId, beforeSequence, limit);
    }

    public Optional<Long> advanceRead(UUID conversationId, UUID userId, long throughSequence) {
        return conversations.advanceReadCursor(conversationId, userId, throughSequence) == 1
                ? conversations.findLastReadSequence(conversationId, userId)
                : Optional.empty();
    }
}
