package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import com.sadafm.userservice.messaging.domain.ConversationInboxRow;
import com.sadafm.userservice.messaging.domain.ConversationRow;
import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.domain.MessageRequestRow;
import com.sadafm.userservice.messaging.domain.MessageRequestStatus;
import com.sadafm.userservice.messaging.domain.PendingMessageRequestRow;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxItem;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.dto.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.social.service.SocialPairGuard;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
class ConversationServiceImpl implements ConversationService {

    private static final Pattern LINK = Pattern.compile("(?i)\\b(?:https?://|www\\.|(?:[a-z0-9-]+\\.)+[a-z]{2,}\\b)\\S*");

    private final ConversationStore store;
    private final ProfileDirectory profiles;
    private final SocialRelationships relationships;
    private final SocialPairGuard pairGuard;

    @Override
    @Transactional
    public ConversationMessageResponse start(UUID senderId, StartConversationRequest request) {
        requireActiveUsers(senderId);
        UUID recipientId = request.recipientId();
        requireDifferentParticipants(senderId, recipientId);
        pairGuard.lockWithinTransaction(senderId, recipientId);
        return findRetriedStart(senderId, recipientId, request.clientMessageId())
                .orElseGet(() -> startOrCreateConversation(senderId, recipientId, request));
    }

    @Override
    @Transactional
    public ConversationMessageResponse send(UUID senderId, UUID conversationId, SendMessageRequest request) {
        requireActiveUsers(senderId);
        ConversationRow conversation = store.findForMember(conversationId, senderId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        UUID recipientId = conversation.otherParticipant(senderId);
        pairGuard.lockWithinTransaction(senderId, recipientId);
        conversation = store.findForMember(conversationId, senderId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));

        Optional<ChatMessageRow> retried = store.findMessage(senderId, request.clientMessageId());
        if (retried.isPresent()) {
            if (!retried.get().conversationId().equals(conversationId)) {
                throw ProblemType.MESSAGE_NOT_ALLOWED.because("Client message ID was already used");
            }
            return response(conversation.status(), retried.get());
        }

        requireActiveUsers(senderId, recipientId);
        requireNotBlocked(senderId, recipientId);
        ConversationStatus status = conversation.status();
        if (status == ConversationStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_PENDING.because("Accept the message request before sending more messages");
        }
        if (status != ConversationStatus.ACTIVE) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This conversation is closed");
        }
        return sendNewMessage(senderId, conversation, request.clientMessageId(), request.text());
    }

    @Override
    public ConversationInboxResponse inbox(UUID userId, int size,
                                           @Nullable Instant beforeActivityAt,
                                           @Nullable UUID beforeConversationId) {
        requireActiveUsers(userId);
        if ((beforeActivityAt == null) != (beforeConversationId == null)) {
            throw ProblemType.INVALID_INPUT.because("beforeActivityAt and beforeConversationId must be supplied together");
        }
        List<ConversationInboxRow> rows = store.inbox(userId, beforeActivityAt, beforeConversationId, size + 1);
        boolean hasNext = rows.size() > size;
        List<ConversationInboxRow> page = hasNext ? rows.subList(0, size) : rows;
        Map<UUID, UserSummaryResponse> participants = new HashMap<>();
        if (!page.isEmpty()) {
            profiles.getSummaries(page.stream().map(ConversationInboxRow::participantId).toList())
                    .forEach(summary -> participants.put(summary.id(), summary));
        }
        List<ConversationInboxItem> items = page.stream()
                .map(row -> new ConversationInboxItem(row.conversationId(), row.status(),
                        participants.get(row.participantId()), row.lastMessagePreview(), row.lastActivityAt(), row.unreadCount()))
                .toList();
        ConversationInboxRow last = hasNext ? page.getLast() : null;
        return new ConversationInboxResponse(items,
                last == null ? null : last.lastActivityAt(),
                last == null ? null : last.conversationId());
    }

    @Override
    public ChatMessageHistoryResponse history(UUID userId, UUID conversationId, int size, @Nullable Long beforeSequence) {
        requireActiveUsers(userId);
        store.findForMember(conversationId, userId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        long cursor = beforeSequence == null ? Long.MAX_VALUE : beforeSequence;
        List<ChatMessageRow> rows = store.history(conversationId, userId, cursor, size + 1);
        boolean hasNext = rows.size() > size;
        List<ChatMessageRow> page = rows.subList(0, Math.min(size, rows.size()));
        Long nextBeforeSequence = hasNext ? page.getLast().sequence() : null;
        return new ChatMessageHistoryResponse(page.reversed().stream()
                .map(ConversationServiceImpl::messageResponse)
                .toList(), nextBeforeSequence);
    }

    @Override
    public List<PendingMessageRequestResponse> pendingRequests(UUID recipientId) {
        requireActiveUsers(recipientId);
        return store.pendingRequests(recipientId, Instant.now(), MessagingConstants.MAX_PENDING_REQUESTS).stream()
                .map(ConversationServiceImpl::pendingRequestResponse)
                .toList();
    }

    @Override
    @Transactional
    public boolean acceptRequest(UUID recipientId, UUID conversationId) {
        requireActiveUsers(recipientId);
        MessageRequestRow request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        pairGuard.lockWithinTransaction(recipientId, request.requesterId());
        request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));

        if (request.status() == MessageRequestStatus.ACCEPTED) {
            return true;
        }
        if (request.status() != MessageRequestStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This message request is closed");
        }
        Instant now = Instant.now();
        if (!request.expiresAt().isAfter(now)) {
            requireOneRow(store.updateRequest(conversationId, recipientId, MessageRequestStatus.EXPIRED, now));
            requireOneRow(store.updateStatus(conversationId, ConversationStatus.CLOSED, now));
            return false;
        }
        requireActiveUsers(recipientId, request.requesterId());
        requireNotBlocked(recipientId, request.requesterId());
        requireOneRow(store.updateRequest(conversationId, recipientId, MessageRequestStatus.ACCEPTED, now));
        requireOneRow(store.updateStatus(conversationId, ConversationStatus.ACTIVE, now));
        requireOneRow(store.refreshUnreadCount(conversationId, recipientId));
        return true;
    }

    @Override
    @Transactional
    public void declineRequest(UUID recipientId, UUID conversationId) {
        requireActiveUsers(recipientId);
        MessageRequestRow request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        pairGuard.lockWithinTransaction(recipientId, request.requesterId());
        request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        if (request.status() == MessageRequestStatus.DECLINED) {
            return;
        }
        if (request.status() != MessageRequestStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This message request is closed");
        }
        Instant now = Instant.now();
        MessageRequestStatus status = request.expiresAt().isAfter(now)
                ? MessageRequestStatus.DECLINED
                : MessageRequestStatus.EXPIRED;
        requireOneRow(store.updateRequest(conversationId, recipientId, status, now));
        requireOneRow(store.updateStatus(conversationId, ConversationStatus.CLOSED, now));
    }

    @Override
    @Transactional
    public long advanceRead(UUID userId, UUID conversationId, AdvanceConversationReadRequest request) {
        requireActiveUsers(userId);
        return store.advanceRead(conversationId, userId, request.throughSequence())
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
    }

    private ConversationMessageResponse sendNewMessage(UUID senderId, ConversationRow conversation,
                                                       UUID clientMessageId, String text) {
        ConversationStatus status = conversation.status();
        if (status == ConversationStatus.PENDING && LINK.matcher(text).find()) {
            throw ProblemType.INVALID_INPUT.because("Message requests cannot contain links");
        }
        if (status != ConversationStatus.ACTIVE && status != ConversationStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This conversation is closed");
        }

        Instant createdAt = Instant.now();
        long sequence = store.allocateSequence(conversation.id(), createdAt)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        int inserted = store.insertMessage(UUID.randomUUID(), conversation.id(), sequence,
                senderId, clientMessageId, text, createdAt);
        ChatMessageRow message = store.findMessage(senderId, clientMessageId)
                .filter(existing -> existing.conversationId().equals(conversation.id()))
                .orElseThrow(() -> ProblemType.MESSAGE_NOT_ALLOWED.because("Client message ID was already used"));

        if (inserted == 1) {
            UUID recipientId = conversation.otherParticipant(senderId);
            requireOneRow(store.updateSenderActivity(conversation.id(), senderId, createdAt));
            if (status == ConversationStatus.PENDING) {
                requireOneRow(store.updateRecipientRequestActivity(conversation.id(), recipientId, createdAt));
            } else {
                requireOneRow(store.updateRecipientActivity(conversation.id(), recipientId, createdAt));
            }
        }
        return response(status, message);
    }

    private Optional<ConversationMessageResponse> findRetriedStart(UUID senderId, UUID recipientId,
                                                                     UUID clientMessageId) {
        return store.findMessage(senderId, clientMessageId).map(message -> {
            ConversationRow conversation = store.findForMember(message.conversationId(), senderId)
                    .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
            if (!conversation.otherParticipant(senderId).equals(recipientId)) {
                throw ProblemType.MESSAGE_NOT_ALLOWED.because("Client message ID was already used");
            }
            return response(conversation.status(), message);
        });
    }

    private ConversationMessageResponse startOrCreateConversation(UUID senderId, UUID recipientId,
                                                                    StartConversationRequest request) {
        requireActiveUsers(senderId, recipientId);
        requireNotBlocked(senderId, recipientId);

        ParticipantPair participants = ParticipantPair.of(senderId, recipientId);
        return store.findByPair(participants.low(), participants.high())
                .map(conversation -> continueExistingConversation(senderId, conversation, request))
                .orElseGet(() -> createConversation(senderId, recipientId, participants, request));
    }

    private ConversationMessageResponse continueExistingConversation(UUID senderId, ConversationRow conversation,
                                                                      StartConversationRequest request) {
        return switch (conversation.status()) {
            case ACTIVE -> sendNewMessage(senderId, conversation, request.clientMessageId(), request.text());
            case PENDING -> throw ProblemType.MESSAGE_REQUEST_PENDING
                    .because("Accept or decline the pending message request first");
            case CLOSED, RESTRICTED -> throw ProblemType.MESSAGE_REQUEST_CLOSED
                    .because("This conversation is closed");
        };
    }

    private ConversationMessageResponse createConversation(UUID senderId, UUID recipientId,
                                                           ParticipantPair participants,
                                                           StartConversationRequest request) {
        boolean direct = relationships.followsBoth(senderId, recipientId);
        if (!direct && LINK.matcher(request.text()).find()) {
            throw ProblemType.INVALID_INPUT.because("Message requests cannot contain links");
        }

        Instant now = Instant.now();
        ConversationStatus status = direct ? ConversationStatus.ACTIVE : ConversationStatus.PENDING;
        UUID conversationId = UUID.randomUUID();
        int created = store.createConversation(conversationId, participants.low(), participants.high(), status, now);
        if (created == 0) {
            return continueAfterConcurrentCreation(senderId, participants, request);
        }
        requireOneRow(created);

        addConversationMembers(conversationId, participants, now);
        if (!direct) {
            requireOneRow(store.createRequest(conversationId, senderId, recipientId,
                    now.plus(MessagingConstants.REQUEST_LIFETIME)));
        }

        ConversationRow conversation = store.findForMember(conversationId, senderId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        return sendNewMessage(senderId, conversation, request.clientMessageId(), request.text());
    }

    private void addConversationMembers(UUID conversationId, ParticipantPair participants, Instant createdAt) {
        requireOneRow(store.addMember(conversationId, participants.low(), createdAt));
        requireOneRow(store.addMember(conversationId, participants.high(), createdAt));
    }

    private ConversationMessageResponse continueAfterConcurrentCreation(UUID senderId, ParticipantPair participants,
                                                                          StartConversationRequest request) {
        ConversationRow conversation = store.findByPair(participants.low(), participants.high())
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        if (conversation.status() != ConversationStatus.ACTIVE) {
            throw ProblemType.MESSAGE_REQUEST_PENDING.because("A message request already exists");
        }
        return sendNewMessage(senderId, conversation, request.clientMessageId(), request.text());
    }

    private static void requireDifferentParticipants(UUID senderId, UUID recipientId) {
        if (senderId.equals(recipientId)) {
            throw ProblemType.INVALID_INPUT.because("You cannot start a conversation with yourself");
        }
    }

    private void requireActiveUsers(UUID... userIds) {
        Map<UUID, Boolean> statuses = profiles.activeStatusesFromDatabase(List.of(userIds));
        for (UUID userId : userIds) {
            Boolean active = statuses.get(userId);
            if (active == null) {
                throw ProblemType.USER_NOT_FOUND.because("Profile not found");
            }
            if (!active) {
                throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this account");
            }
        }
    }

    private void requireNotBlocked(UUID firstUserId, UUID secondUserId) {
        if (relationships.blockedBetween(firstUserId, secondUserId)) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this relationship");
        }
    }

    private static void requireOneRow(int affectedRows) {
        if (affectedRows != 1) {
            throw new IllegalStateException("Expected exactly one affected row");
        }
    }

    private static ConversationMessageResponse response(ConversationStatus status, ChatMessageRow message) {
        return new ConversationMessageResponse(message.conversationId(), status, messageResponse(message));
    }

    private static ChatMessageResponse messageResponse(ChatMessageRow message) {
        return new ChatMessageResponse(message.id(), message.conversationId(), message.sequence(), message.senderId(),
                message.clientMessageId(), message.text(), message.createdAt(), message.editedAt(), message.deletedAt());
    }

    private static PendingMessageRequestResponse pendingRequestResponse(PendingMessageRequestRow request) {
        ChatMessageResponse message = new ChatMessageResponse(request.messageId(), request.conversationId(), request.sequence(),
                request.requesterId(), request.clientMessageId(), request.text(), request.createdAt(), null, null);
        return new PendingMessageRequestResponse(request.conversationId(), request.requesterId(), request.expiresAt(), message);
    }

    private record ParticipantPair(UUID low, UUID high) {

        private static ParticipantPair of(UUID first, UUID second) {
            return first.compareTo(second) < 0
                    ? new ParticipantPair(first, second)
                    : new ParticipantPair(second, first);
        }
    }
}
