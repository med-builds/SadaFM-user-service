package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxItem;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.dto.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import com.sadafm.userservice.messaging.domain.ConversationInboxRow;
import com.sadafm.userservice.messaging.domain.ConversationRow;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.domain.MessageRequestRow;
import com.sadafm.userservice.messaging.domain.PendingMessageRequestRow;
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

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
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

    private static final int MAX_MESSAGE_PAGE_SIZE = 50;
    private static final int INBOX_PAGE_SIZE = 30;
    private static final int MAX_INBOX_PAGE_SIZE = 50;
    private static final int MAX_TEXT_CODE_POINTS = 4000;
    private static final Duration REQUEST_LIFETIME = Duration.ofDays(7);
    private static final Pattern LINK = Pattern.compile("(?i)\\b(?:https?://|www\\.|(?:[a-z0-9-]+\\.)+[a-z]{2,}\\b)\\S*");

    private final ConversationStore store;
    private final ProfileDirectory profiles;
    private final SocialRelationships relationships;
    private final SocialPairGuard pairGuard;

    @Override
    @Transactional
    public ConversationMessageResponse start(UUID senderId, StartConversationRequest request) {
        requireActiveUser(senderId);
        requireTextLength(request.text());
        if (senderId.equals(request.recipientId())) {
            throw ProblemType.INVALID_INPUT.because("You cannot start a conversation with yourself");
        }

        pairGuard.lockWithinTransaction(senderId, request.recipientId());
        Optional<ConversationRow> existingForPair = store.findByPair(
                lower(senderId, request.recipientId()), higher(senderId, request.recipientId()));
        Optional<ChatMessageRow> retried = store.findMessage(senderId, request.clientMessageId());
        if (retried.isPresent()) {
            ConversationRow originalConversation = store.findForMember(retried.get().conversationId(), senderId)
                    .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
            UUID originalRecipient = otherParticipant(originalConversation, senderId);
            if (!originalRecipient.equals(request.recipientId())) {
                throw ProblemType.MESSAGE_NOT_ALLOWED.because("Client message ID was already used");
            }
            return response(originalConversation.status(), retried.get());
        }

        requireActiveUsers(senderId, request.recipientId());
        requireNotBlocked(senderId, request.recipientId());

        if (existingForPair.isPresent()) {
            ConversationRow conversation = existingForPair.get();
            ConversationStatus status = status(conversation.status());
            if (status == ConversationStatus.PENDING) {
                throw ProblemType.MESSAGE_REQUEST_PENDING.because("Accept or decline the pending message request first");
            }
            if (status != ConversationStatus.ACTIVE) {
                throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This conversation is closed");
            }
            return sendNewMessage(senderId, request.recipientId(), conversation, request.clientMessageId(), request.text());
        }

        Instant now = Instant.now();
        boolean direct = relationships.followsBoth(senderId, request.recipientId());
        ConversationStatus initialStatus = direct ? ConversationStatus.ACTIVE : ConversationStatus.PENDING;
        if (!direct && LINK.matcher(request.text()).find()) {
            throw ProblemType.INVALID_INPUT.because("Message requests cannot contain links");
        }

        UUID userLow = lower(senderId, request.recipientId());
        UUID userHigh = higher(senderId, request.recipientId());
        UUID conversationId = UUID.randomUUID();
        if (store.createConversation(conversationId, userLow, userHigh, initialStatus.name(), now) == 0) {
            ConversationRow createdByConcurrentRequest = store.findByPair(userLow, userHigh)
                    .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
            if (status(createdByConcurrentRequest.status()) != ConversationStatus.ACTIVE) {
                throw ProblemType.MESSAGE_REQUEST_PENDING.because("A message request already exists");
            }
            return sendNewMessage(senderId, request.recipientId(), createdByConcurrentRequest,
                    request.clientMessageId(), request.text());
        }

        requireInsert(store.addMember(conversationId, userLow, now));
        requireInsert(store.addMember(conversationId, userHigh, now));
        if (!direct) {
            requireInsert(store.createRequest(conversationId, senderId, request.recipientId(), now.plus(REQUEST_LIFETIME)));
        }

        ConversationRow conversation = store.findForMember(conversationId, senderId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        return sendNewMessage(senderId, request.recipientId(), conversation, request.clientMessageId(), request.text());
    }

    @Override
    @Transactional
    public ConversationMessageResponse send(UUID senderId, UUID conversationId, SendMessageRequest request) {
        requireActiveUser(senderId);
        requireTextLength(request.text());
        ConversationRow conversation = store.findForMember(conversationId, senderId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        UUID recipientId = otherParticipant(conversation, senderId);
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
        ConversationStatus status = status(conversation.status());
        if (status == ConversationStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_PENDING.because("Accept the message request before sending more messages");
        }
        if (status != ConversationStatus.ACTIVE) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This conversation is closed");
        }
        return sendNewMessage(senderId, recipientId, conversation, request.clientMessageId(), request.text());
    }

    @Override
    public ConversationInboxResponse inbox(UUID userId, int size,
                                           @Nullable Instant beforeActivityAt,
                                           @Nullable UUID beforeConversationId) {
        requireActiveUser(userId);
        requirePageSize(size, MAX_INBOX_PAGE_SIZE);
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
                .map(row -> new ConversationInboxItem(row.conversationId(), status(row.status()),
                        participants.get(row.participantId()), row.lastMessagePreview(), row.lastActivityAt(), row.unreadCount()))
                .toList();
        ConversationInboxRow last = hasNext ? page.getLast() : null;
        return new ConversationInboxResponse(items,
                last == null ? null : last.lastActivityAt(),
                last == null ? null : last.conversationId());
    }

    @Override
    public ChatMessageHistoryResponse history(UUID userId, UUID conversationId, int size, @Nullable Long beforeSequence) {
        requireActiveUser(userId);
        requirePageSize(size, MAX_MESSAGE_PAGE_SIZE);
        if (beforeSequence != null && beforeSequence < 1) {
            throw ProblemType.INVALID_INPUT.because("beforeSequence must be positive");
        }
        store.findForMember(conversationId, userId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        long cursor = beforeSequence == null ? Long.MAX_VALUE : beforeSequence;
        List<ChatMessageRow> rows = store.history(conversationId, userId, cursor, size + 1);
        boolean hasNext = rows.size() > size;
        List<ChatMessageRow> page = new ArrayList<>(hasNext ? rows.subList(0, size) : rows);
        Long nextBeforeSequence = hasNext ? page.getLast().sequence() : null;
        page = page.reversed();
        return new ChatMessageHistoryResponse(page.stream().map(ConversationServiceImpl::messageResponse).toList(), nextBeforeSequence);
    }

    @Override
    public List<PendingMessageRequestResponse> pendingRequests(UUID recipientId) {
        requireActiveUser(recipientId);
        return store.pendingRequests(recipientId, Instant.now(), INBOX_PAGE_SIZE).stream()
                .map(ConversationServiceImpl::pendingRequestResponse)
                .toList();
    }

    @Override
    @Transactional
    public boolean acceptRequest(UUID recipientId, UUID conversationId) {
        requireActiveUser(recipientId);
        MessageRequestRow request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        store.findForMember(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        pairGuard.lockWithinTransaction(recipientId, request.requesterId());
        request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));

        if ("ACCEPTED".equals(request.status())) {
            return true;
        }
        if (!"PENDING".equals(request.status())) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This message request is closed");
        }
        Instant now = Instant.now();
        if (!request.expiresAt().isAfter(now)) {
            store.updateRequest(conversationId, recipientId, "EXPIRED", now);
            store.updateStatus(conversationId, ConversationStatus.CLOSED.name(), now);
            return false;
        }
        requireActiveUsers(recipientId, request.requesterId());
        requireNotBlocked(recipientId, request.requesterId());
        requireInsert(store.updateRequest(conversationId, recipientId, "ACCEPTED", now));
        requireInsert(store.updateStatus(conversationId, ConversationStatus.ACTIVE.name(), now));
        requireInsert(store.refreshUnreadCount(conversationId, recipientId));
        return true;
    }

    @Override
    @Transactional
    public void declineRequest(UUID recipientId, UUID conversationId) {
        requireActiveUser(recipientId);
        MessageRequestRow request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        store.findForMember(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        pairGuard.lockWithinTransaction(recipientId, request.requesterId());
        request = store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        if ("DECLINED".equals(request.status())) {
            return;
        }
        if (!"PENDING".equals(request.status())) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This message request is closed");
        }
        Instant now = Instant.now();
        String status = request.expiresAt().isAfter(now) ? "DECLINED" : "EXPIRED";
        requireInsert(store.updateRequest(conversationId, recipientId, status, now));
        requireInsert(store.updateStatus(conversationId, ConversationStatus.CLOSED.name(), now));
    }

    @Override
    @Transactional
    public long advanceRead(UUID userId, UUID conversationId, AdvanceConversationReadRequest request) {
        requireActiveUser(userId);
        return store.advanceRead(conversationId, userId, request.throughSequence())
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
    }

    private ConversationMessageResponse sendNewMessage(UUID senderId, UUID recipientId, ConversationRow conversation,
                                                       UUID clientMessageId, String text) {
        ConversationStatus status = status(conversation.status());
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
            requireInsert(store.updateSenderActivity(conversation.id(), senderId, createdAt));
            if (status == ConversationStatus.PENDING) {
                requireInsert(store.updateRecipientRequestActivity(conversation.id(), recipientId, createdAt));
            } else {
                requireInsert(store.updateRecipientActivity(conversation.id(), recipientId, createdAt));
            }
        }
        return response(status.name(), message);
    }

    private void requireActiveUsers(UUID firstUserId, UUID secondUserId) {
        Map<UUID, Boolean> statuses = profiles.activeStatuses(List.of(firstUserId, secondUserId));
        if (!statuses.containsKey(firstUserId) || !statuses.containsKey(secondUserId)) {
            throw ProblemType.USER_NOT_FOUND.because("Profile not found");
        }
        if (!statuses.get(firstUserId) || !statuses.get(secondUserId)) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this account");
        }
    }

    private void requireActiveUser(UUID userId) {
        Map<UUID, Boolean> statuses = profiles.activeStatuses(List.of(userId));
        if (!statuses.containsKey(userId)) {
            throw ProblemType.USER_NOT_FOUND.because("Profile not found");
        }
        if (!statuses.get(userId)) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this account");
        }
    }

    private void requireNotBlocked(UUID firstUserId, UUID secondUserId) {
        if (relationships.blockedBetween(firstUserId, secondUserId)) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this relationship");
        }
    }

    private static void requireTextLength(String text) {
        if (text.codePointCount(0, text.length()) > MAX_TEXT_CODE_POINTS) {
            throw ProblemType.INVALID_INPUT.because("Message text exceeds 4000 Unicode code points");
        }
    }

    private static void requirePageSize(int size, int max) {
        if (size < 1 || size > max) {
            throw ProblemType.INVALID_INPUT.because("Page size must be between 1 and " + max);
        }
    }

    private static void requireInsert(int inserted) {
        if (inserted != 1) {
            throw new IllegalStateException("Expected one row to be updated");
        }
    }

    private static UUID lower(UUID first, UUID second) {
        return first.compareTo(second) < 0 ? first : second;
    }

    private static UUID higher(UUID first, UUID second) {
        return first.compareTo(second) < 0 ? second : first;
    }

    private static UUID otherParticipant(ConversationRow conversation, UUID userId) {
        return conversation.userLow().equals(userId) ? conversation.userHigh() : conversation.userLow();
    }

    private static ConversationStatus status(String value) {
        return ConversationStatus.valueOf(value);
    }

    private static ConversationMessageResponse response(String status, ChatMessageRow message) {
        return new ConversationMessageResponse(message.conversationId(), ConversationStatus.valueOf(status), messageResponse(message));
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
}
