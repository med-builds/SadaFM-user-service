package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.domain.ChatMessageRow;
import com.sadafm.userservice.messaging.domain.ConversationInboxRow;
import com.sadafm.userservice.messaging.domain.ConversationRow;
import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.domain.MessageRequestRow;
import com.sadafm.userservice.messaging.domain.MessageRequestStatus;
import com.sadafm.userservice.messaging.domain.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.domain.MessagingContactPolicy;
import com.sadafm.userservice.messaging.dto.MessagingPrivacyResponse;
import com.sadafm.userservice.messaging.dto.UpdateMessagingPrivacyRequest;
import com.sadafm.userservice.messaging.domain.PendingMessageRequestRow;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxItem;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.dto.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.dto.PendingMessageRequestsPage;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.ReportMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.messaging.service.MessagingSync;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.model.UserPair;
import com.sadafm.userservice.social.service.SocialPairGuard;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.Clock;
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
    private final Clock clock;
    private final MessagingSync sync;

    @Override
    public MessagingPrivacyResponse privacy(UUID userId) {
        requireActiveUsers(userId);
        return store.findPolicy(userId)
                .map(policy -> new MessagingPrivacyResponse(policy.adultVerified(), policy.contactPolicy()))
                .orElseGet(() -> new MessagingPrivacyResponse(false, MessagingContactPolicy.OFF));
    }

    @Override
    @Transactional
    public void updatePrivacy(UUID userId, UpdateMessagingPrivacyRequest request) {
        requireActiveUsers(userId);
        if (store.updatePolicy(userId, request.contactPolicy()) != 1) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("This account is not eligible for messaging");
        }
        sync.changed(MessagingSync.Kind.RESTRICTION_CHANGED, userId);
    }

    @Override
    @Transactional
    public ConversationMessageResponse start(UUID senderId, StartConversationRequest request) {
        requireActiveUsers(senderId);
        UUID recipientId = request.recipientId();
        requireDifferentParticipants(senderId, recipientId);
        pairGuard.lockWithinTransaction(senderId, recipientId);
        requireActiveUsers(senderId, recipientId);
        requireCanExchange(senderId, recipientId);
        requireNotBlocked(senderId, recipientId);
        return findRetriedStart(senderId, recipientId, request.clientMessageId(), request.text())
                .orElseGet(() -> startOrCreateConversation(senderId, recipientId, request));
    }

    @Override
    public UUID recipientForSend(UUID senderId, UUID conversationId) {
        return findMember(conversationId, senderId).otherParticipant(senderId);
    }

    @Override
    public boolean isExactRetry(UUID senderId, UUID recipientId, @Nullable UUID conversationId,
                                UUID clientMessageId, String text) {
        return store.findMessage(senderId, clientMessageId)
                .filter(message -> (conversationId == null || conversationId.equals(message.conversationId()))
                        && store.isMessageVisible(message.conversationId(), senderId, message.id()) && text.equals(message.text()))
                .flatMap(message -> store.findForMember(message.conversationId(), senderId))
                .filter(conversation -> conversation.status() != ConversationStatus.RESTRICTED)
                .filter(conversation -> conversation.otherParticipant(senderId).equals(recipientId))
                .isPresent();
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

        requireActiveUsers(senderId, recipientId);
        requireCanExchange(senderId, recipientId);
        requireNotBlocked(senderId, recipientId);
        Optional<ChatMessageRow> retried = store.findMessage(senderId, request.clientMessageId());
        if (retried.isPresent()) {
            return retryResponse(conversation, senderId, retried.get(), request.text());
        }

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
        requireEligible(userId);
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
        ConversationRow conversation = findMember(conversationId, userId);
        requireActiveUsers(conversation.otherParticipant(userId));
        requireEligible(userId);
        requireEligible(conversation.otherParticipant(userId));
        requireNotBlocked(userId, conversation.otherParticipant(userId));
        if (conversation.status() == ConversationStatus.RESTRICTED) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found");
        }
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
        requireEligible(recipientId);
        return store.pendingRequests(recipientId, clock.instant(), MessagingConstants.MAX_PENDING_REQUESTS).stream()
                .map(ConversationServiceImpl::pendingRequestResponse)
                .toList();
    }

    @Override
    public PendingMessageRequestsPage pendingRequestsPage(UUID recipientId, int size,
                                                          @Nullable Instant afterExpiresAt,
                                                          @Nullable UUID afterConversationId) {
        requireActiveUsers(recipientId);
        requireEligible(recipientId);
        if (size < 1 || size > MessagingConstants.MAX_PENDING_REQUESTS ||
                (afterExpiresAt == null) != (afterConversationId == null)) {
            throw ProblemType.INVALID_INPUT.because("Use a valid page size and supply both cursor fields together");
        }
        Instant now = clock.instant();
        List<PendingMessageRequestRow> rows = afterExpiresAt == null
                ? store.pendingRequests(recipientId, now, size + 1)
                : store.pendingRequestsAfter(recipientId, now, afterExpiresAt, afterConversationId, size + 1);
        List<PendingMessageRequestRow> page = rows.subList(0, Math.min(size, rows.size()));
        PendingMessageRequestRow last = rows.size() > size ? page.getLast() : null;
        return new PendingMessageRequestsPage(page.stream().map(ConversationServiceImpl::pendingRequestResponse).toList(),
                last == null ? null : last.expiresAt(), last == null ? null : last.conversationId());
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

        requireActiveUsers(recipientId, request.requesterId());
        requireCanExchange(recipientId, request.requesterId());
        requireNotBlocked(recipientId, request.requesterId());
        if (request.status() == MessageRequestStatus.ACCEPTED) {
            return true;
        }
        if (request.status() != MessageRequestStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This message request is closed");
        }
        Instant now = clock.instant();
        if (!request.expiresAt().isAfter(now)) {
            requireOneRow(store.updateRequest(conversationId, recipientId, MessageRequestStatus.EXPIRED, now));
            requireOneRow(store.updateStatus(conversationId, ConversationStatus.CLOSED, now));
            sync.changed(MessagingSync.Kind.REQUEST_CHANGED, recipientId, request.requesterId());
            return false;
        }
        requireOneRow(store.updateRequest(conversationId, recipientId, MessageRequestStatus.ACCEPTED, now));
        requireOneRow(store.updateStatus(conversationId, ConversationStatus.ACTIVE, now));
        requireOneRow(store.refreshUnreadCount(conversationId, recipientId));
        sync.changed(MessagingSync.Kind.REQUEST_CHANGED, recipientId, request.requesterId());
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
        Instant now = clock.instant();
        MessageRequestStatus status = request.expiresAt().isAfter(now)
                ? MessageRequestStatus.DECLINED
                : MessageRequestStatus.EXPIRED;
        requireOneRow(store.updateRequest(conversationId, recipientId, status, now));
        requireOneRow(store.updateStatus(conversationId, ConversationStatus.CLOSED, now));
        sync.changed(MessagingSync.Kind.REQUEST_CHANGED, recipientId, request.requesterId());
    }

    @Override
    @Transactional
    public void reportMessage(UUID reporterId, UUID conversationId, UUID messageId, ReportMessageRequest request) {
        requireActiveUsers(reporterId);
        // Recipients can explicitly report a received message even after blocking its sender.
        if (!store.report(reporterId, conversationId, messageId, request.reason().name(), clock.instant())) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
    }

    @Override
    @Transactional
    public long advanceRead(UUID userId, UUID conversationId, AdvanceConversationReadRequest request) {
        requireActiveUsers(userId);
        ConversationRow before = findMember(conversationId, userId);
        UUID peer = before.otherParticipant(userId);
        pairGuard.lockWithinTransaction(userId, peer);
        ConversationRow current = findMember(conversationId, userId);
        requireActiveUsers(userId, peer);
        requireEligible(userId);
        requireEligible(peer);
        requireNotBlocked(userId, peer);
        if (current.status() != ConversationStatus.ACTIVE) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found");
        }
        long previous = store.readSequence(conversationId, userId).orElse(0L);
        long next = store.advanceRead(conversationId, userId, request.throughSequence())
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        if (next > previous) sync.changed(MessagingSync.Kind.READ_CHANGED, userId);
        return next;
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

        Instant createdAt = clock.instant();
        long sequence = store.allocateSequence(conversation.id(), createdAt)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
        ChatMessageRow message = store.insertMessageReturning(UUID.randomUUID(), conversation.id(), sequence,
                senderId, clientMessageId, text, createdAt)
                .orElseThrow(() -> ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used"));
        UUID recipientId = conversation.otherParticipant(senderId);
        if (store.updateMemberActivity(conversation.id(), senderId, recipientId, createdAt,
                status == ConversationStatus.ACTIVE) != 2) {
            throw new IllegalStateException("Expected exactly two conversation members");
        }
        sync.changed(status == ConversationStatus.PENDING ? MessagingSync.Kind.REQUEST_CREATED
                : MessagingSync.Kind.MESSAGE_CREATED, senderId, recipientId);
        return response(status, message);
    }

    private Optional<ConversationMessageResponse> findRetriedStart(UUID senderId, UUID recipientId,
                                                                     UUID clientMessageId, String text) {
        return store.findMessage(senderId, clientMessageId).map(message -> {
            ConversationRow conversation = findMember(message.conversationId(), senderId);
            if (!conversation.otherParticipant(senderId).equals(recipientId)) {
                throw ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used");
            }
            return retryResponse(conversation, senderId, message, text);
        });
    }

    private ConversationMessageResponse retryResponse(ConversationRow conversation, UUID senderId,
                                                        ChatMessageRow message, String text) {
        if (!message.conversationId().equals(conversation.id())) {
            throw ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used");
        }
        if (conversation.status() == ConversationStatus.RESTRICTED ||
                !store.isMessageVisible(conversation.id(), senderId, message.id())) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
        if (!text.equals(message.text())) {
            throw ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used");
        }
        return response(conversation.status(), message);
    }

    private ConversationRow findMember(UUID conversationId, UUID userId) {
        return store.findForMember(conversationId, userId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found"));
    }

    private ConversationMessageResponse startOrCreateConversation(UUID senderId, UUID recipientId,
                                                                    StartConversationRequest request) {
        UserPair participants = UserPair.of(senderId, recipientId);
        return store.findByPair(participants.low(), participants.high())
                .map(conversation -> continueExistingConversation(senderId, conversation, request))
                .orElseGet(() -> createConversation(senderId, recipientId, participants, request));
    }

    private ConversationMessageResponse continueExistingConversation(UUID senderId, ConversationRow conversation,
                                                                      StartConversationRequest request) {
        UUID peer = conversation.otherParticipant(senderId);
        if (conversation.status() == ConversationStatus.PENDING || conversation.status() == ConversationStatus.CLOSED) {
            Optional<MessageRequestRow> previous = store.findRequest(conversation.id(), peer)
                    .or(() -> store.findRequest(conversation.id(), senderId));
            Instant now = clock.instant();
            if (previous.isPresent()) {
                MessageRequestRow prior = previous.get();
                boolean expiredPending = prior.status() == MessageRequestStatus.PENDING && !prior.expiresAt().isAfter(now);
                if (expiredPending || prior.status() == MessageRequestStatus.EXPIRED) {
                    // Only a newly mutual relationship permits reopening; no repeated unsolicited requests.
                    if (!relationships.followsBoth(senderId, peer)) {
                        throw ProblemType.MESSAGE_REQUEST_EXPIRED.because("This message request has expired");
                    }
                    if (expiredPending) {
                        requireOneRow(store.updateRequest(conversation.id(), prior.recipientId(), MessageRequestStatus.EXPIRED, now));
                    }
                    requireOneRow(store.updateStatus(conversation.id(), ConversationStatus.ACTIVE, now));
                    requireOneRow(store.refreshUnreadCount(conversation.id(), prior.recipientId()));
                    return sendNewMessage(senderId, findMember(conversation.id(), senderId),
                            request.clientMessageId(), request.text());
                }
            }
        }
        return switch (conversation.status()) {
            case ACTIVE -> sendNewMessage(senderId, conversation, request.clientMessageId(), request.text());
            case PENDING -> throw ProblemType.MESSAGE_REQUEST_PENDING
                    .because("Accept or decline the pending message request first");
            case CLOSED, RESTRICTED -> throw ProblemType.MESSAGE_REQUEST_CLOSED
                    .because("This conversation is closed");
        };
    }

    private ConversationMessageResponse createConversation(UUID senderId, UUID recipientId,
                                                           UserPair participants,
                                                           StartConversationRequest request) {
        boolean direct = relationships.followsBoth(senderId, recipientId);
        if (!direct && requireEligible(recipientId).contactPolicy() != MessagingContactPolicy.ALLOW_REQUESTS) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this relationship");
        }
        if (!direct && LINK.matcher(request.text()).find()) {
            throw ProblemType.INVALID_INPUT.because("Message requests cannot contain links");
        }

        Instant now = clock.instant();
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

    private void addConversationMembers(UUID conversationId, UserPair participants, Instant createdAt) {
        requireOneRow(store.addMember(conversationId, participants.low(), createdAt));
        requireOneRow(store.addMember(conversationId, participants.high(), createdAt));
    }

    private ConversationMessageResponse continueAfterConcurrentCreation(UUID senderId, UserPair participants,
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

    private MessagingAccountPolicy requireEligible(UUID userId) {
        return store.findPolicy(userId).filter(MessagingAccountPolicy::adultVerified)
                .orElseThrow(() -> ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this account"));
    }

    private void requireCanExchange(UUID senderId, UUID recipientId) {
        // Privacy writes take an exclusive row lock; hold consistent settings during the command.
        var policies = store.lockPolicies(senderId, recipientId);
        if (policies.size() != 2 || policies.stream().anyMatch(policy ->
                !policy.adultVerified() || policy.contactPolicy() == MessagingContactPolicy.OFF)) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this relationship");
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

}
