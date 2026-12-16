package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.MessagingModels.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageActionsResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageContextResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageRow;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageUpdatesResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationDetailsResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationInboxItem;
import com.sadafm.userservice.messaging.MessagingModels.ConversationInboxResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationInboxRow;
import com.sadafm.userservice.messaging.MessagingModels.ConversationMessageResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationMuteResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationReadResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationRow;
import com.sadafm.userservice.messaging.MessagingModels.ConversationStatus;
import com.sadafm.userservice.messaging.MessagingModels.ConversationUnreadSummaryResponse;
import com.sadafm.userservice.messaging.MessagingModels.EditChatMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.EditChatMessageResponse;
import com.sadafm.userservice.messaging.MessagingModels.MessageMutationTarget;
import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.messaging.MessagingModels.MessageQuoteRow;
import com.sadafm.userservice.messaging.MessagingModels.MessageReactionSummary;
import com.sadafm.userservice.messaging.MessagingModels.MessageReactionsResponse;
import com.sadafm.userservice.messaging.MessagingModels.MessageRequestRow;
import com.sadafm.userservice.messaging.MessagingModels.MessageRequestStatus;
import com.sadafm.userservice.messaging.MessagingModels.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.MessagingModels.MessagingContactPolicy;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationPreviewResponse;
import com.sadafm.userservice.messaging.MessagingModels.MessagingPrivacyResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestRow;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestsPage;
import com.sadafm.userservice.messaging.MessagingModels.ReportMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessagingModels.UpdateConversationMuteRequest;
import com.sadafm.userservice.messaging.MessagingModels.UpdateMessagingPrivacyRequest;
import com.sadafm.userservice.messaging.MessagingModels.VoiceMedia;
import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.domain.VoiceWaveform;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.repository.MessageReactionStore;
import com.sadafm.userservice.messaging.repository.MessageWriteStore;
import com.sadafm.userservice.messaging.repository.MessagingNotificationPreviewStore;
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
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import lombok.RequiredArgsConstructor;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
public class MessagingService {

    public record PreparedSend(UUID recipientId, Optional<ConversationMessageResponse> committed) {}

    private static final Pattern LINK = Pattern.compile("(?i)\\b(?:https?://|www\\.|(?:[a-z0-9-]+\\.)+[a-z]{2,}\\b)\\S*");

    private final ConversationStore store;
    private final MessageWriteStore writes;
    private final MessageReactionStore messageReactions;
    private final ProfileDirectory profiles;
    private final SocialRelationships relationships;
    private final SocialPairGuard pairGuard;
    private final Clock clock;
    private final MessagingSync sync;
    private final VoiceWaveform waveformCodec;
    private final MessagingNoticeEligibility eligibility;
    private final MessagingNotificationPreviewStore previews;
    private static final long EDIT_WINDOW_MINUTES = 15;

    public MessagingPrivacyResponse privacy(UUID userId) {
        requireActiveUsers(userId);
        return new MessagingPrivacyResponse(true, store.findPolicy(userId)
                .map(MessagingAccountPolicy::contactPolicy).orElse(MessagingContactPolicy.OFF));
    }

    @Transactional
    public void updatePrivacy(UUID userId, UpdateMessagingPrivacyRequest request) {
        requireActiveUsers(userId);
        requireOneRow(store.updatePolicy(userId, request.contactPolicy()));
        sync.changed(MessagingSync.Kind.RESTRICTION_CHANGED, userId);
    }

    @Transactional
    public ConversationMessageResponse start(UUID senderId, StartConversationRequest request) {
        UUID recipientId = request.recipientId();
        requireDifferentParticipants(senderId, recipientId);
        // Missing profiles cannot acquire a guard row because it references both users.
        requireActiveUsers(senderId, recipientId);
        pairGuard.lockWithinTransaction(senderId, recipientId);
        requireSendAuthorization(senderId, recipientId, true);
        return findRetriedStart(senderId, recipientId, request.clientMessageId(), request.text())
                .orElseGet(() -> startOrCreateConversation(senderId, recipientId, request));
    }

    @Transactional
    public PreparedSend prepareStart(UUID senderId, StartConversationRequest request) {
        UUID recipientId = request.recipientId();
        requireDifferentParticipants(senderId, recipientId);
        requireSendAuthorization(senderId, recipientId, false);
        if (store.findMessage(senderId, request.clientMessageId()).isPresent()) {
            pairGuard.lockWithinTransaction(senderId, recipientId);
            requireSendAuthorization(senderId, recipientId, true);
            var committed = findRetriedStart(senderId, recipientId, request.clientMessageId(), request.text());
            if (committed.isPresent()) return new PreparedSend(recipientId, committed);
        }
        UserPair participants = UserPair.of(senderId, recipientId);
        var existing = store.findByPair(participants.low(), participants.high());
        if (existing.isEmpty()) {
            if (LINK.matcher(request.text()).find() && !relationships.followsBoth(senderId, recipientId)) {
                throw ProblemType.INVALID_INPUT.because("Message requests cannot contain links");
            }
        } else {
            var conversation = existing.get();
            if (expiredRequestForRestart(senderId, conversation).isEmpty()) requireCanContinue(conversation);
        }
        return new PreparedSend(recipientId, Optional.empty());
    }

    @Transactional
    public PreparedSend prepareSend(UUID senderId, UUID conversationId, UUID clientMessageId, MessagePayload body) {
        var preflight = store.findSendPreflight(conversationId, senderId, clientMessageId)
                .orElseThrow(MessagingService::conversationNotFound);
        UUID recipientId = preflight.recipientId();
        requireActive(preflight.senderActive());
        requireActive(preflight.recipientActive());
        requireCanReceive(senderId, recipientId, preflight.contactPolicy());
        rejectBlock(preflight.blocked());

        ConversationStatus status = preflight.status();
        requireMediaConversation(status, body);
        if (preflight.retryCandidate()) {
            ConversationRow conversation = lockMember(conversationId, senderId, recipientId);
            requireSendAuthorization(senderId, recipientId, true);
            status = conversation.status();
            requireMediaConversation(status, body);
            var committed = findRetriedSend(senderId, conversation, clientMessageId, body);
            if (committed.isPresent()) return new PreparedSend(recipientId, committed);
        }
        requireOpenForSend(status);
        if (body.replyToMessageId() != null
                && !store.isMessageVisible(conversationId, senderId, body.replyToMessageId())) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
        return new PreparedSend(recipientId, Optional.empty());
    }

    @Transactional
    public ConversationMessageResponse send(UUID senderId, UUID conversationId, SendMessageRequest request) {
        return sendToMember(senderId, conversationId, request.clientMessageId(),
                MessagePayload.text(request.text()).replyingTo(request.replyToMessageId()), null);
    }

    @Transactional
    public ConversationMessageResponse sendMedia(UUID senderId, UUID conversationId, UUID clientMessageId,
                                                 MessagePayload body, @Nullable byte[] bytes) {
        if (!"GIF".equals(body.kind()) && !"VOICE".equals(body.kind())) {
            throw ProblemType.INVALID_INPUT.because("Unsupported media");
        }
        return sendToMember(senderId, conversationId, clientMessageId, body, bytes);
    }

    @Transactional
    public VoiceMedia readVoice(UUID actorId, UUID conversationId, UUID messageId) {
        requireActiveUsers(actorId);
        ConversationRow conversation = findMember(conversationId, actorId);
        UUID peer = conversation.otherParticipant(actorId);
        conversation = lockMember(conversationId, actorId, peer);
        requireActiveUsers(actorId, peer);
        requireNotBlocked(actorId, peer);
        if (conversation.status() != ConversationStatus.ACTIVE
                || !store.isMessageVisible(conversationId, actorId, messageId)) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
        return writes.readVoice(messageId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Message not found"));
    }

    private ConversationMessageResponse sendToMember(UUID senderId, UUID conversationId, UUID clientMessageId,
                                                      MessagePayload body, @Nullable byte[] bytes) {
        requireActiveUsers(senderId);
        var before = findMember(conversationId, senderId);
        UUID recipientId = before.otherParticipant(senderId);
        pairGuard.lockWithinTransaction(senderId, recipientId);

        // Lock the recipient's policy before taking the authoritative send snapshot.
        var policy = store.lockRecipientPolicy(recipientId).map(MessagingAccountPolicy::contactPolicy).orElse(null);
        var current = store.findSendPreflight(conversationId, senderId, clientMessageId)
                .filter(state -> recipientId.equals(state.recipientId()))
                .orElseThrow(MessagingService::conversationNotFound);
        requireActive(current.senderActive());
        requireActive(current.recipientActive());
        requireCanReceive(senderId, recipientId, policy);
        rejectBlock(current.blocked());
        var conversation = new ConversationRow(before.id(), before.userLow(), before.userHigh(), current.status());
        requireMediaConversation(current.status(), body);
        if (current.retryCandidate()) {
            var retry = findRetriedSend(senderId, conversation, clientMessageId, body);
            if (retry.isPresent()) return retry.get();
        }
        requireOpenForSend(current.status());
        return sendNewMessage(senderId, conversation, clientMessageId, body, bytes);
    }

    private ConversationRow lockMember(UUID conversationId, UUID actorId, UUID peer) {
        pairGuard.lockWithinTransaction(actorId, peer);
        return findMember(conversationId, actorId);
    }

    private Optional<ConversationMessageResponse> findRetriedSend(UUID senderId, ConversationRow conversation,
                                                                  UUID clientMessageId, MessagePayload body) {
        return store.findMessage(senderId, clientMessageId)
                .map(message -> retryResponse(conversation, senderId, message, body));
    }

    private static void requireMediaConversation(ConversationStatus status, MessagePayload body) {
        if (!"TEXT".equals(body.kind()) && status != ConversationStatus.ACTIVE) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("Media requires an active conversation");
        }
    }

    private static void requireOpenForSend(ConversationStatus status) {
        if (status == ConversationStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_PENDING.because("Accept the message request before sending more messages");
        }
        if (status != ConversationStatus.ACTIVE) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This conversation is closed");
        }
    }

    /** Typing is ephemeral, but obeys the same membership, block and contact-policy rules as sends. */
    public UUID typingRecipient(UUID userId, UUID conversationId) {
        UUID peer = store.findActivePeer(conversationId, userId).orElseThrow(MessagingService::conversationNotFound);
        requireCanReceive(userId, peer, false);
        return peer;
    }

    public ConversationDetailsResponse details(UUID userId, UUID conversationId) {
        return details(userId, findMember(conversationId, userId));
    }

    public ConversationDetailsResponse withRecipient(UUID userId, UUID recipientId) {
        if (userId.equals(recipientId)) throw conversationNotFound();
        UserPair pair = UserPair.of(userId, recipientId);
        ConversationRow canonical = store.findByPair(pair.low(), pair.high()).orElseThrow(
                MessagingService::conversationNotFound);
        return details(userId, canonical.id());
    }

    private ConversationDetailsResponse details(UUID userId, ConversationRow conversation) {
        UUID peer = requireVisibleConversation(userId, conversation);
        var summary = profiles.getSummaries(List.of(peer)).stream().findFirst().orElseThrow(
                MessagingService::conversationNotFound);
        var member = store.findMemberState(conversation.id(), userId).orElseThrow(MessagingService::conversationNotFound);
        return new ConversationDetailsResponse(conversation.id(), conversation.status(), summary,
                conversation.status() == ConversationStatus.ACTIVE && canReceive(userId, peer,
                        store.findPolicy(peer).map(MessagingAccountPolicy::contactPolicy).orElse(MessagingContactPolicy.OFF)),
                member.lastReadSequence(), activeMuteExpiry(member.mutedUntil(), clock.instant()),
                member.mutedIndefinitely());
    }

    private UUID requireVisibleConversation(UUID userId, ConversationRow conversation) {
        UUID peer = conversation.otherParticipant(userId);
        if (conversation.status() == ConversationStatus.RESTRICTED) throw conversationNotFound();
        var active = profiles.activeStatusesFromDatabase(List.of(userId, peer));
        if (!Boolean.TRUE.equals(active.get(userId)) || !Boolean.TRUE.equals(active.get(peer))
                || relationships.blockedBetween(userId, peer)) {
            throw conversationNotFound();
        }
        return peer;
    }

    public ConversationUnreadSummaryResponse unreadSummary(UUID userId) {
        requireActiveUsers(userId);
        return store.unreadSummary(userId, clock.instant());
    }

    @Transactional
    public ConversationMuteResponse updateMute(UUID userId, UUID conversationId, UpdateConversationMuteRequest request) {
        UUID peer = findMember(conversationId, userId).otherParticipant(userId);
        var conversation = lockMember(conversationId, userId, peer);
        requireVisibleConversation(userId, conversation);
        if (conversation.status() != ConversationStatus.ACTIVE) throw conversationNotFound();

        Instant now = clock.instant();
        Instant until = switch (request.duration()) {
            case ONE_HOUR -> now.plusSeconds(3_600);
            case EIGHT_HOURS -> now.plusSeconds(28_800);
            case TWENTY_FOUR_HOURS -> now.plusSeconds(86_400);
            case INDEFINITE, OFF -> null;
        };
        boolean indefinitely = request.duration() == UpdateConversationMuteRequest.Duration.INDEFINITE;
        if (!store.updateMute(conversationId, userId, until, indefinitely)) throw conversationNotFound();
        // Refresh this member’s other sessions only. This is sync, not a notification candidate.
        sync.changed(MessagingSync.Kind.RESTRICTION_CHANGED, userId);
        return new ConversationMuteResponse(until, indefinitely);
    }

    private static @Nullable Instant activeMuteExpiry(@Nullable Instant until, Instant now) {
        return until != null && until.isAfter(now) ? until : null;
    }

    private static RuntimeException conversationNotFound() {
        return ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found");
    }

    public ConversationInboxResponse inbox(UUID userId, int size,
                                           @Nullable Instant beforeActivityAt,
                                           @Nullable UUID beforeConversationId) {
        return inbox(userId, size, beforeActivityAt, beforeConversationId, false, "");
    }

    public ConversationInboxResponse inbox(UUID userId, int size, @Nullable Instant beforeActivityAt,
                                           @Nullable UUID beforeConversationId, boolean unreadOnly, String query) {
        requireActiveUsers(userId);
        if ((beforeActivityAt == null) != (beforeConversationId == null)) {
            throw ProblemType.INVALID_INPUT.because("beforeActivityAt and beforeConversationId must be supplied together");
        }
        List<ConversationInboxRow> rows = store.inbox(userId, beforeActivityAt, beforeConversationId, size + 1, unreadOnly, query.strip());
        boolean hasNext = rows.size() > size;
        List<ConversationInboxRow> page = hasNext ? rows.subList(0, size) : rows;
        Map<UUID, UserSummaryResponse> participants = new HashMap<>();
        if (!page.isEmpty()) {
            profiles.getSummaries(page.stream().map(ConversationInboxRow::participantId).toList())
                    .forEach(summary -> participants.put(summary.id(), summary));
        }
        Instant now = clock.instant();
        List<ConversationInboxItem> items = page.stream()
                .map(row -> new ConversationInboxItem(row.conversationId(), row.status(),
                        participants.get(row.participantId()), row.lastMessagePreview(), row.lastActivityAt(), row.unreadCount(),
                        row.lastMessageKind(), row.lastMessageDurationMs(),
                        activeMuteExpiry(row.mutedUntil(), now), row.mutedIndefinitely()))
                .toList();
        ConversationInboxRow last = hasNext ? page.getLast() : null;
        return new ConversationInboxResponse(items,
                last == null ? null : last.lastActivityAt(),
                last == null ? null : last.conversationId());
    }

    public ChatMessageHistoryResponse history(UUID userId, UUID conversationId, int size, @Nullable Long beforeSequence) {
        requireHistoryAccess(userId, conversationId);
        long cursor = beforeSequence == null ? Long.MAX_VALUE : beforeSequence;
        List<ChatMessageRow> rows = store.history(conversationId, userId, cursor, size + 1);
        boolean hasNext = rows.size() > size;
        List<ChatMessageRow> page = rows.subList(0, Math.min(size, rows.size()));
        Long nextBeforeSequence = hasNext ? page.getLast().sequence() : null;
        return new ChatMessageHistoryResponse(messageResponses(userId, conversationId, page.reversed()),
                nextBeforeSequence);
    }

    public ChatMessageUpdatesResponse newerMessages(UUID userId, UUID conversationId, int size, long afterSequence) {
        requireHistoryAccess(userId, conversationId);
        var rows = store.newerMessages(conversationId, userId, afterSequence, size + 1);
        var page = rows.subList(0, Math.min(size, rows.size()));
        return new ChatMessageUpdatesResponse(messageResponses(userId, conversationId, page), rows.size() > size);
    }

    private void requireHistoryAccess(UUID userId, UUID conversationId) {
        requireActiveUsers(userId);
        var conversation = findMember(conversationId, userId);
        UUID peer = conversation.otherParticipant(userId);
        requireActiveUsers(peer);
        requireNotBlocked(userId, peer);
        if (conversation.status() == ConversationStatus.RESTRICTED) {
            throw conversationNotFound();
        }
    }

    public ChatMessageContextResponse context(UUID userId, UUID conversationId, UUID anchorMessageId) {
        requireVisibleConversation(userId, findMember(conversationId, userId));
        int eachSide = 8;
        var rows = store.context(conversationId, userId, anchorMessageId, eachSide + 1);
        var anchorIndex = java.util.stream.IntStream.range(0, rows.size())
                .filter(index -> rows.get(index).id().equals(anchorMessageId)).findFirst()
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Message not found"));
        boolean earlier = anchorIndex > eachSide;
        boolean later = rows.size() - anchorIndex - 1 > eachSide;
        var page = rows.subList(earlier ? 1 : 0, later ? rows.size() - 1 : rows.size());
        return new ChatMessageContextResponse(messageResponses(userId, conversationId, page), anchorMessageId,
                earlier ? page.getFirst().sequence() : null, later ? page.getLast().sequence() : null);
    }

    public List<PendingMessageRequestResponse> pendingRequests(UUID recipientId) {
        requireActiveUsers(recipientId);
        return store.pendingRequests(recipientId, clock.instant(), MessagingConstants.MAX_PENDING_REQUESTS).stream()
                .map(MessagingService::pendingRequestResponse)
                .toList();
    }

    public PendingMessageRequestsPage pendingRequestsPage(UUID recipientId, int size,
                                                          @Nullable Instant afterExpiresAt,
                                                          @Nullable UUID afterConversationId) {
        requireActiveUsers(recipientId);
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
        return new PendingMessageRequestsPage(page.stream().map(MessagingService::pendingRequestResponse).toList(),
                last == null ? null : last.expiresAt(), last == null ? null : last.conversationId());
    }

    public PendingMessageRequestResponse pendingRequest(UUID recipientId, UUID conversationId) {
        requireActiveUsers(recipientId);
        return store.findVisiblePendingRequest(recipientId, conversationId, clock.instant())
                .map(MessagingService::pendingRequestResponse)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
    }

    @Transactional
    public void markRequestSeen(UUID recipientId, UUID conversationId) {
        lockIncomingRequest(recipientId, conversationId);
        Instant now = clock.instant();
        var pending = store.findVisiblePendingRequest(recipientId, conversationId, now)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
        if (pending.seenAt() == null && store.markRequestSeen(recipientId, conversationId, now)) {
            sync.changed(MessagingSync.Kind.REQUEST_CHANGED, recipientId);
        }
    }

    @Transactional
    public boolean acceptRequest(UUID recipientId, UUID conversationId) {
        var request = lockIncomingRequest(recipientId, conversationId);
        requireSendAuthorization(request.requesterId(), recipientId, true);
        if (request.status() == MessageRequestStatus.ACCEPTED) return true;
        requirePendingRequest(request);

        Instant now = clock.instant();
        boolean withinWindow = request.expiresAt().isAfter(now);
        completeRequest(request, withinWindow ? MessageRequestStatus.ACCEPTED : MessageRequestStatus.EXPIRED, now);
        return withinWindow;
    }

    @Transactional
    public void declineRequest(UUID recipientId, UUID conversationId) {
        var request = lockIncomingRequest(recipientId, conversationId);
        if (request.status() == MessageRequestStatus.DECLINED) return;
        requirePendingRequest(request);

        Instant now = clock.instant();
        completeRequest(request, request.expiresAt().isAfter(now)
                ? MessageRequestStatus.DECLINED : MessageRequestStatus.EXPIRED, now);
    }

    private MessageRequestRow lockIncomingRequest(UUID recipientId, UUID conversationId) {
        requireActiveUsers(recipientId);
        var request = findIncomingRequest(recipientId, conversationId);
        pairGuard.lockWithinTransaction(recipientId, request.requesterId());
        return findIncomingRequest(recipientId, conversationId);
    }

    private MessageRequestRow findIncomingRequest(UUID recipientId, UUID conversationId) {
        return store.findRequest(conversationId, recipientId)
                .orElseThrow(() -> ProblemType.MESSAGE_REQUEST_NOT_FOUND.because("Message request not found"));
    }

    private static void requirePendingRequest(MessageRequestRow request) {
        if (request.status() != MessageRequestStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This message request is closed");
        }
    }

    private void completeRequest(MessageRequestRow request, MessageRequestStatus decision, Instant at) {
        UUID conversationId = request.conversationId();
        UUID recipientId = request.recipientId();
        boolean accepted = decision == MessageRequestStatus.ACCEPTED;
        requireOneRow(store.updateRequest(conversationId, recipientId, decision, at));
        requireOneRow(store.updateStatus(conversationId,
                accepted ? ConversationStatus.ACTIVE : ConversationStatus.CLOSED, at));
        if (accepted) requireOneRow(store.refreshUnreadCount(conversationId, recipientId));
        sync.changed(MessagingSync.Kind.REQUEST_CHANGED, recipientId, request.requesterId());
    }

    @Transactional
    public void reportMessage(UUID reporterId, UUID conversationId, UUID messageId, ReportMessageRequest request) {
        requireActiveUsers(reporterId);
        // Recipients can explicitly report a received message even after blocking its sender.
        if (!writes.report(reporterId, conversationId, messageId, request.reason().name(), clock.instant())) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
    }

    @Transactional
    public ConversationReadResponse advanceRead(UUID userId, UUID conversationId, AdvanceConversationReadRequest request) {
        requireActiveUsers(userId);
        ConversationRow before = findMember(conversationId, userId);
        UUID peer = before.otherParticipant(userId);
        pairGuard.lockWithinTransaction(userId, peer);
        ConversationRow current = findMember(conversationId, userId);
        requireActiveUsers(userId, peer);
        requireNotBlocked(userId, peer);
        if (current.status() != ConversationStatus.ACTIVE) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Conversation not found");
        }
        var advance = writes.advanceRead(conversationId, userId, request.throughSequence())
                .orElseThrow(MessagingService::conversationNotFound);
        if (advance.moved()) sync.revisionPersisted();
        return new ConversationReadResponse(advance.sequence(), advance.unreadCount());
    }

    private ConversationMessageResponse sendNewMessage(UUID senderId, ConversationRow conversation,
                                                       UUID clientMessageId, String text) {
        return sendNewMessage(senderId, conversation, clientMessageId, MessagePayload.text(text), null);
    }

    private ConversationMessageResponse sendNewMessage(UUID senderId, ConversationRow conversation,
                                                       UUID clientMessageId, MessagePayload body, @Nullable byte[] bytes) {
        ConversationStatus status = conversation.status();
        if (status == ConversationStatus.PENDING && (body.text() == null || LINK.matcher(body.text()).find())) {
            throw ProblemType.INVALID_INPUT.because("Message requests cannot contain links");
        }
        if (status != ConversationStatus.ACTIVE && status != ConversationStatus.PENDING) {
            throw ProblemType.MESSAGE_REQUEST_CLOSED.because("This conversation is closed");
        }

        // Under the pair lock, the visible quote also validates the target for this write.
        MessageQuoteRow quote = body.replyToMessageId() == null ? null
                : store.quotes(conversation.id(), senderId, List.of(body.replyToMessageId())).stream().findFirst()
                        .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Message not found"));
        Instant createdAt = clock.instant();
        UUID recipientId = conversation.otherParticipant(senderId);
        var appended = writes.appendMessage(conversation.id(), senderId, recipientId,
                clientMessageId, body, createdAt, status == ConversationStatus.ACTIVE)
                .orElseThrow(() -> store.findForMember(conversation.id(), senderId).isEmpty()
                        ? conversationNotFound()
                        : ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used"));
        var message = appended.message();
        if (bytes != null) writes.saveVoice(message.id(), bytes, body.mediaType());
        sync.messagePersisted();
        var inboxUpdate = status == ConversationStatus.ACTIVE
                ? new ConversationMessageResponse.InboxUpdate(message.createdAt(), appended.senderUnread()) : null;
        // No other transaction can have reacted to a message that has not committed yet.
        return new ConversationMessageResponse(conversation.id(), status,
                messageResponse(message, quote, List.of()), inboxUpdate);
    }

    private Optional<ConversationMessageResponse> findRetriedStart(UUID senderId, UUID recipientId,
                                                                     UUID clientMessageId, String text) {
        return store.findMessage(senderId, clientMessageId).map(message -> {
            ConversationRow conversation = findMember(message.conversationId(), senderId);
            if (!conversation.otherParticipant(senderId).equals(recipientId)) {
                throw ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used");
            }
            return retryResponse(conversation, senderId, message, MessagePayload.text(text));
        });
    }

    private ConversationMessageResponse retryResponse(ConversationRow conversation, UUID senderId,
                                                        ChatMessageRow message, MessagePayload body) {
        if (!message.conversationId().equals(conversation.id())) {
            throw ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used");
        }
        if (conversation.status() == ConversationStatus.RESTRICTED ||
                !store.isMessageVisible(conversation.id(), senderId, message.id())) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
        boolean exactText = message.editedAt() == null
                ? java.util.Objects.equals(body.text(), message.text())
                : body.text() != null && store.matchesOriginalText(message.id(), body.text());
        if (!body.matches(message, waveformCodec.parse(message.waveformJson()), exactText)) {
            throw ProblemType.MESSAGE_ID_CONFLICT.because("Client message ID was already used");
        }
        return new ConversationMessageResponse(conversation.id(), conversation.status(),
                messageResponses(senderId, conversation.id(), List.of(message)).getFirst(), null);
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
        var expired = expiredRequestForRestart(senderId, conversation);
        if (expired.isPresent()) {
            var prior = expired.get();
            Instant now = clock.instant();
            if (prior.status() == MessageRequestStatus.PENDING) {
                requireOneRow(store.updateRequest(conversation.id(), prior.recipientId(), MessageRequestStatus.EXPIRED, now));
            }
            requireOneRow(store.updateStatus(conversation.id(), ConversationStatus.ACTIVE, now));
            requireOneRow(store.refreshUnreadCount(conversation.id(), prior.recipientId()));
            conversation = findMember(conversation.id(), senderId);
        } else {
            requireCanContinue(conversation);
        }
        return sendNewMessage(senderId, conversation, request.clientMessageId(), request.text());
    }

    private Optional<MessageRequestRow> expiredRequestForRestart(UUID senderId, ConversationRow conversation) {
        if (conversation.status() != ConversationStatus.PENDING && conversation.status() != ConversationStatus.CLOSED) {
            return Optional.empty();
        }
        UUID peer = conversation.otherParticipant(senderId);
        var previous = store.findRequest(conversation.id(), peer)
                .or(() -> store.findRequest(conversation.id(), senderId));
        return previous.filter(prior -> prior.status() == MessageRequestStatus.EXPIRED
                || (prior.status() == MessageRequestStatus.PENDING && !prior.expiresAt().isAfter(clock.instant())))
                .map(prior -> {
                    // Only a newly mutual relationship permits reopening; no repeated unsolicited requests.
                    if (!relationships.followsBoth(senderId, peer)) {
                        throw ProblemType.MESSAGE_REQUEST_EXPIRED.because("This message request has expired");
                    }
                    return prior;
                });
    }

    private static void requireCanContinue(ConversationRow conversation) {
        switch (conversation.status()) {
            case ACTIVE -> {}
            case PENDING -> throw ProblemType.MESSAGE_REQUEST_PENDING
                    .because("Accept or decline the pending message request first");
            case CLOSED, RESTRICTED -> throw ProblemType.MESSAGE_REQUEST_CLOSED
                    .because("This conversation is closed");
        }
    }

    private ConversationMessageResponse createConversation(UUID senderId, UUID recipientId,
                                                           UserPair participants,
                                                           StartConversationRequest request) {
        boolean direct = relationships.followsBoth(senderId, recipientId);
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

        store.addMembers(conversationId, participants.low(), participants.high(), now);
        if (!direct) {
            requireOneRow(store.createRequest(conversationId, senderId, recipientId,
                    now.plus(MessagingConstants.REQUEST_LIFETIME)));
        }

        var conversation = new ConversationRow(conversationId, participants.low(), participants.high(), status);
        return sendNewMessage(senderId, conversation, request.clientMessageId(), request.text());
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
            requireActive(statuses.get(userId));
        }
    }

    private static void requireActive(@Nullable Boolean active) {
        if (active == null) {
            throw ProblemType.USER_NOT_FOUND.because("Profile not found");
        }
        if (!active) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this account");
        }
    }

    private void requireSendAuthorization(UUID senderId, UUID recipientId, boolean locked) {
        requireActiveUsers(senderId, recipientId);
        requireCanReceive(senderId, recipientId, locked);
        requireNotBlocked(senderId, recipientId);
    }

    private void requireCanReceive(UUID senderId, UUID recipientId) {
        requireCanReceive(senderId, recipientId, true);
    }

    private void requireCanReceive(UUID senderId, UUID recipientId, boolean locked) {
        // Only the final command locks the recipient policy, serializing it with changes to that policy.
        var current = locked ? store.lockRecipientPolicy(recipientId) : store.findPolicy(recipientId);
        requireCanReceive(senderId, recipientId, current.map(MessagingAccountPolicy::contactPolicy).orElse(null));
    }

    private void requireCanReceive(UUID senderId, UUID recipientId, @Nullable MessagingContactPolicy policy) {
        if (!canReceive(senderId, recipientId, policy)) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this relationship");
        }
    }

    private boolean canReceive(UUID senderId, UUID recipientId, @Nullable MessagingContactPolicy policy) {
        return policy == MessagingContactPolicy.ALLOW_REQUESTS ||
                (policy == MessagingContactPolicy.MUTUALS && relationships.followsBoth(senderId, recipientId));
    }

    private void requireNotBlocked(UUID firstUserId, UUID secondUserId) {
        rejectBlock(relationships.blockedBetween(firstUserId, secondUserId));
    }

    private static void rejectBlock(boolean blocked) {
        if (blocked) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this relationship");
        }
    }

    private static void requireOneRow(int affectedRows) {
        if (affectedRows != 1) {
            throw new IllegalStateException("Expected exactly one affected row");
        }
    }

    private List<ChatMessageResponse> messageResponses(UUID viewerId, UUID conversationId, List<ChatMessageRow> rows) {
        var ids = rows.stream().map(ChatMessageRow::replyToMessageId).filter(java.util.Objects::nonNull).distinct().toList();
        var quotes = new HashMap<UUID, MessageQuoteRow>();
        store.quotes(conversationId, viewerId, ids).forEach(quote -> quotes.put(quote.messageId(), quote));
        var visibleMessages = rows.stream().filter(message -> message.deletedAt() == null).map(ChatMessageRow::id).toList();
        var reactions = messageReactions.summaries(visibleMessages, viewerId);
        return rows.stream().map(message -> messageResponse(message, quotes.get(message.replyToMessageId()),
                reactions.getOrDefault(message.id(), List.of()))).toList();
    }

    private ChatMessageResponse messageResponse(ChatMessageRow message, @Nullable MessageQuoteRow quote,
                                                List<MessageReactionSummary> reactions) {
        var target = message.replyToMessageId();
        var reply = target == null ? null : quote == null
                ? new ChatMessageResponse.Reply(target, false, null, null, null)
                : new ChatMessageResponse.Reply(target, true, quote.senderId(), quote.kind(), quote.text());
        return new ChatMessageResponse(message.id(), message.conversationId(), message.sequence(), message.senderId(),
                message.clientMessageId(), message.text(), message.createdAt(), message.editedAt(), message.deletedAt(),
                message.kind(),
                message.mediaUrl() == null ? null : new ChatMessageResponse.Gif(message.mediaReference(), message.mediaUrl(),
                        message.previewUrl(), message.altText(), message.gifWidth(), message.gifHeight(),
                        message.previewWidth(), message.previewHeight()),
                message.durationMs() == null ? null : new ChatMessageResponse.Voice(message.durationMs(), message.mediaType(),
                        waveformCodec.parse(message.waveformJson())), reply, reactions);
    }

    private static PendingMessageRequestResponse pendingRequestResponse(PendingMessageRequestRow request) {
        ChatMessageResponse message = new ChatMessageResponse(request.messageId(), request.conversationId(), request.sequence(),
                request.requesterId(), request.clientMessageId(), request.text(), request.createdAt(), null, null, "TEXT", null, null);
        return new PendingMessageRequestResponse(request.conversationId(), request.requesterId(), request.expiresAt(),
                request.seenAt(), message);
    }


    public ChatMessageActionsResponse actions(UUID actor, UUID conversation, UUID message) {
        UUID peer = requireActiveConversation(actor, conversation);
        var target = findTarget(actor, conversation, message);
        if (target.hidden()) throw notFound();
        boolean own = actor.equals(target.senderId());
        return new ChatMessageActionsResponse(own && canEdit(target, clock.instant()) && canEditSend(actor, peer, false),
                true, own && !target.deleted(), target.editedAt());
    }

    @Transactional
    public EditChatMessageResponse edit(UUID actor, UUID conversation, UUID message, EditChatMessageRequest request) {
        UUID peer = lockActiveConversation(actor, conversation);
        var target = findTarget(actor, conversation, message);
        if (!actor.equals(target.senderId()) || target.hidden() || target.deleted()) throw notFound();
        Instant now = clock.instant();
        if (!canEdit(target, now) || !canEditSend(actor, peer, true)) {
            throw ProblemType.MESSAGE_EDIT_NOT_ALLOWED.because("This message can no longer be edited");
        }
        if (!Objects.equals(target.editedAt(), request.expectedEditedAt())) {
            throw ProblemType.MESSAGE_EDIT_CONFLICT.because("This message changed. Refresh it before editing again.");
        }
        if (target.editedAt() != null && target.text().equals(request.text())) {
            return new EditChatMessageResponse(target.editedAt());
        }
        Instant editedAt = now.truncatedTo(ChronoUnit.MICROS);
        if (target.editedAt() != null && !editedAt.isAfter(target.editedAt())) {
            editedAt = target.editedAt().plus(1, ChronoUnit.MICROS);
        }
        if (!store.updateMessageText(conversation, message, actor, request.text(), editedAt)) throw notFound();
        sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actor, peer);
        return new EditChatMessageResponse(editedAt);
    }

    @Transactional
    public void deleteForMe(UUID actor, UUID conversation, UUID message) {
        lockActiveConversation(actor, conversation);
        findTarget(actor, conversation, message);
        if (store.hideMessage(message, actor)) {
            sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actor);
        }
    }

    @Transactional
    public void deleteForEveryone(UUID actor, UUID conversation, UUID message) {
        UUID peer = lockActiveConversation(actor, conversation);
        var target = findTarget(actor, conversation, message);
        if (!actor.equals(target.senderId())) throw notFound();
        if (target.deleted()) return;
        if (target.hidden()) throw notFound();
        if (store.tombstoneMessage(conversation, message, actor, clock.instant())) {
            sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actor, peer);
        }
    }

    private UUID lockActiveConversation(UUID actor, UUID conversation) {
        var before = store.findForMember(conversation, actor).orElseThrow(MessagingService::notFound);
        pairGuard.lockWithinTransaction(actor, before.otherParticipant(actor));
        return requireActiveConversation(actor, conversation);
    }

    private UUID requireActiveConversation(UUID actor, UUID conversation) {
        return store.findActivePeer(conversation, actor).orElseThrow(MessagingService::notFound);
    }

    private boolean canEditSend(UUID actor, UUID peer, boolean locked) {
        var accountPolicy = locked ? store.lockRecipientPolicy(peer) : store.findPolicy(peer);
        var policy = accountPolicy.map(MessagingAccountPolicy::contactPolicy).orElse(MessagingContactPolicy.OFF);
        return policy == MessagingContactPolicy.ALLOW_REQUESTS ||
                (policy == MessagingContactPolicy.MUTUALS && relationships.followsBoth(actor, peer));
    }

    private MessageMutationTarget findTarget(UUID actor, UUID conversation, UUID message) {
        return store.findMutationTarget(conversation, message, actor).orElseThrow(MessagingService::notFound);
    }

    private static boolean canEdit(MessageMutationTarget target, Instant now) {
        return !target.deleted() && "TEXT".equals(target.kind())
                && now.isBefore(target.createdAt().plus(EDIT_WINDOW_MINUTES, ChronoUnit.MINUTES));
    }

    private static RuntimeException notFound() {
        return ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
    }

    @Transactional
    public MessageReactionsResponse putReaction(UUID actorId, UUID conversationId, UUID messageId, String emoji) {
        UUID peer = authorizeReaction(actorId, conversationId, messageId);
        return finishReaction(actorId, peer, conversationId, messageId,
                messageReactions.put(conversationId, messageId, actorId, emoji));
    }

    @Transactional
    public MessageReactionsResponse removeReaction(UUID actorId, UUID conversationId, UUID messageId) {
        UUID peer = authorizeReaction(actorId, conversationId, messageId);
        return finishReaction(actorId, peer, conversationId, messageId,
                messageReactions.remove(conversationId, messageId, actorId));
    }

    private UUID authorizeReaction(UUID actor, UUID conversation, UUID message) {
        UUID peer = lockActiveConversation(actor, conversation);
        if (!store.isMessageVisible(conversation, actor, message)) throw notFound();
        return peer;
    }

    private MessageReactionsResponse finishReaction(UUID actorId, UUID peer, UUID conversationId, UUID messageId,
                                             boolean changed) {
        if (changed) {
            if (store.isMessageVisible(conversationId, peer, messageId)) {
                sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actorId, peer);
            } else {
                sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actorId);
            }
        }
        return new MessageReactionsResponse(messageReactions.summaries(List.of(messageId), actorId)
                .getOrDefault(messageId, List.of()));
    }

    public Optional<MessagingNotificationPreviewResponse> notificationPreview(
            UUID userId, UUID conversationId, UUID messageId) {
        return eligibility.eligible(userId, messageId)
                .filter(MessagingNotice::previewAllowed)
                .filter(notice -> conversationId.equals(notice.conversationId()))
                .flatMap(notice -> previews.find(userId, conversationId, messageId));
    }
}
