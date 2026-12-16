package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.ConversationRepository;
import com.sadafm.userservice.messaging.MessageRepository;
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
import com.sadafm.userservice.messaging.MessagingModels.MessagingConstants;
import com.sadafm.userservice.messaging.MessagingModels.MessagingContactPolicy;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationActivity;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationPreviewResponse;
import com.sadafm.userservice.messaging.MessagingModels.MessagingPrivacyResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestRow;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestsPage;
import com.sadafm.userservice.messaging.MessagingModels.ReportMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.SendPreflight;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessagingModels.UpdateConversationMuteRequest;
import com.sadafm.userservice.messaging.MessagingModels.UpdateMessagingPrivacyRequest;
import com.sadafm.userservice.messaging.MessagingModels.VoiceMedia;
import com.sadafm.userservice.messaging.MessagingService.MessagingAdmissionLimiter;
import com.sadafm.userservice.messaging.MessagingService.MessagingNoticeEligibility;
import com.sadafm.userservice.messaging.MessagingService.MessagingActivity;
import com.sadafm.userservice.messaging.MessagingService.MessagingSync;
import com.sadafm.userservice.messaging.MessagingService.PreparedSend;
import com.sadafm.userservice.preferences.service.NotificationPreferences;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.model.UserPair;
import com.sadafm.userservice.shared.realtime.MessagingPushDispatcher;
import com.sadafm.userservice.shared.realtime.MessagingPushNotice;
import com.sadafm.userservice.shared.realtime.SocialRestrictionChanged;
import com.sadafm.userservice.shared.redis.RedisRepository;
import com.sadafm.userservice.social.service.SocialPairGuard;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.lettuce.core.RedisException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.propagation.PropagatedContext;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.runtime.event.annotation.EventListener;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.TaskScheduler;
import io.micronaut.scheduling.annotation.Scheduled;
import io.micronaut.serde.ObjectMapper;
import io.micronaut.transaction.TransactionDefinition;
import io.micronaut.transaction.annotation.Transactional;
import io.micronaut.transaction.annotation.TransactionalEventListener;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonToken;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.json.JsonFactory;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
public class MessagingService {

    public record PreparedSend(UUID recipientId, Optional<ConversationMessageResponse> committed) {}

    private static final Pattern LINK = Pattern.compile("(?i)\\b(?:https?://|www\\.|(?:[a-z0-9-]+\\.)+[a-z]{2,}\\b)\\S*");

    private final ConversationRepository store;
    private final MessageRepository messages;
    private final MessageRepository.Writes writes;
    private final ProfileDirectory profiles;
    private final SocialRelationships relationships;
    private final SocialPairGuard pairGuard;
    private final Clock clock;
    private final MessagingSync sync;
    private final VoiceWaveform waveformCodec;
    private final MessagingNoticeEligibility eligibility;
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
        if (messages.findMessage(senderId, request.clientMessageId()).isPresent()) {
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
        var preflight = access(conversationId, senderId, clientMessageId);
        UUID recipientId = preflight.recipientId();
        requireActive(preflight.senderActive());
        requireActive(preflight.recipientActive());
        requireCanReceive(preflight, preflight.contactPolicy());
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
                && !messages.isMessageVisible(conversationId, senderId, body.replyToMessageId())) {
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
                || !messages.isMessageVisible(conversationId, actorId, messageId)) {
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
        requireCanReceive(current, policy);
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
        return messages.findMessage(senderId, clientMessageId)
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
        var state = access(conversationId, userId, null);
        if (state.status() != ConversationStatus.ACTIVE || !Boolean.TRUE.equals(state.senderActive())
                || !Boolean.TRUE.equals(state.recipientActive()) || state.blocked()) throw conversationNotFound();
        requireCanReceive(state, state.contactPolicy());
        return state.recipientId();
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
        List<ChatMessageRow> rows = messages.history(conversationId, userId, cursor, size + 1);
        boolean hasNext = rows.size() > size;
        List<ChatMessageRow> page = rows.subList(0, Math.min(size, rows.size()));
        Long nextBeforeSequence = hasNext ? page.getLast().sequence() : null;
        return new ChatMessageHistoryResponse(messageResponses(userId, conversationId, page.reversed()),
                nextBeforeSequence);
    }

    public ChatMessageUpdatesResponse newerMessages(UUID userId, UUID conversationId, int size, long afterSequence) {
        requireHistoryAccess(userId, conversationId);
        var rows = messages.newerMessages(conversationId, userId, afterSequence, size + 1);
        var page = rows.subList(0, Math.min(size, rows.size()));
        return new ChatMessageUpdatesResponse(messageResponses(userId, conversationId, page), rows.size() > size);
    }

    /** A single indexed snapshot for membership, active accounts and block state.
     * The fallback preserves inactive/missing-account errors when membership is absent.
     */
    private SendPreflight access(UUID conversationId, UUID userId, @Nullable UUID clientMessageId) {
        return store.findSendPreflight(conversationId, userId, clientMessageId).orElseThrow(() -> {
            requireActiveUsers(userId);
            return conversationNotFound();
        });
    }

    private void requireHistoryAccess(UUID userId, UUID conversationId) {
        requireVisibleAccess(access(conversationId, userId, null));
    }

    private static void requireVisibleAccess(SendPreflight state) {
        requireActive(state.senderActive());
        requireActive(state.recipientActive());
        rejectBlock(state.blocked());
        if (state.status() == ConversationStatus.RESTRICTED) throw conversationNotFound();
    }

    private static void requireCanReceive(SendPreflight state, @Nullable MessagingContactPolicy policy) {
        if (!state.canReceive(policy)) {
            throw ProblemType.MESSAGE_NOT_ALLOWED.because("Messaging is unavailable for this relationship");
        }
    }

    public ChatMessageContextResponse context(UUID userId, UUID conversationId, UUID anchorMessageId) {
        requireVisibleConversation(userId, findMember(conversationId, userId));
        int eachSide = 8;
        var rows = messages.context(conversationId, userId, anchorMessageId, eachSide + 1);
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
        var before = access(conversationId, userId, null);
        requireActive(before.senderActive());
        pairGuard.lockWithinTransaction(userId, before.recipientId());
        var current = access(conversationId, userId, null);
        requireVisibleAccess(current);
        if (current.status() != ConversationStatus.ACTIVE) throw conversationNotFound();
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
                : messages.quotes(conversation.id(), senderId, List.of(body.replyToMessageId())).stream().findFirst()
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
        return messages.findMessage(senderId, clientMessageId).map(message -> {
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
                !messages.isMessageVisible(conversation.id(), senderId, message.id())) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
        boolean exactText = message.editedAt() == null
                ? java.util.Objects.equals(body.text(), message.text())
                : body.text() != null && messages.matchesOriginalText(message.id(), body.text());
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
        messages.quotes(conversationId, viewerId, ids).forEach(quote -> quotes.put(quote.messageId(), quote));
        var visibleMessages = rows.stream().filter(message -> message.deletedAt() == null).map(ChatMessageRow::id).toList();
        var reactions = writes.summaries(visibleMessages, viewerId);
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
        if (!messages.updateMessageText(conversation, message, actor, request.text(), editedAt)) throw notFound();
        sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actor, peer);
        return new EditChatMessageResponse(editedAt);
    }

    @Transactional
    public void deleteForMe(UUID actor, UUID conversation, UUID message) {
        lockActiveConversation(actor, conversation);
        findTarget(actor, conversation, message);
        if (messages.hideMessage(message, actor)) {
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
        if (messages.tombstoneMessage(conversation, message, actor, clock.instant())) {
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
        return messages.findMutationTarget(conversation, message, actor).orElseThrow(MessagingService::notFound);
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
                writes.putReaction(conversationId, messageId, actorId, emoji));
    }

    @Transactional
    public MessageReactionsResponse removeReaction(UUID actorId, UUID conversationId, UUID messageId) {
        UUID peer = authorizeReaction(actorId, conversationId, messageId);
        return finishReaction(actorId, peer, conversationId, messageId,
                writes.removeReaction(conversationId, messageId, actorId));
    }

    private UUID authorizeReaction(UUID actor, UUID conversation, UUID message) {
        UUID peer = lockActiveConversation(actor, conversation);
        if (!messages.isMessageVisible(conversation, actor, message)) throw notFound();
        return peer;
    }

    private MessageReactionsResponse finishReaction(UUID actorId, UUID peer, UUID conversationId, UUID messageId,
                                             boolean changed) {
        if (changed) {
            if (messages.isMessageVisible(conversationId, peer, messageId)) {
                sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actorId, peer);
            } else {
                sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actorId);
            }
        }
        return new MessageReactionsResponse(writes.summaries(List.of(messageId), actorId)
                .getOrDefault(messageId, List.of()));
    }

    public Optional<MessagingNotificationPreviewResponse> notificationPreview(
            UUID userId, UUID conversationId, UUID messageId) {
        return eligibility.eligible(userId, messageId)
                .filter(MessagingNotice::previewAllowed)
                .filter(notice -> conversationId.equals(notice.conversationId()))
                .flatMap(notice -> writes.findNotificationPreview(userId, conversationId, messageId));
    }

    @Singleton
    @Requires(property = "sadafm.messaging.enabled", value = "true")
    public static class MessagingSync {
        public record LiveRevision(long value, boolean invalidateHistory, @Nullable UUID conversationId) {}
        public enum Kind { MESSAGE_CREATED, MESSAGE_CHANGED, READ_CHANGED, REQUEST_CREATED, REQUEST_CHANGED, RESTRICTION_CHANGED }
        private final JdbcOperations jdbc;

        private final ApplicationEventPublisher<MessagingOutboxWake> publisher;
        private final MessagingRedisSignals signals;
        private final ApplicationEventPublisher<MessagingNoticeOutboxWake> noticePublisher;

        MessagingSync(JdbcOperations jdbc, ApplicationEventPublisher<MessagingOutboxWake> publisher,
                          MessagingRedisSignals signals, ApplicationEventPublisher<MessagingNoticeOutboxWake> noticePublisher) {
            this.jdbc = jdbc;
            this.publisher = publisher;
            this.signals = signals;
            this.noticePublisher = noticePublisher;
        }

        private static final String REVISION_WRITE = """
                changed AS (
                    INSERT INTO user_service.messaging_sync_revision AS sync (user_id, revision)
                    SELECT DISTINCT recipient, 1 FROM unnest(?::uuid[]) AS ids(recipient) ORDER BY recipient
                    ON CONFLICT (user_id) DO UPDATE SET revision = sync.revision + 1
                    RETURNING user_id, revision
                )
                INSERT INTO user_service.messaging_event_outbox (user_id, revision, kind, conversation_id)
                SELECT user_id, revision, ?, ? FROM changed
                """;

        @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
        public void changed(Kind kind, UUID... recipients) {
            if (recipients.length == 0) return;
            jdbc.execute(connection -> {
                var ids = connection.createArrayOf("uuid", recipients);
                try (var statement = connection.prepareStatement("WITH " + REVISION_WRITE)) {
                    statement.setArray(1, ids);
                    statement.setString(2, kind.name());
                    statement.setNull(3, java.sql.Types.OTHER);
                    return statement.executeUpdate();
                } finally {
                    ids.free();
                }
            });
            revisionPersisted();
        }

        @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
        public void revisionPersisted() {
            publisher.publishEvent(new MessagingOutboxWake());
        }

        @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
        public void messagePersisted() {
            revisionPersisted();
            noticePublisher.publishEvent(new MessagingNoticeOutboxWake());
        }

        public Flux<LiveRevision> liveRevisions(UUID userId) {
            return signals.liveRevisions(userId);
        }

        public long revision(UUID userId) {
            return jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement(
                        "SELECT revision FROM user_service.messaging_sync_revision WHERE user_id = ?")) {
                    statement.setObject(1, userId);
                    try (var rows = statement.executeQuery()) {
                        return rows.next() ? rows.getLong(1) : 0L;
                    }
                }
            });
        }

        public Flux<MessagingNotice> liveNotices(UUID userId) {
            return signals.liveNotices(userId);
        }
    }

    @Singleton
    @Requires(property = "sadafm.messaging.enabled", value = "true")
    public static class MessagingActivity {
        // All clients are bounded to one user-scoped key. Use the broker's clock on both update and read.
        private static final String CLOCK_AND_PRUNE = """
                local parts = redis.call('TIME')
                local now = tonumber(parts[1]) * 1000 + math.floor(tonumber(parts[2]) / 1000)
                redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
                """;
        private static final String UPDATE = CLOCK_AND_PRUNE + """
                for _, lease in ipairs(redis.call('ZRANGE', KEYS[1], 0, -1)) do
                  if string.sub(lease, 1, 36) == ARGV[1] then redis.call('ZREM', KEYS[1], lease) end
                end
                if ARGV[2] ~= '' then
                  redis.call('ZADD', KEYS[1], now + 30000, ARGV[2])
                  redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -17)
                  redis.call('PEXPIRE', KEYS[1], 30000)
                end
                return 1
                """;
        private static final String READ = CLOCK_AND_PRUNE + "return redis.call('ZRANGE', KEYS[1], 0, -1)";

        private final StatefulRedisConnection<String, String> redis;

        MessagingActivity(StatefulRedisConnection<String, String> redis) {
            this.redis = redis;
        }

        public void update(UUID userId, MessagingNotificationActivity request) {
            String lease = Boolean.TRUE.equals(request.foreground())
                    ? request.clientId() + "|" + request.surface() + "|" + (request.conversationId() == null
                    ? "" : request.conversationId()) + "|" + request.voice()
                    : "";
            redis.sync().eval(UPDATE, ScriptOutputType.INTEGER, keys(userId), request.clientId().toString(), lease);
        }

        Attention attention(UUID userId, UUID conversationId) {
            List<String> leases = redis.sync().eval(READ, ScriptOutputType.MULTI, keys(userId));
            boolean covered = !leases.isEmpty();
            boolean voiceActive = false;
            for (String lease : leases) {
                String[] fields = lease.split("\\|", -1);
                if (fields.length != 4) continue;
                covered &= "INBOX".equals(fields[1]) || ("CHAT".equals(fields[1]) && conversationId.toString().equals(fields[2]));
                voiceActive |= !"NONE".equals(fields[3]);
            }
            return new Attention(!leases.isEmpty(), covered, voiceActive);
        }

        private static String[] keys(UUID userId) {
            return new String[]{"sadafm:messaging:foreground:v1:" + userId};
        }

        record Attention(boolean foreground, boolean alreadyCovered, boolean voiceActive) {}
    }

    @Singleton
    @Requires(property = "sadafm.messaging.enabled", value = "true")
    public static class MessagingNoticeEligibility {
        private static final String CANDIDATE = """
                SELECT c.id, m.sender_id, m.type, c.status
                  FROM user_service.message m
                  JOIN user_service.conversation c ON c.id = m.conversation_id
                  JOIN user_service.conversation_member me ON me.conversation_id = c.id AND me.user_id = ?
                  JOIN user_service.users sender ON sender.id = m.sender_id AND sender.status = 'ACTIVE'
                  JOIN user_service.users recipient ON recipient.id = me.user_id AND recipient.status = 'ACTIVE'
                  JOIN user_service.messaging_account_policy policy ON policy.user_id = me.user_id
                 WHERE m.id = ?
                   AND m.sender_id <> me.user_id
                   AND NOT EXISTS (
                     SELECT 1 FROM user_service.social_block_pairs block
                     WHERE (block.blocker_id = me.user_id AND block.blocked_id = m.sender_id)
                        OR (block.blocked_id = me.user_id AND block.blocker_id = m.sender_id)
                   )
                   AND (policy.contact_policy = 'ALLOW_REQUESTS' OR (policy.contact_policy = 'MUTUALS'
                     AND EXISTS (SELECT 1 FROM user_service.social_follow_pairs f
                                 WHERE f.follower_id = me.user_id AND f.following_id = m.sender_id)
                     AND EXISTS (SELECT 1 FROM user_service.social_follow_pairs f
                                 WHERE f.follower_id = m.sender_id AND f.following_id = me.user_id)))
                   AND m.type IN ('TEXT', 'GIF', 'VOICE')
                   AND m.deleted_at IS NULL
                   AND m.created_at > CURRENT_TIMESTAMP - INTERVAL '2 minutes'
                   AND m.sequence > GREATEST(me.last_read_sequence, me.cleared_before_sequence)
                   AND NOT me.muted_indefinitely
                   AND (me.muted_until IS NULL OR me.muted_until <= CURRENT_TIMESTAMP)
                   AND NOT EXISTS (
                     SELECT 1 FROM user_service.message_visibility visibility
                     WHERE visibility.message_id = m.id AND visibility.user_id = me.user_id
                   )
                   AND (c.status = 'ACTIVE' OR (c.status = 'PENDING' AND EXISTS (
                     SELECT 1 FROM user_service.message_request r
                     WHERE r.conversation_id = c.id AND r.requester_id = m.sender_id
                       AND r.recipient_id = me.user_id AND r.status = 'PENDING'
                       AND r.seen_at IS NULL
                       AND r.expires_at > CURRENT_TIMESTAMP
                   )))
                """;

        private final JdbcOperations jdbc;
        private final NotificationPreferences notificationPreferences;

        MessagingNoticeEligibility(JdbcOperations jdbc, NotificationPreferences notificationPreferences) {
            this.jdbc = jdbc;
            this.notificationPreferences = notificationPreferences;
        }

        public Optional<MessagingNotice> eligible(UUID recipientId, UUID messageId) {
            return candidate(recipientId, messageId).flatMap(candidate -> {
                var senderId = candidate.senderId();
                var flag = candidate.kind() == MessagingNotice.Kind.REQUEST
                        ? NotificationPreferences.Kind.MESSAGE_REQUEST : NotificationPreferences.Kind.PRIVATE_MESSAGE;
                return notificationPreferences.allowedMessageAppearance(recipientId, flag, senderId)
                        .map(settings -> new MessagingNotice(messageId, candidate.conversationId(), messageId,
                                candidate.kind(), candidate.mediaType(), settings.previews(), settings.sounds()));
            });
        }

        private Optional<Candidate> candidate(UUID userId, UUID messageId) {
            return jdbc.execute(connection -> {
                try (var stmt = connection.prepareStatement(CANDIDATE)) {
                    stmt.setObject(1, userId);
                    stmt.setObject(2, messageId);
                    try (var rows = stmt.executeQuery()) {
                        if (!rows.next()) return Optional.empty();
                        return Optional.of(new Candidate(rows.getObject(1, UUID.class), rows.getObject(2, UUID.class),
                                MessagingNotice.MediaType.valueOf(rows.getString(3)),
                                "PENDING".equals(rows.getString(4)) ? MessagingNotice.Kind.REQUEST : MessagingNotice.Kind.MESSAGE));
                    }
                }
            });
        }

        private record Candidate(UUID conversationId, UUID senderId, MessagingNotice.MediaType mediaType,
                                 MessagingNotice.Kind kind) {}

        public Optional<MessagingNotice> eligible(UUID recipientId, UUID messageId, MessagingNotice.Kind kind) {
            return eligible(recipientId, messageId).filter(notice -> notice.kind() == kind);
        }
    }

    /** Admission control at the HTTP boundary, outside messaging database transactions. */
    @Singleton
    @Requires(property = "sadafm.messaging.enabled", value = "true")
    public static final class MessagingAdmissionLimiter extends RedisRepository {
        private static final String RESERVE = """
                local key=KEYS[1]
                local target=ARGV[1]
                local total=tonumber(redis.call('HGET',key,'total') or '0')
                local distinct=tonumber(redis.call('HGET',key,'distinct') or '0')
                local count=tonumber(redis.call('HGET',key,target) or '0')
                if total >= tonumber(ARGV[3]) or count >= tonumber(ARGV[4]) or
                   (count == 0 and distinct >= tonumber(ARGV[5])) then
                  return math.max(1,redis.call('PTTL',key))
                end
                redis.call('HINCRBY',key,'total',1)
                redis.call('HINCRBY',key,target,1)
                if count == 0 then redis.call('HINCRBY',key,'distinct',1) end
                if total == 0 then redis.call('PEXPIRE',key,ARGV[2]) end
                return 0
                """;

        private static final String RESERVE_INBOUND = """
                local key=KEYS[1]
                local total=tonumber(redis.call('GET',key) or '0')
                if total >= tonumber(ARGV[2]) then return math.max(1,redis.call('PTTL',key)) end
                if redis.call('INCR',key) == 1 then redis.call('PEXPIRE',key,ARGV[1]) end
                return 0
                """;

        private final Duration window;
        private final int senderLimit;
        private final int pairLimit;
        private final int distinctLimit;
        private final int inboundLimit;

        public MessagingAdmissionLimiter(StatefulRedisConnection<String, String> connection, MeterRegistry metrics,
                                         @Value("${sadafm.messaging.admission.window:0s}") Duration window,
                                         @Value("${sadafm.messaging.admission.sender-limit:0}") int senderLimit,
                                         @Value("${sadafm.messaging.admission.pair-limit:0}") int pairLimit,
                                         @Value("${sadafm.messaging.admission.distinct-limit:0}") int distinctLimit,
                                         @Value("${sadafm.messaging.admission.inbound-limit:0}") int inboundLimit) {
            super(connection, metrics, "messaging-admission");
            this.window = window;
            this.senderLimit = senderLimit;
            this.pairLimit = pairLimit;
            this.distinctLimit = distinctLimit;
            this.inboundLimit = inboundLimit;
        }

        public boolean configured() {
            return window.toMillis() > 0 && senderLimit > 0 && pairLimit > 0 && distinctLimit > 0 && inboundLimit > 0;
        }

        public Duration reserve(UUID sender, UUID recipient) {
            if (!configured()) throw new IllegalStateException("Messaging admission limits are not configured");
            String[] keys = {userKey("messaging-admission-v1", sender)};
            Long milliseconds = redisCall(() -> connection.sync().eval(RESERVE, ScriptOutputType.INTEGER, keys,
                    "target:" + recipient, Long.toString(window.toMillis()), Integer.toString(senderLimit),
                    Integer.toString(pairLimit), Integer.toString(distinctLimit)));
            if (milliseconds > 0) return Duration.ofMillis(milliseconds);
            // No cross-slot Lua transaction: a saturated inbox still consumes the sender's attempt,
            // but a sender already over budget cannot consume the recipient's remaining capacity.
            String[] inbound = {userKey("messaging-inbound-v1", recipient)};
            Long inboundDelay = redisCall(() -> connection.sync().eval(RESERVE_INBOUND, ScriptOutputType.INTEGER, inbound,
                    Long.toString(window.toMillis()), Integer.toString(inboundLimit)));
            return Duration.ofMillis(inboundDelay);
        }
    }

    /** Bounded, presentation-only metadata. This does not validate recorded audio. */
    @Singleton
    public static final class VoiceWaveform {
        public static final int MAX_SAMPLES = 32;
        private static final int MAX_JSON_LENGTH = 1024;
        private static final int MAX_NUMBER_LENGTH = 32;
        private static final JsonFactory JSON = new JsonFactory();

        public List<Double> parse(@Nullable String value) {
            if (value == null) return List.of();
            if (value.length() > MAX_JSON_LENGTH) throw invalid();

            try (var parser = JSON.createParser(ObjectReadContext.empty(), value)) {
                if (parser.nextToken() != JsonToken.START_ARRAY) throw invalid();

                var samples = new ArrayList<Double>();
                JsonToken token;
                while ((token = parser.nextToken()) != JsonToken.END_ARRAY) {
                    if (token == null || !token.isNumeric() || samples.size() >= MAX_SAMPLES
                            || parser.getStringLength() > MAX_NUMBER_LENGTH) throw invalid();
                    BigDecimal sample = parser.getDecimalValue();
                    if (sample.signum() < 0 || sample.compareTo(BigDecimal.ONE) > 0) throw invalid();
                    samples.add(Math.round(sample.doubleValue() * 10_000) / 10_000d);
                }
                if (parser.nextToken() != null) throw invalid();
                return List.copyOf(samples);
            } catch (JacksonException | NumberFormatException badJson) {
                throw invalid();
            }
        }

        /** Empty and omitted waveforms use the same JSONB representation. */
        @Nullable
        public String serialize(List<Double> samples) {
            if (samples.isEmpty()) return null;

            var buffer = new StringWriter();
            try (var generator = JSON.createGenerator(ObjectWriteContext.empty(), buffer)) {
                double[] values = samples.stream().mapToDouble(Double::doubleValue).toArray();
                generator.writeArray(values, 0, values.length);
            } catch (JacksonException invalidData) {
                throw new IllegalStateException("Could not serialize voice waveform", invalidData);
            }
            return buffer.toString();
        }

        private static IllegalArgumentException invalid() {
            return new IllegalArgumentException("Invalid voice waveform");
        }
    }
}

/** Apply the same admission rules to text, GIF and voice after service authorization. */
@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
final class MessageSendAdmission {
    private final MessagingAdmissionLimiter limiter;
    private final MessagingService conversations;

    MessageSendAdmission(MessagingAdmissionLimiter limiter, MessagingService conversations) {
        this.limiter = limiter;
        this.conversations = conversations;
    }

    HttpResponse<ConversationMessageResponse> startText(UUID userId, StartConversationRequest request) {
        return send(userId, conversations.prepareStart(userId, request), () -> true,
                () -> HttpResponse.created(conversations.start(userId, request)));
    }

    HttpResponse<ConversationMessageResponse> sendText(UUID userId, UUID conversationId, SendMessageRequest request) {
        var body = MessagePayload.text(request.text()).replyingTo(request.replyToMessageId());
        return send(userId, conversations.prepareSend(userId, conversationId, request.clientMessageId(), body), () -> true,
                () -> HttpResponse.created(conversations.send(userId, conversationId, request)));
    }

    HttpResponse<ConversationMessageResponse> send(UUID senderId, PreparedSend prepared,
            BooleanSupplier available, Supplier<HttpResponse<ConversationMessageResponse>> execute) {
        if (prepared.committed().isPresent()) return HttpResponse.created(prepared.committed().get());
        if (!available.getAsBoolean() || !limiter.configured()) {
            return HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE);
        }
        Duration delay;
        try {
            delay = limiter.reserve(senderId, prepared.recipientId());
        } catch (RedisException unavailable) {
            return HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE);
        }
        if (delay.isZero()) return execute.get();
        long retryAfter = Math.max(1, delay.getSeconds() + (delay.getNano() > 0 ? 1 : 0));
        return HttpResponse.<ConversationMessageResponse>status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, Long.toString(retryAfter));
    }
}

@Singleton
class KlipyLookup {
    private static final Pattern PICKER_SLUG_SUFFIX = Pattern.compile("[A-Za-z0-9]{1,32}");
    private static final int MAX_RESPONSE_BYTES = 131_072;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(4);
    private static final int CACHE_CAPACITY = 256;
    private static final long CACHE_TTL_NANOS = Duration.ofMinutes(5).toNanos();
    private record Cached(MessagePayload payload, long expiresAt) {}

    private final Map<String, Cached> cache = new LinkedHashMap<>(16, .75f, true);
    private final java.net.http.HttpClient http = java.net.http.HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final ObjectMapper json;
    private final String key;

    KlipyLookup(ObjectMapper json, @Value("${sadafm.messaging.klipy.key:}") String key) {
        this.json = json;
        this.key = key;
    }

    boolean available() {
        return key.matches("[A-Za-z0-9_-]{4,128}");
    }

    Optional<MessagePayload> resolve(String slug) throws IOException, InterruptedException {
        if (!available() || !slug.matches("[A-Za-z0-9_-]{1,128}")) return Optional.empty();
        synchronized (cache) {
            var hit = cache.get(slug);
            if (hit != null) {
                if (hit.expiresAt() - System.nanoTime() > 0) return Optional.of(hit.payload());
                cache.remove(slug);
            }
        }
        var result = lookup(slug);
        result.ifPresent(payload -> {
            synchronized (cache) {
                cache.put(slug, new Cached(payload, System.nanoTime() + CACHE_TTL_NANOS));
                if (cache.size() > CACHE_CAPACITY) cache.remove(cache.keySet().iterator().next());
            }
        });
        return result;
    }

    private Optional<MessagePayload> lookup(String slug) throws IOException, InterruptedException {
        var request = java.net.http.HttpRequest.newBuilder(URI.create("https://api.klipy.com/api/v1/" + key + "/gifs/items?slugs=" + slug))
                .timeout(REQUEST_TIMEOUT).header("Accept", "application/json").GET().build();
        var response = fetchBounded(http, request, REQUEST_TIMEOUT);
        if (response.statusCode() != 200) throw new IOException("Provider unavailable");
        return parseResponse(slug, json.readValue(response.body(), Map.class));
    }

    static java.net.http.HttpResponse<byte[]> fetchBounded(java.net.http.HttpClient client, java.net.http.HttpRequest request, Duration timeout)
            throws IOException, InterruptedException {
        var pending = client.sendAsync(request,
                java.net.http.HttpResponse.BodyHandlers.limiting(java.net.http.HttpResponse.BodyHandlers.ofByteArray(), MAX_RESPONSE_BYTES));
        try {
            // java.net.http.HttpRequest's timeout can end after the headers; this deadline also covers downloading the body.
            return pending.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException slowBody) {
            pending.cancel(true);
            throw new HttpTimeoutException("Provider response exceeded deadline");
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            throw interrupted;
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof IOException io) throw io;
            throw new IOException("Provider unavailable", failed.getCause());
        }
    }

    static Optional<MessagePayload> parseResponse(String slug, Map<?, ?> result) {
        if (!Boolean.TRUE.equals(result.get("result"))) return Optional.empty();
        Object rawData = result.get("data");
        Object items = rawData instanceof Map<?, ?> data ? data.get("data") : rawData;
        if (!(items instanceof List<?> list)) return Optional.empty();
        for (Object candidate : list) {
            if (!(candidate instanceof Map<?, ?> item) || !matchesRequestedSlug(slug, item.get("slug"))
                    || !(item.get("file") instanceof Map<?, ?> formats)) continue;
            Rendition gif = rendition(formats, "md", "gif");
            if (gif == null) gif = rendition(formats, "sm", "gif");
            if (gif == null) continue;
            Rendition preview = rendition(formats, "xs", "jpg");
            String title = item.get("title") instanceof String value && value.length() <= 200 ? value : null;
            return Optional.of(new MessagePayload("GIF", null, slug, gif.url(), preview == null ? null : preview.url(),
                    title, null, null, List.of(), gif.dimensions(), preview == null ? null : preview.dimensions()));
        }
        return Optional.empty();
    }

    static boolean matchesRequestedSlug(String requested, Object returned) {
        if (!(returned instanceof String canonical) || canonical.isEmpty()) return false;
        if (requested.equals(canonical)) return true;

        // Klipy's picker can append an opaque --token; the items API returns the canonical slug.
        int separator = requested.lastIndexOf("--");
        return separator == canonical.length()
                && requested.startsWith(canonical)
                && PICKER_SLUG_SUFFIX.matcher(requested.substring(separator + 2)).matches();
    }

    private static Rendition rendition(Map<?, ?> formats, String size, String extension) {
        if (!(formats.get(size) instanceof Map<?, ?> variant)
                || !(variant.get(extension) instanceof Map<?, ?> file)
                || !(file.get("url") instanceof String url) || url.length() > 1024) return null;
        final URI uri;
        try {
            uri = URI.create(url);
        } catch (IllegalArgumentException unsafe) {
            return null;
        }
        if (!"https".equals(uri.getScheme()) || !"static.klipy.com".equals(uri.getHost())
                || uri.getPort() != -1 || uri.getUserInfo() != null || !uri.getPath().endsWith("." + extension)) {
            return null;
        }
        int width = boundedDimension(file.get("width"));
        int height = boundedDimension(file.get("height"));
        var dimensions = width == 0 || height == 0 ? null : new MessagePayload.GifSize(width, height);
        return new Rendition(url, dimensions);
    }

    private static int boundedDimension(Object value) {
        if (!(value instanceof Number number)) return 0;
        double dimension = number.doubleValue();
        return dimension >= 1 && dimension <= MessagePayload.GifSize.MAX_DIMENSION
                && dimension == Math.rint(dimension) ? (int) dimension : 0;
    }

    private record Rendition(String url, MessagePayload.GifSize dimensions) {}
}

/** Bounded, pipe-only inspection using administrator-configured FFmpeg executables. */
final class VoiceAudioValidator {
    static final int MAX_DURATION_MS = 60_000;
    private static final int PCM_BYTES_PER_MS = 16; // Mono, 8 kHz, signed 16-bit PCM.
    private static final int DURATION_TOLERANCE_MS = 500; // Encoder priming, padding, and client timer jitter.
    private static final int TIMEOUT_SECONDS = 4;
    private static final List<String> INPUT_OPTIONS = List.of("-v", "error", "-protocol_whitelist", "pipe",
            "-probesize", "1048576", "-analyzeduration", "1000000", "-max_alloc", "16777216");

    enum Result { VALID, INVALID, UNAVAILABLE, BUSY }

    private final String probe;
    private final String decoder;
    private final boolean ready;
    private final Semaphore permits = new Semaphore(2);

    VoiceAudioValidator(boolean enabled, String probe, String decoder) {
        this.probe = probe;
        this.decoder = decoder;
        this.ready = enabled && versionMatches(probe, "ffprobe") && versionMatches(decoder, "ffmpeg");
    }

    boolean available() {
        return ready && executable(probe) && executable(decoder);
    }

    Result inspect(String mediaType, byte[] audio, int claimedMs) {
        if (!available()) return Result.UNAVAILABLE;
        var format = switch (mediaType) {
            case "audio/webm" -> new Format("matroska", "opus");
            case "audio/ogg" -> new Format("ogg", "opus");
            case "audio/mp4" -> new Format("mov", "aac");
            default -> null;
        };
        if (format == null || claimedMs <= 0 || claimedMs > MAX_DURATION_MS
                || audio.length < 12 || audio.length > 1_048_576
                || ("audio/webm".equals(mediaType) && !webmDocType(audio))) return Result.INVALID;
        if (!permits.tryAcquire()) return Result.BUSY;

        try {
            var streams = run(command(probe, INPUT_OPTIONS, "-f", format.demuxer(),
                    "-show_entries", "stream=codec_name,codec_type", "-of", "csv=p=0", "pipe:0"), audio, 256);
            if (streams == null || !new String(streams, StandardCharsets.US_ASCII).strip()
                    .equals(format.codec() + ",audio")) return Result.INVALID;

            var pcm = run(command(decoder, INPUT_OPTIONS,
                    "-nostdin", "-xerror", "-filter_threads", "1",
                    "-threads", "1", "-f", format.demuxer(), "-c:a", format.codec(), "-i", "pipe:0",
                    "-map", "0:0", "-vn", "-sn", "-dn", "-map_metadata", "-1",
                    "-ac", "1", "-af", "aresample=8000:async=1:first_pts=0",
                    "-c:a", "pcm_s16le", "-f", "s16le", "pipe:1"),
                    audio, MAX_DURATION_MS * PCM_BYTES_PER_MS);
            return pcm != null && pcm.length > 0 && pcm.length % 2 == 0
                    && Math.abs(pcm.length - claimedMs * PCM_BYTES_PER_MS)
                        <= DURATION_TOLERANCE_MS * PCM_BYTES_PER_MS ? Result.VALID : Result.INVALID;
        } catch (IOException unavailable) {
            return Result.UNAVAILABLE;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Result.UNAVAILABLE;
        } finally {
            permits.release();
        }
    }

    private record Format(String demuxer, String codec) {}

    // FFmpeg exposes WebM and Matroska through the same demuxer. Require the exact EBML DocType.
    private static boolean webmDocType(byte[] bytes) {
        int position = 4; // The controller verifies the EBML magic before calling this validator.
        long size = vint(bytes, position, false);
        if (size < 1 || size > 1_024) return false;
        position += vintWidth(bytes[position]);
        long end = position + size;
        if (end > bytes.length) return false;
        boolean found = false;
        while (position < end) {
            long id = vint(bytes, position, true);
            if (id < 0) return false;
            position += vintWidth(bytes[position]);
            long length = vint(bytes, position, false);
            if (length < 0) return false;
            position += vintWidth(bytes[position]);
            if (length > end - position) return false;
            if (id == 0x4282) {
                if (found || length != 4 || bytes[position] != 'w' || bytes[position + 1] != 'e'
                        || bytes[position + 2] != 'b' || bytes[position + 3] != 'm') return false;
                found = true;
            }
            position += (int) length;
        }
        return found;
    }

    private static int vintWidth(byte first) {
        return Integer.numberOfLeadingZeros(Byte.toUnsignedInt(first)) - 23;
    }

    private static long vint(byte[] bytes, int position, boolean id) {
        if (position >= bytes.length) return -1;
        int width = vintWidth(bytes[position]);
        if (width > (id ? 4 : 8) || position + width > bytes.length) return -1;
        int marker = 0x80 >>> (width - 1);
        long value = Byte.toUnsignedInt(bytes[position]) & (id ? 0xff : marker - 1);
        for (int i = 1; i < width; i++) value = (value << 8) | Byte.toUnsignedInt(bytes[position + i]);
        return !id && value == (1L << (7 * width)) - 1 ? -1 : value;
    }

    private static boolean executable(String executable) {
        try {
            var path = Path.of(executable);
            return path.isAbsolute() && Files.isRegularFile(path) && Files.isExecutable(path);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static boolean versionMatches(String executable, String program) {
        if (!executable(executable)) return false;
        try {
            var version = run(List.of(executable, "-version"), new byte[0], 16_384);
            return version != null && new String(version, StandardCharsets.US_ASCII).startsWith(program + " version ");
        } catch (IOException unavailable) {
            return false;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static List<String> command(String executable, List<String> options, String... tail) {
        var args = new ArrayList<String>();
        args.add(executable);
        args.addAll(options);
        args.addAll(List.of(tail));
        return args;
    }

    private static byte[] run(List<String> args, byte[] audio, int maxOutput)
            throws IOException, InterruptedException {
        var builder = new ProcessBuilder(args).redirectError(ProcessBuilder.Redirect.DISCARD);
        builder.environment().clear(); // The decoder should not inherit application credentials or FFmpeg option env.
        var process = builder.start();
        try {
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
            // Drain output and supply input concurrently: neither pipe may block the deadline-owning thread.
            var output = new FutureTask<byte[]>(() -> {
                try (var stdout = process.getInputStream()) {
                    byte[] data = stdout.readNBytes(maxOutput + 1);
                    if (data.length > maxOutput) {
                        process.destroyForcibly();
                        return null;
                    }
                    return data;
                }
            });
            Thread.startVirtualThread(output);
            Thread.startVirtualThread(() -> {
                try (var stdin = process.getOutputStream()) {
                    stdin.write(audio);
                } catch (IOException closed) {
                    // A probe may close stdin after finding stream metadata. Trust the exit status and output.
                }
            });
            if (!process.waitFor(TIMEOUT_SECONDS, TimeUnit.SECONDS) || process.exitValue() != 0) return null;
            return output.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (ExecutionException | TimeoutException failure) {
            return null;
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
}

@Factory
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingClockFactory {
    @Singleton
    @Requires(missingBeans = Clock.class)
    Clock utcClock() {
        return Clock.systemUTC();
    }
}

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
class MessageRequestExpiry {
    private final JdbcOperations jdbc;
    private final Clock clock;
    private final MessagingSync sync;

    @Scheduled(fixedDelay = "1m", initialDelay = "1m")
    @Transactional
    void reconcile() {
        var now = clock.instant().atOffset(ZoneOffset.UTC);
        var recipients = jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    WITH candidates AS (
                        SELECT request.conversation_id
                        FROM user_service.message_request request
                        JOIN user_service.conversation conversation ON conversation.id = request.conversation_id
                        JOIN user_service.social_pair_guards guard ON guard.user_low = conversation.user_low
                                                                  AND guard.user_high = conversation.user_high
                        WHERE request.status = 'PENDING' AND request.expires_at <= ?
                          AND conversation.status = 'PENDING'
                        ORDER BY request.expires_at, request.conversation_id
                        LIMIT 64
                        FOR UPDATE OF guard SKIP LOCKED
                    ), expired AS (
                        UPDATE user_service.message_request request
                        SET status = 'EXPIRED', responded_at = ?
                        FROM candidates WHERE request.conversation_id = candidates.conversation_id
                          AND request.status = 'PENDING' AND request.expires_at <= ?
                        RETURNING request.conversation_id, request.requester_id, request.recipient_id
                    ), closed AS (
                        UPDATE user_service.conversation conversation
                        SET status = 'CLOSED', updated_at = ?
                        FROM expired WHERE conversation.id = expired.conversation_id AND conversation.status = 'PENDING'
                        RETURNING expired.requester_id, expired.recipient_id
                    )
                    SELECT requester_id, recipient_id FROM closed
                    """)) {
                for (int index = 1; index <= 4; index++) statement.setObject(index, now);
                try (var rows = statement.executeQuery()) {
                    var ids = new LinkedHashSet<UUID>();
                    while (rows.next()) {
                        ids.add(rows.getObject(1, UUID.class));
                        ids.add(rows.getObject(2, UUID.class));
                    }
                    return ids;
                }
            }
        });
        if (!recipients.isEmpty()) sync.changed(MessagingSync.Kind.REQUEST_CHANGED, recipients.toArray(UUID[]::new));
    }
}

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
class MessagingRestrictionListener {
    private final MessagingSync sync;

    @EventListener
    void onRestrictionChanged(SocialRestrictionChanged event) {
        sync.changed(MessagingSync.Kind.RESTRICTION_CHANGED, event.first(), event.second());
    }
}

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@Slf4j
class MessagingOutboxPublisher {
    private static final int BATCH_SIZE = 64;
    private static final int MAX_BATCHES_PER_TASK = 8;
    private static final long FIRST_RETRY_MS = 250;
    private static final long MAX_RETRY_MS = 2_000;

    private final JdbcOperations jdbc;
    private final Operations operations;
    private final Executor executor;
    private final DelayedExecutor delayed;
    private final MeterRegistry metrics;

    private final Object wakeup = new Object();
    // All four fields are owned by the wakeup monitor. The monitor never guards I/O.
    private boolean running;
    private boolean requested;
    private boolean retryScheduled;
    private long nextRetryMs = FIRST_RETRY_MS;

    @Inject
    MessagingOutboxPublisher(JdbcOperations jdbc, MessagingRedisSignals signals,
                             @Named(TaskExecutors.VIRTUAL) ExecutorService executor,
                             TaskScheduler scheduler, MeterRegistry metrics) {
        this(jdbc, new DurableOperations(jdbc, signals), executor, (delay, task) -> scheduler.schedule(delay, task), metrics);
    }

    MessagingOutboxPublisher(JdbcOperations jdbc, Operations operations, Executor executor,
                             DelayedExecutor delayed, MeterRegistry metrics) {
        this.jdbc = jdbc;
        this.operations = operations;
        this.executor = executor;
        this.delayed = delayed;
        this.metrics = metrics;
    }

    @TransactionalEventListener(TransactionalEventListener.TransactionPhase.AFTER_COMMIT)
    void wake(MessagingOutboxWake event) {
        scheduleDrain();
    }

    @Scheduled(fixedDelay = "${sadafm.messaging.outbox.recovery-interval:5s}")
    void scheduleDrain() {
        synchronized (wakeup) {
            requested = true;
        }
        submitIfRequested();
    }

    private void submitIfRequested() {
        synchronized (wakeup) {
            if (running || retryScheduled || !requested) return;
            running = true;
        }
        try {
            // AFTER_COMMIT still carries the caller's context (including its pool connection).
            // A detached worker must not reuse it, and holds no connection during Redis publication.
            executor.execute(PropagatedContext.empty().wrap(this::runDrain));
        } catch (RejectedExecutionException shuttingDown) {
            synchronized (wakeup) {
                running = false;
            }
        }
    }

    private void runDrain() {
        boolean failed = true;
        try {
            for (int batch = 0; batch < MAX_BATCHES_PER_TASK; batch++) {
                synchronized (wakeup) {
                    requested = false;
                }
                boolean more = drainBatch();
                synchronized (wakeup) {
                    requested |= more;
                    if (!requested) break;
                }
            }
            failed = false;
        } catch (RuntimeException deferred) {
            // Stage diagnostics above are sanitized; do not let an executor print the raw exception.
        } finally {
            // Check the request again after making the worker idle, so a commit between the last
            // empty SELECT and worker release cannot disappear. A full batch yields after a finite run.
            completeRun(failed);
        }
    }

    private void completeRun(boolean failed) {
        Duration retry = null;
        synchronized (wakeup) {
            running = false;
            if (failed) {
                requested = true;
                retryScheduled = true;
                retry = Duration.ofMillis(nextRetryMs);
                nextRetryMs = Math.min(nextRetryMs * 2, MAX_RETRY_MS);
            } else {
                nextRetryMs = FIRST_RETRY_MS;
            }
        }
        if (retry == null) {
            submitIfRequested();
            return;
        }
        try {
            delayed.execute(retry, this::retry);
        } catch (RejectedExecutionException shuttingDown) {
            synchronized (wakeup) {
                retryScheduled = false;
            }
        }
    }

    private void retry() {
        synchronized (wakeup) {
            retryScheduled = false;
        }
        submitIfRequested();
    }

    private boolean drainBatch() {
        var events = stage("read", operations::pending);
        if (events.isEmpty()) return false;
        stage("publish", () -> {
            operations.publish(events);
            return null;
        });
        // One Redis command covers this batch. Ambiguous publication or acknowledgement
        // failures leave the entire batch replayable; revisions are idempotent hints.
        stage("acknowledge", () -> {
            operations.acknowledge(events);
            return null;
        });
        return events.size() == BATCH_SIZE;
    }

    private <T> T stage(String stage, Supplier<T> action) {
        var timer = Timer.start(metrics);
        String outcome = "ok";
        try {
            return action.get();
        } catch (RuntimeException failure) {
            outcome = "failed";
            metrics.counter("sadafm.messaging.outbox.failures", "stage", stage).increment();
            log.warn("Messaging outbox delivery deferred (stage={}, failure={}, rootCause={}, sqlState={})",
                    stage, failure.getClass().getSimpleName(), rootCauseName(failure), sqlState(failure));
            throw failure;
        } finally {
            timer.stop(metrics.timer("sadafm.messaging.outbox.stage", "stage", stage, "outcome", outcome));
        }
    }

    private static String rootCauseName(Throwable error) {
        for (int depth = 0; error.getCause() != null && depth < 16; depth++) error = error.getCause();
        return error.getClass().getSimpleName();
    }

    static String sqlState(Throwable failure) {
        // Exception messages and stack traces can contain connection endpoints and persisted data.
        for (int depth = 0; failure != null && depth < 16; depth++, failure = failure.getCause()) {
            if (failure instanceof SQLException sql) {
                for (int chain = 0; sql != null && chain < 8; chain++, sql = sql.getNextException()) {
                    String state = sql.getSQLState();
                    if (state != null && state.matches("[0-9A-Z]{5}")) return state;
                }
            }
        }
        return "none";
    }

    @FunctionalInterface
    interface DelayedExecutor {
        void execute(Duration delay, Runnable task);
    }

    interface Operations {
        List<Pending> pending();
        void publish(List<Pending> events);
        void acknowledge(List<Pending> events);
    }

    @Scheduled(fixedDelay = "1h")
    void removeOldPublications() {
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    DELETE FROM user_service.messaging_event_outbox event
                    USING (SELECT user_id, revision FROM user_service.messaging_event_outbox
                           WHERE published_at < CURRENT_TIMESTAMP - INTERVAL '24 hours'
                           ORDER BY published_at LIMIT 10000) expired
                    WHERE event.user_id = expired.user_id AND event.revision = expired.revision
                    """)) {
                return statement.executeUpdate();
            }
        });
    }

    record Pending(UUID userId, long revision, boolean invalidateHistory, @Nullable UUID conversationId) {}

    private record DurableOperations(JdbcOperations jdbc, MessagingRedisSignals signals) implements Operations {
        @Override
        public void publish(List<Pending> events) {
            signals.publishRevisions(events);
        }

        @Override
        public void acknowledge(List<Pending> events) {
            // Only the number of placeholders varies; keys are always JDBC parameters.
            var keys = String.join(", ", Collections.nCopies(events.size(), "(?, ?)"));
            jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement("""
                        UPDATE user_service.messaging_event_outbox SET published_at = CURRENT_TIMESTAMP
                        WHERE published_at IS NULL AND (user_id, revision) IN (%s)
                        """.formatted(keys))) {
                    int parameter = 1;
                    for (var event : events) {
                        statement.setObject(parameter++, event.userId());
                        statement.setLong(parameter++, event.revision());
                    }
                    return statement.executeUpdate();
                }
            });
        }

        @Override
        public List<Pending> pending() {
            return jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement("""
                        SELECT user_id, revision, kind IN ('MESSAGE_CHANGED', 'RESTRICTION_CHANGED'),
                               CASE WHEN kind = 'MESSAGE_CREATED' THEN conversation_id END
                        FROM user_service.messaging_event_outbox
                        WHERE published_at IS NULL ORDER BY created_at, user_id, revision LIMIT %d
                        """.formatted(BATCH_SIZE))) {
                    try (var rows = statement.executeQuery()) {
                        var events = new ArrayList<Pending>();
                        while (rows.next()) {
                            events.add(new Pending(rows.getObject(1, UUID.class), rows.getLong(2), rows.getBoolean(3),
                                    rows.getObject(4, UUID.class)));
                        }
                        return events;
                    }
                }
            });
        }
    }
}

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@Slf4j
class MessagingNoticePublisher {
    private static final String CLAIM = """
            WITH next_job AS (
                SELECT message_id FROM user_service.messaging_interruption_outbox
                 WHERE finished_at IS NULL AND (claimed_until IS NULL OR claimed_until < CURRENT_TIMESTAMP)
                   AND created_at > CURRENT_TIMESTAMP - INTERVAL '2 minutes'
                 ORDER BY created_at, message_id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE user_service.messaging_interruption_outbox j
               SET claim_id = ?, claimed_until = CURRENT_TIMESTAMP + INTERVAL '30 seconds'
              FROM next_job WHERE j.message_id = next_job.message_id
             RETURNING j.message_id, j.user_id, j.kind,
                       j.created_at <= CURRENT_TIMESTAMP - INTERVAL '2 seconds' AS push_ready,
                       (EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - j.created_at)) * 1000)::bigint AS age_ms
            """;

    private final JdbcOperations jdbc;
    private final MessagingActivity activity;
    private final MessagingNoticeEligibility eligibility;
    private final MessagingRedisSignals signals;
    private final MessagingPushDispatcher push;
    private final TaskScheduler scheduler;
    private final MeterRegistry metrics;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean pending = new AtomicBoolean();
    private final AtomicBoolean graceScheduled = new AtomicBoolean();
    private final ExecutorService executor;

    MessagingNoticePublisher(JdbcOperations jdbc, MessagingActivity activity, MessagingNoticeEligibility eligibility,
                            MessagingRedisSignals signals, MessagingPushDispatcher push, TaskScheduler scheduler,
                            MeterRegistry metrics, @Named(TaskExecutors.VIRTUAL) ExecutorService executor) {
        this.jdbc = jdbc;
        this.activity = activity;
        this.eligibility = eligibility;
        this.signals = signals;
        this.push = push;
        this.scheduler = scheduler;
        this.metrics = metrics;
        this.executor = executor;
    }

    @TransactionalEventListener(TransactionalEventListener.TransactionPhase.AFTER_COMMIT)
    void wake(MessagingNoticeOutboxWake ignored) {
        scheduleDrain();
    }

    @Scheduled(fixedDelay = "${sadafm.messaging.notice.recovery-interval:15s}")
    void scheduleDrain() {
        pending.set(true);
        if (!running.compareAndSet(false, true)) return;
        try {
            // The committing request may still carry its JDBC context. The worker owns its own.
            executor.execute(PropagatedContext.empty().wrap(this::runDrain));
        } catch (RejectedExecutionException shuttingDown) {
            running.set(false);
        }
    }

    private void runDrain() {
        try {
            pending.set(false);
            drain();
        } catch (RuntimeException failure) {
            log.warn("Private message notice worker deferred ({})", failure.getClass().getSimpleName());
        } finally {
            running.set(false);
            if (pending.get()) scheduleDrain();
        }
    }

    private void drain() {
        for (int i = 0; i < 32; i++) {
            var job = claim();
            if (job.isEmpty()) return;
            try {
                deliver(job.get());
            } catch (RuntimeException failure) {
                // A failed preflight claim is retried once the short lease expires, within the freshness window.
                log.warn("Private message notice deferred ({})", failure.getClass().getSimpleName());
            }
        }
        pending.set(true);
    }

    private void deliver(Job job) {
        var candidate = eligibility.eligible(job.userId(), job.messageId(), job.kind());
        if (candidate.isEmpty()) {
            if (finish(job)) recordDecision(job, "ineligible");
            return;
        }
        var notice = candidate.get();
        var attention = activity.attention(job.userId(), notice.conversationId());

        if (!attention.foreground() && !job.pushReady()) {
            postponeForPushGrace(job);
            return;
        }

        // Commit the attempt BEFORE interruption: avoid duplicate external sends after an ambiguous crash/timeout.
        // If a worker dies after committing, the normal sync/inbox still delivers the message, but not the cue.
        if (!finish(job)) return;
        if (attention.alreadyCovered()) {
            recordDecision(job, "already_covered");
            return;
        }
        if (attention.foreground()) {
            recordDecision(job, "foreground_attempt");
            signals.publishNotice(job.userId(), attention.voiceActive() ? notice.withoutSound() : notice);
        } else {
            recordDecision(job, "background_attempt");
            var pushNotice = new MessagingPushNotice(notice.id(), job.userId(), notice.conversationId(),
                    MessagingPushNotice.Kind.valueOf(notice.kind().name()));
            push.sendMessagingNotice(pushNotice, () ->
                    eligibility.eligible(job.userId(), job.messageId(), job.kind()).isPresent()
                    && !activity.attention(job.userId(), notice.conversationId()).foreground());
        }
    }

    private void recordDecision(Job job, String result) {
        metrics.counter("sadafm.messaging.notice.decisions", "result", result).increment();
        metrics.timer("sadafm.messaging.notice.queue_delay", "result", result)
                .record(Duration.ofMillis(Math.max(0, job.ageMs())));
    }

    private void postponeForPushGrace(Job job) {
        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    UPDATE user_service.messaging_interruption_outbox
                       SET claimed_until = created_at + INTERVAL '2 seconds'
                     WHERE message_id = ? AND claim_id = ? AND finished_at IS NULL
                    """)) {
                stmt.setObject(1, job.messageId());
                stmt.setObject(2, job.claimId());
                return stmt.executeUpdate();
            }
        });
        if (graceScheduled.compareAndSet(false, true)) {
            try {
                scheduler.schedule(Duration.ofSeconds(2), (Runnable) () -> {
                    graceScheduled.set(false);
                    scheduleDrain();
                });
            } catch (RejectedExecutionException shuttingDown) {
                graceScheduled.set(false);
            }
        }
    }

    @Scheduled(fixedDelay = "1h")
    void retain() {
        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    DELETE FROM user_service.messaging_interruption_outbox
                    WHERE message_id IN (
                        SELECT message_id FROM user_service.messaging_interruption_outbox
                        WHERE created_at < CURRENT_TIMESTAMP - INTERVAL '24 hours'
                        ORDER BY created_at LIMIT 10000
                    )
                    """)) {
                return stmt.executeUpdate();
            }
        });
    }

    private Optional<Job> claim() {
        UUID claimId = UUID.randomUUID();
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement(CLAIM)) {
                stmt.setObject(1, claimId);
                try (var rows = stmt.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    return Optional.of(new Job(rows.getObject(1, UUID.class), rows.getObject(2, UUID.class),
                            MessagingNotice.Kind.valueOf(rows.getString(3)), claimId, rows.getBoolean(4), rows.getLong(5)));
                }
            }
        });
    }

    private boolean finish(Job job) {
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    UPDATE user_service.messaging_interruption_outbox SET finished_at = CURRENT_TIMESTAMP
                     WHERE message_id = ? AND claim_id = ? AND finished_at IS NULL
                    """)) {
                stmt.setObject(1, job.messageId());
                stmt.setObject(2, job.claimId());
                return stmt.executeUpdate() == 1;
            }
        });
    }

    private record Job(UUID messageId, UUID userId, MessagingNotice.Kind kind, UUID claimId, boolean pushReady, long ageMs) {}
}

record MessagingOutboxWake() {}

record MessagingNoticeOutboxWake() {}
