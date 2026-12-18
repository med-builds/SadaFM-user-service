package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.config.DmConfig;
import com.sadafm.userservice.dm.domain.ConversationState;
import com.sadafm.userservice.dm.domain.DeleteScope;
import com.sadafm.userservice.dm.domain.DmConversationRow;
import com.sadafm.userservice.dm.domain.DmMessageEntity;
import com.sadafm.userservice.dm.domain.InboxRow;
import com.sadafm.userservice.dm.domain.InboxTab;
import com.sadafm.userservice.dm.domain.PageDirection;
import com.sadafm.userservice.dm.domain.MessageKind;
import com.sadafm.userservice.dm.dto.ConversationSummary;
import com.sadafm.userservice.dm.dto.CursorSlice;
import com.sadafm.userservice.dm.dto.DmStreamEvent;
import com.sadafm.userservice.dm.dto.EditMessageRequest;
import com.sadafm.userservice.dm.dto.MessageResponse;
import com.sadafm.userservice.dm.dto.MessageContextResponse;
import com.sadafm.userservice.dm.dto.ReactionEntry;
import com.sadafm.userservice.dm.dto.ReplyPreview;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.dm.dto.ReadReceiptRequest;
import com.sadafm.userservice.dm.dto.ReportMessageRequest;
import com.sadafm.userservice.dm.dto.RoomInvitation;
import com.sadafm.userservice.dm.dto.RoomInvitationRequest;
import com.sadafm.userservice.dm.dto.ThreadChangesResponse;
import com.sadafm.userservice.dm.dto.ThreadChange;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.dm.dto.SendMessageRequest;
import com.sadafm.userservice.dm.dto.UnreadCountResponse;
import com.sadafm.userservice.dm.dto.VoicePlaybackGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadRequest;
import com.sadafm.userservice.dm.repository.DmRedisStore;
import com.sadafm.userservice.dm.repository.DmRepository;
import com.sadafm.userservice.dm.service.DmService;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.social.service.SocialRelationships;
import com.sadafm.userservice.social.service.SocialPairGuard;

import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import io.micronaut.transaction.TransactionOperations;
import io.micronaut.transaction.support.TransactionSynchronization;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import java.sql.Connection;
import java.time.temporal.ChronoUnit;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Objects;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Singleton
class DmServiceImpl implements DmService {

    private static final Logger LOG = LoggerFactory.getLogger(DmServiceImpl.class);

    private final DmRepository repo;
    private final DmRedisStore redis;
    private final DmVoiceNoteHandler voiceNotes;
    private final DmMessagePresenter presenter;
    private final DmConfig config;
    private final TransactionOperations<Connection> transactions;
    private final SocialPairGuard pairGuard;
    private final SocialRelationships relationships;
    private final UserPreferencesQueryPort preferences;
    private final NotificationFanoutPort fanout;
    private final ProfileDirectory profiles;

    DmServiceImpl(
        DmRepository repo,
        DmRedisStore redis,
        DmVoiceNoteHandler voiceNotes,
        DmMessagePresenter presenter,
        DmConfig config,
        TransactionOperations<Connection> transactions,
        SocialPairGuard pairGuard,
        SocialRelationships relationships,
        UserPreferencesQueryPort preferences,
        NotificationFanoutPort fanout,
        ProfileDirectory profiles
    ) {
        this.repo = repo;
        this.redis = redis;
        this.voiceNotes = voiceNotes;
        this.presenter = presenter;
        this.config = config;
        this.transactions = transactions;
        this.pairGuard = pairGuard;
        this.relationships = relationships;
        this.preferences = preferences;
        this.fanout = fanout;
        this.profiles = profiles;
    }

    @Override
    public ConversationSummary getOrCreateConversation(UUID actorId, UUID peerId) {
        if (actorId.equals(peerId)) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Cannot message yourself");
        }
        Map<UUID, Boolean> statuses = profiles.activeStatuses(List.of(actorId, peerId));
        if (!Boolean.TRUE.equals(statuses.get(actorId))) {
            throw ProblemType.USER_NOT_FOUND.because("You have no profile yet: create it first");
        }
        if (!Boolean.TRUE.equals(statuses.get(peerId))) {
            throw ProblemType.USER_NOT_FOUND.because("User " + peerId + " does not exist");
        }
        assertCanMessage(actorId, peerId);

        boolean actorFirst = actorId.toString().compareTo(peerId.toString()) < 0;
        UUID low = actorFirst ? actorId : peerId;
        UUID high = actorFirst ? peerId : actorId;

        // Enforce Redis cold-thread admission outside the database transaction so Hikari connections are never held across Redis I/O.
        var preflight = repo.findConversationByPair(low, high);
        Instant preflightNow = Instant.now();
        boolean needsColdThreadQuota = preflight.isEmpty();
        if (preflight.isPresent()) {
            DmConversationRow existingRow = preflight.get();
            ConversationState existingState = requestState(existingRow);
            if (existingState == ConversationState.DECLINED && existingRow.declinedUntil() != null
                    && existingRow.declinedUntil().isAfter(preflightNow)) {
                throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
            }
            needsColdThreadQuota = existingState == ConversationState.DECLINED || existingState == ConversationState.EXPIRED;
        }
        if (needsColdThreadQuota) {
            redis.enforceColdThreadLimit(actorId);
        }

        return transactions.executeWrite(status -> {
            pairGuard.lockWithinTransaction(actorId, peerId);
            assertCanMessage(actorId, peerId);
            var existing = repo.findConversationByPair(low, high);
            if (existing.isEmpty()) {
                String initialState = relationships.existsFollow(peerId, actorId) ? "ACTIVE" : "PENDING_REQUEST";
                Instant now = Instant.now();
                repo.insertConversationIfAbsent(UUID.randomUUID(), low, high, initialState, actorId, now,
                    "PENDING_REQUEST".equals(initialState) ? now.plus(config.requestLifetime()) : null);
                existing = repo.findConversationByPair(low, high);
            }

            DmConversationRow row = existing.orElseThrow();
            ConversationState previous = requestState(row);
            Instant now = Instant.now();
            if (previous == ConversationState.DECLINED && row.declinedUntil() != null
                    && row.declinedUntil().isAfter(now)) {
                throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
            }
            if (previous == ConversationState.DECLINED || previous == ConversationState.EXPIRED) {
                boolean active = relationships.existsFollow(peerId, actorId);
                if (repo.reopenRequest(row.id(), actorId, active ? "ACTIVE" : "PENDING_REQUEST",
                        active ? null : now.plus(config.requestLifetime()), now) == 1) {
                    repo.unarchiveMembers(row.id(), now);
                }
                row = repo.findConversationByPair(low, high).orElseThrow();
            }
            repo.ensureMember(row.id(), actorId);
            repo.ensureMember(row.id(), peerId);
            ConversationState state = requestState(row);
            boolean incoming = state == ConversationState.PENDING_REQUEST && !row.requestedById().equals(actorId);
            return new ConversationSummary(
                row.id(), peerId, state, incoming,
                row.lastMessageKind(), row.lastMessagePreview(), row.lastMessageAt(),
                false, null, false, 0L, null, row.requestExpiresAt()
            );
        });
    }

    @Override
    public CursorSlice<ConversationSummary> listConversations(
        UUID userId, InboxTab tab, String cursor, int size
    ) {
        int clamped = Math.max(1, Math.min(size, 50));
        DmCursorCodec.CursorPair pair = DmCursorCodec.decode(cursor);
        List<InboxRow> rows = repo.findInboxSlice(userId, tab.name(), pair.createdAt(), pair.id(), clamped + 1);
        boolean hasMore = rows.size() > clamped;
        List<InboxRow> slice = hasMore ? rows.subList(0, clamped) : rows;
        Instant now = Instant.now();

        List<ConversationSummary> items = slice.stream().map(row -> presenter.summarize(row, userId, now)).toList();

        String nextCursor = hasMore ? DmCursorCodec.encode(slice.getLast().lastMessageAt(), slice.getLast().id()) : null;
        return new CursorSlice<>(items, hasMore, nextCursor);
    }

    @Override
    public ConversationSummary getConversation(UUID userId, UUID conversationId) {
        var row = repo.findConversationSummary(userId, conversationId)
            .orElseThrow(() -> new HttpStatusException(HttpStatus.NOT_FOUND, "Conversation not found"));
        return presenter.summarize(row, userId, Instant.now());
    }

    @Override
    public UnreadCountResponse getUnreadCount(UUID userId) {
        return new UnreadCountResponse(repo.countUnreadConversations(userId));
    }

    @Transactional
    @Override
    public void acceptRequest(UUID userId, UUID conversationId) {
        resolveRequest(userId, conversationId, ConversationState.ACTIVE, "DM_REQUEST_ACCEPTED");
    }

    @Transactional
    @Override
    public void declineRequest(UUID userId, UUID conversationId) {
        resolveRequest(userId, conversationId, ConversationState.DECLINED, "DM_REQUEST_DECLINED");
    }

    private void resolveRequest(UUID userId, UUID conversationId, ConversationState state, String eventType) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        UUID peer = conv.peerOf(userId);
        if (conv.requestedById().equals(userId)) {
            throw new HttpStatusException(HttpStatus.FORBIDDEN, "Only the recipient can resolve a request");
        }
        pairGuard.lockWithinTransaction(userId, peer);
        if (state == ConversationState.ACTIVE && relationships.blockedBetween(userId, peer)) {
            throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
        }
        boolean declining = state == ConversationState.DECLINED;
        Instant now = Instant.now();
        if (repo.resolveRequest(conversationId, userId, state.name(), declining ? now.plus(config.declineCooldown()) : null) == 1) {
            if (declining) repo.updateArchive(conversationId, userId, now);
            long sequence = repo.recordChange(conversationId, eventType, null, declining ? userId : null);
            var event = DmStreamEvent.change(eventType, conversationId, userId, null, null, null, sequence);
            emitAfterCommit(userId, eventType, event);
            if (!declining) emitAfterCommit(peer, eventType, event);
            return;
        }
        if (requestState(requireParticipant(conversationId, userId)) != state) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Message request is unavailable");
        }
    }

    @Override
    public CursorSlice<MessageResponse> listMessages(
        UUID userId, UUID conversationId, String cursor, int size, PageDirection direction
    ) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        int clamped = Math.max(1, Math.min(size, 50));
        DmCursorCodec.CursorPair pair = DmCursorCodec.decode(cursor);
        if (direction == PageDirection.NEWER && pair.createdAt() == null) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Cursor required for newer messages");
        }
        List<DmMessageEntity> rows = direction == PageDirection.NEWER
            ? repo.findNewerMessages(conversationId, userId, pair.createdAt(), pair.id(), clamped + 1)
            : repo.findMessagesSlice(conversationId, userId, pair.createdAt(), pair.id(), clamped + 1);
        boolean hasMore = rows.size() > clamped;
        List<DmMessageEntity> slice = hasMore ? rows.subList(0, clamped) : rows;
        List<MessageResponse> items = presenter.responses(slice, userId, conv);
        String nextCursor = hasMore ? DmCursorCodec.encode(slice.getLast().createdAt(), slice.getLast().id()) : null;
        // Read the watermark before the latest page: racing writes remain eligible for live/catch-up.
        return new CursorSlice<>(items, hasMore, nextCursor,
            direction == PageDirection.OLDER && pair.createdAt() == null ? conv.lastChangeSequence() : null);
    }

    @Override
    public ThreadChangesResponse threadChanges(UUID userId, UUID conversationId, long afterSequence, int size) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        long head = conv.lastChangeSequence();
        if (afterSequence < 0 || afterSequence > head) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Invalid change cursor");
        }
        if (afterSequence == head) return new ThreadChangesResponse(List.of(), head, false, false);
        long first = repo.firstRetainedChange(conversationId);
        if (first == 0 || afterSequence < first - 1) {
            return new ThreadChangesResponse(List.of(), head, false, true);
        }
        int limit = Math.max(1, Math.min(size, 100));
        var rows = repo.listChanges(conversationId, userId, afterSequence, head, limit + 1);
        boolean hasMore = rows.size() > limit;
        var page = hasMore ? rows.subList(0, limit) : rows;
        var ids = page.stream().map(ThreadChange::messageId).filter(Objects::nonNull).distinct().toList();
        var updates = ids.isEmpty() ? List.<MessageResponse>of()
            : presenter.responses(repo.findVisibleUpdates(conversationId, userId, ids), userId, conv);
        return new ThreadChangesResponse(page, hasMore ? page.getLast().sequence() : head, hasMore, false, updates);
    }

    @Override
    public MessageContextResponse messageContext(UUID userId, UUID conversationId, UUID messageId, int limitPerSide) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        int limit = Math.max(1, Math.min(limitPerSide, 15));
        var neighbors = repo.findMessageContext(conversationId, userId, messageId, limit + 1);
        if (neighbors.isEmpty()) throw messageUnavailable();
        int anchorIndex = 0;
        while (!neighbors.get(anchorIndex).id().equals(messageId)) anchorIndex++;
        var anchor = neighbors.get(anchorIndex);
        var older = new ArrayList<>(neighbors.subList(0, anchorIndex));
        var newer = new ArrayList<>(neighbors.subList(anchorIndex + 1, neighbors.size()));
        boolean hasOlder = older.size() > limit;
        boolean hasNewer = newer.size() > limit;
        if (hasOlder) older.removeFirst();
        if (hasNewer) newer.removeLast();
        var rows = new ArrayList<DmMessageEntity>(older.size() + 1 + newer.size());
        rows.addAll(older);
        rows.add(anchor);
        rows.addAll(newer);
        return new MessageContextResponse(messageId, presenter.responses(rows, userId, conv), hasOlder,
            hasOlder ? DmCursorCodec.encode(rows.getFirst().createdAt(), rows.getFirst().id()) : null,
            hasNewer, hasNewer ? DmCursorCodec.encode(rows.getLast().createdAt(), rows.getLast().id()) : null);
    }

    @Transactional
    @Override
    public List<ReactionEntry> setReaction(UUID userId, UUID conversationId, UUID messageId, @Nullable String emoji) {
        return changeReaction(userId, conversationId, messageId, emoji, false);
    }

    @Transactional
    @Override
    public List<ReactionEntry> toggleReaction(UUID userId, UUID messageId, @Nullable String emoji) {
        DmMessageEntity message = repo.findById(messageId).orElseThrow(DmServiceImpl::messageUnavailable);
        return changeReaction(userId, message.conversationId(), messageId, emoji, true);
    }

    private List<ReactionEntry> changeReaction(UUID userId, UUID conversationId, UUID messageId,
                                                @Nullable String emoji, boolean toggle) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        UUID peer = conv.peerOf(userId);
        pairGuard.lockWithinTransaction(userId, peer);
        if (relationships.blockedBetween(userId, peer) ||
            requestState(requireParticipant(conversationId, userId)) != ConversationState.ACTIVE) {
            throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
        }
        DmMessageEntity target = repo.lockMessageForReaction(conversationId, userId, messageId)
            .orElseThrow(DmServiceImpl::messageUnavailable);
        if (target.deletedAt() != null) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Cannot react to a deleted message");
        }
        boolean low = conv.userLowId().equals(userId);
        String previous = low ? target.reactionLow() : target.reactionHigh();
        String next = toggle && Objects.equals(previous, emoji) ? null : emoji;
        List<ReactionEntry> reactions = presenter.reactions(conv, low ? next : target.reactionLow(), low ? target.reactionHigh() : next);
        if (repo.updateReaction(messageId, low, next) == 1) {
            String type = "DM_REACTION_UPDATED";
            long sequence = repo.recordChange(conversationId, type, messageId, null);
            var event = DmStreamEvent.change(type, conversationId, userId, null, messageId, reactions, sequence);
            if (!hiddenFor(target, peer)) emitAfterCommit(peer, type, event);
            emitAfterCommit(userId, type, event);
        }
        return reactions;
    }

    @Override
    public VoiceUploadGrant requestVoiceUpload(UUID userId, UUID conversationId, VoiceUploadRequest req) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        assertCanMessage(userId, conv.peerOf(userId));
        if (requestState(conv) == ConversationState.PENDING_REQUEST) throw pendingLimit();
        if (requestState(conv) != ConversationState.ACTIVE) {
            throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
        }
        return voiceNotes.presignUpload(userId, conversationId, req);
    }

    @Override
    public VoicePlaybackGrant requestVoicePlayback(UUID userId, UUID messageId) {
        DmMessageEntity msg = repo.findById(messageId)
            .orElseThrow(() -> new HttpStatusException(HttpStatus.NOT_FOUND, "Message not found"));
        requireParticipant(msg.conversationId(), userId);
        if (msg.deletedAt() != null || msg.mediaObjectKey() == null || hiddenFor(msg, userId)) {
            throw new HttpStatusException(HttpStatus.GONE, "Voice note unavailable");
        }
        return voiceNotes.presignPlayback(messageId, msg);
    }

    @Override
    public MessageResponse sendMessage(UUID senderId, UUID conversationId, SendMessageRequest req) {
        if (req.kind() == MessageKind.ROOM_INVITE) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Use the room invitation flow");
        }
        String payloadHash = presenter.hashPayload(req);
        var existing = repo.findBySenderAndClientMsgId(senderId, req.clientMsgId());
        if (existing.isPresent()) return replay(existing.get(), conversationId, req, payloadHash);

        DmConversationRow conv = requireParticipant(conversationId, senderId);
        UUID recipientId = conv.peerOf(senderId);
        assertCanMessage(senderId, recipientId);
        if (requestState(conv) == ConversationState.PENDING_REQUEST && conv.lastMessageId() != null) {
            // Preflight could have raced the first insert in the thread.
            var retry = repo.findBySenderAndClientMsgId(senderId, req.clientMsgId());
            if (retry.isPresent()) return replay(retry.get(), conversationId, req, payloadHash);
        }
        checkSendState(conv, senderId, req);
        redis.enforceMessageLimits(senderId);

        String body = null;
        String correctedBody = null;
        String mediaUrl = null;
        String mediaObjectKey = null;
        Integer durationMs = null;
        String waveformJson = null;

        switch (req.kind()) {
            case ROOM_INVITE -> throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Use the room invitation flow");
            case TEXT -> {
                body = DmTextSanitizer.cleanText(req.body(), 1000);
                if (body == null) throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Empty message");
            }
            case CORRECTION -> {
                // The original of a linked correction is only its viewer-scoped reply.
                if (req.replyToMessageId() == null) body = DmTextSanitizer.cleanText(req.body(), 300);
                correctedBody = DmTextSanitizer.cleanText(req.correctedBody(), 300);
                if (correctedBody == null || (req.replyToMessageId() == null && body == null)) {
                    throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Correction requires original and corrected text");
                }
            }
            case GIF -> mediaUrl = DmTextSanitizer.validateKlipyUrl(req.mediaUrl(), config.klipyCdnHosts());
            case VOICE_NOTE -> {
                var validated = voiceNotes.validateMessagePayload(conversationId, senderId, req);
                mediaObjectKey = validated.objectKey();
                durationMs = validated.durationMs();
                waveformJson = validated.waveformJson();
            }
        }

        // Validation and Redis admission above do not hold a database connection.
        var prepared = new DmMessageEntity(UUID.randomUUID(), conversationId, senderId, req.clientMsgId(),
            req.kind().name(), body, correctedBody, mediaUrl, mediaObjectKey, durationMs, req.voiceCodec(),
            waveformJson, new UUID[0], null, null, null, req.replyToMessageId(), null, payloadHash, null, null);
        String preview = DmTextSanitizer.preview(req.kind(), prepared.body(), prepared.voiceDurationMs());
        CommittedSend committed = transactions.executeWrite(status -> {
            pairGuard.lockWithinTransaction(senderId, recipientId);
            DmConversationRow current = requireParticipant(conversationId, senderId);
            // A block or preference change may have happened after preflight.
            assertCanMessage(senderId, recipientId);
            if (requestState(current) == ConversationState.PENDING_REQUEST && current.lastMessageId() != null) {
                var retry = repo.findBySenderAndClientMsgId(senderId, req.clientMsgId());
                if (retry.isPresent()) {
                    return new CommittedSend(replay(retry.get(), conversationId, req, payloadHash), null, 0, null, null);
                }
            }
            checkSendState(current, senderId, req);
            DmMessageEntity parent = req.replyToMessageId() == null ? null : repo.lockVisibleMessage(conversationId,
                senderId, req.replyToMessageId())
                .orElseThrow(() -> new HttpStatusException(HttpStatus.BAD_REQUEST, "Invalid reply target"));
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            int inserted = repo.insertMessage(prepared.id(), conversationId, senderId, req.clientMsgId(),
                prepared.kind(), prepared.body(), prepared.correctedBody(), prepared.mediaUrl(), prepared.mediaObjectKey(),
                prepared.voiceDurationMs(), prepared.voiceCodec(), prepared.voiceWaveformJson(), now, prepared.replyToMessageId(), null, payloadHash);
            if (inserted == 0) {
                var existingMessage = repo.findBySenderAndClientMsgId(senderId, req.clientMsgId()).orElseThrow();
                return new CommittedSend(replay(existingMessage, conversationId, req, payloadHash), null, 0, null, null);
            }
            boolean pending = ConversationState.PENDING_REQUEST.name().equals(current.state());
            if (pending && repo.reservePendingMessage(conversationId, config.maxPendingRequestMessages()) != 1) {
                throw pendingLimit();
            }
            var persisted = new DmMessageEntity(prepared.id(), conversationId, senderId, prepared.clientMsgId(),
                prepared.kind(), prepared.body(), prepared.correctedBody(), prepared.mediaUrl(), prepared.mediaObjectKey(),
                prepared.voiceDurationMs(), prepared.voiceCodec(), prepared.voiceWaveformJson(), prepared.hiddenForUserIds(),
                null, null, now, prepared.replyToMessageId(), null, payloadHash, null, null);
            repo.updateConversationPreview(conversationId, persisted.id(), prepared.kind(), preview, now);
            var delivery = repo.recordMemberMessageSent(conversationId, senderId, now, !pending);
            long sequence = repo.recordChange(conversationId, "DM_MESSAGE_CREATED", persisted.id(), null);
            // Ordinal zero was read under the pair lock. Only the first committed request
            // message is eligible, even if it was seen online or suppressed by preferences.
            DmPushKind pushKind = pending
                ? (current.pendingMessageCount() == 0 ? DmPushKind.REQUEST : null)
                : DmPushKind.MESSAGE;
            ReplyPreview senderQuote = parent == null ? null : presenter.quote(parent);
            ReplyPreview recipientQuote = parent == null || !hiddenFor(parent, recipientId)
                ? senderQuote : new ReplyPreview(parent.id(), parent.senderId(), null, null, true);
            var response = presenter.toResponse(persisted, senderQuote, List.of());
            var recipientResponse = recipientQuote == senderQuote ? response : presenter.toResponse(persisted, recipientQuote, List.of());
            return new CommittedSend(response, recipientResponse, sequence, delivery, pushKind);
        });
        if (committed.recipientResponse() != null) {
            publishCreated(recipientId, senderId, conversationId, committed, preview);
        }
        return committed.response();
    }

    private record CommittedSend(MessageResponse response, @Nullable MessageResponse recipientResponse,
                                     long sequence, @Nullable DmRepository.MemberDelivery delivery,
                                     @Nullable DmPushKind pushKind) {}

    private MessageResponse replay(DmMessageEntity existing, UUID conversationId, SendMessageRequest req, String payloadHash) {
        if (!existing.conversationId().equals(conversationId)
                || !existing.kind().equals(req.kind().name())
                || (existing.clientPayloadHash() == null
                    ? !Objects.equals(existing.replyToMessageId(), req.replyToMessageId())
                    : !existing.clientPayloadHash().equals(payloadHash))) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Client message ID was already used");
        }
        if (hiddenFor(existing, existing.senderId())) throw messageUnavailable();
        return presenter.responses(List.of(existing), existing.senderId(),
            requireParticipant(conversationId, existing.senderId())).getFirst();
    }

    private void publishCreated(UUID recipientId, UUID senderId, UUID conversationId, CommittedSend committed,
                                String previewText) {
        final String type = "DM_MESSAGE_CREATED";
        MessageResponse own = committed.response();
        sendLive(senderId, type,
            DmStreamEvent.change(type, conversationId, senderId, own, own.id(), null, committed.sequence()));
        MessageResponse response = Objects.requireNonNull(committed.recipientResponse());
        var delivery = Objects.requireNonNull(committed.delivery());
        var kind = committed.pushKind();
        sendLive(recipientId, type,
            new DmStreamEvent(type, conversationId, senderId, response, response.id(), null, null,
                null, kind == null || kind == DmPushKind.REQUEST, delivery.muted(), delivery.archived(), committed.sequence()));
        try {
            if (kind == null || fanout.isOnline(recipientId) || delivery.muted()) return;
            var preference = preferences.pushDelivery(recipientId, kind);
            if (preference == PushDelivery.OFF
                || (kind != DmPushKind.REQUEST && !redis.tryAcquirePushCooldown(senderId, recipientId))) return;

            DmPushPreview preview = null;
            if (preference == PushDelivery.PREVIEW) {
                var senders = profiles.getSummaries(List.of(senderId));
                if (!senders.isEmpty()) {
                    String name = DmTextSanitizer.cleanText(senders.getFirst().displayName(), 80);
                    String body = DmTextSanitizer.cleanText(previewText, 120);
                    if (name != null && body != null) preview = new DmPushPreview(name, body);
                }
            }
            fanout.sendPush(new DmPush(recipientId, conversationId, kind, preview));
        } catch (RuntimeException ex) {
            // The message is committed even if a best-effort delivery channel fails.
            LOG.warn("Could not deliver direct message notification", ex);
        }
    }

    private static ConversationState requestState(DmConversationRow row) {
        var state = ConversationState.valueOf(row.state());
        return state == ConversationState.PENDING_REQUEST && !row.requestExpiresAt().isAfter(Instant.now())
            ? ConversationState.EXPIRED : state;
    }

    private void checkSendState(DmConversationRow row, UUID sender, SendMessageRequest req) {
        switch (requestState(row)) {
            case ACTIVE -> { }
            case PENDING_REQUEST -> {
                if (!row.requestedById().equals(sender) || row.pendingMessageCount() >= config.maxPendingRequestMessages()
                    || req.kind() == MessageKind.VOICE_NOTE) {
                    throw pendingLimit();
                }
            }
            case DECLINED, EXPIRED -> throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
        }
    }

    private static HttpStatusException pendingLimit() {
        return new HttpStatusException(HttpStatus.FORBIDDEN, "REQUEST_PENDING_LIMIT");
    }

    private static boolean hiddenFor(DmMessageEntity row, UUID userId) {
        return List.of(row.hiddenForUserIds()).contains(userId);
    }

    private static HttpStatusException messageUnavailable() {
        return new HttpStatusException(HttpStatus.NOT_FOUND, "Message not found");
    }

    @Override
    public void sendInvitation(RoomInvitationRequest request) {
        UUID sender = request.senderId();
        UUID recipient = request.targetUserId();
        UUID conversationId = request.conversationId();
        String title = DmTextSanitizer.cleanText(request.invitation().title(), 80);
        if (title == null) throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Room title is required");
        var invite = new RoomInvitation(request.invitation().roomId(), title, request.invitation().targetLanguage());
        String json = presenter.serializeJson(invite, "room invitation");
        validateInvitationThread(requireParticipant(conversationId, sender), sender, recipient);
        var retry = repo.findBySenderAndClientMsgId(sender, request.clientMessageId());
        if (retry.isPresent()) {
            checkInvitationReplay(retry.get(), conversationId, json);
            return;
        }
        redis.enforceMessageLimits(sender);

        String preview = DmTextSanitizer.preview(MessageKind.ROOM_INVITE, "Room invitation: " + title, null);
        CommittedSend committed = transactions.executeWrite(status -> {
            pairGuard.lockWithinTransaction(sender, recipient);
            validateInvitationThread(requireParticipant(conversationId, sender), sender, recipient);
            var active = profiles.activeStatusesFromDatabase(List.of(sender, recipient));
            if (!Boolean.TRUE.equals(active.get(sender)) || !Boolean.TRUE.equals(active.get(recipient))) {
                throw new HttpStatusException(HttpStatus.NOT_FOUND, "Conversation not found");
            }
            if (!preferences.allowsRoomInvitation(recipient, sender, true)) return null;
            var existing = repo.findBySenderAndClientMsgId(sender, request.clientMessageId());
            if (existing.isPresent()) {
                checkInvitationReplay(existing.get(), conversationId, json);
                return null;
            }
            if (repo.claimRoomInvitation(recipient, invite.roomId()) == 0) {
                throw ProblemType.ROOM_INVITATION_ALREADY_SENT.because("An invitation already exists for this room");
            }
            UUID id = UUID.randomUUID();
            Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
            if (repo.insertMessage(id, conversationId, sender, request.clientMessageId(), MessageKind.ROOM_INVITE.name(),
                preview, null, null, null, null, null, null, now, null, json, null) != 1) {
                // The claim must roll back when a conflicting request wins.
                throw new HttpStatusException(HttpStatus.CONFLICT, "Client message ID was already used");
            }
            var persisted = new DmMessageEntity(id, conversationId, sender, request.clientMessageId(), MessageKind.ROOM_INVITE.name(),
                preview, null, null, null, null, null, null, new UUID[0], null, null, now, null, json, null, null, null);
            repo.updateConversationPreview(conversationId, id, persisted.kind(), preview, now);
            var delivery = repo.recordMemberMessageSent(conversationId, sender, now, true);
            long sequence = repo.recordChange(conversationId, "DM_MESSAGE_CREATED", id, null);
            var response = presenter.toResponse(persisted, null, List.of());
            return new CommittedSend(response, response, sequence, delivery, DmPushKind.ROOM_INVITE);
        });
        if (committed != null) publishCreated(recipient, sender, conversationId, committed, preview);
    }

    private void validateInvitationThread(DmConversationRow thread, UUID sender, UUID recipient) {
        if (!thread.peerOf(sender).equals(recipient)) {
            throw new HttpStatusException(HttpStatus.NOT_FOUND, "Conversation not found");
        }
        if (requestState(thread) != ConversationState.ACTIVE) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Invitations require an active conversation");
        }
        assertCanMessage(sender, recipient);
    }

    private static void checkInvitationReplay(DmMessageEntity existing, UUID conversationId, String json) {
        if (!existing.conversationId().equals(conversationId) || !json.equals(existing.roomInvitationJson())) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Client message ID was already used");
        }
    }

    @Transactional
    @Override
    public MessageResponse editMessage(UUID userId, UUID messageId, EditMessageRequest req) {
        DmMessageEntity msg = repo.findById(messageId)
            .orElseThrow(() -> new HttpStatusException(HttpStatus.NOT_FOUND, "Message not found"));
        DmConversationRow conv = requireParticipant(msg.conversationId(), userId);
        if (!msg.senderId().equals(userId)) throw new HttpStatusException(HttpStatus.FORBIDDEN, "Not message author");
        if (hiddenFor(msg, userId)) throw messageUnavailable();
        UUID peer = conv.peerOf(userId);
        if (requestState(conv) != ConversationState.ACTIVE || relationships.blockedBetween(userId, peer)) {
            throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
        }
        if (msg.deletedAt() != null || "GIF".equals(msg.kind()) || "VOICE_NOTE".equals(msg.kind()) || "ROOM_INVITE".equals(msg.kind())) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Message cannot be edited");
        }
        if (msg.createdAt().plus(config.editWindow()).isBefore(Instant.now())) {
            throw new HttpStatusException(HttpStatus.CONFLICT, "Edit window expired");
        }
        if ("TEXT".equals(msg.kind()) && req.correctedBody() != null) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Text messages cannot include a correction");
        }
        boolean linkedCorrection = presenter.linkedCorrection(msg);
        String body = linkedCorrection ? null
            : DmTextSanitizer.cleanText(req.body(), "CORRECTION".equals(msg.kind()) ? 300 : 1000);
        String corrected = "TEXT".equals(msg.kind()) ? null
            : (req.correctedBody() == null ? msg.correctedBody() : DmTextSanitizer.cleanText(req.correctedBody(), 300));
        if (!linkedCorrection && body == null) throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Empty message");
        if (linkedCorrection && corrected == null) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Correction requires corrected text");
        }

        Instant now = Instant.now();
        if (repo.updateMessageBody(messageId, userId, body, corrected, now) != 1) throw messageUnavailable();
        String updatedPreview = DmTextSanitizer.preview(MessageKind.valueOf(msg.kind()), linkedCorrection ? corrected : body, null);
        repo.updateLatestPreview(msg.conversationId(), messageId, updatedPreview);
        String type = "DM_MESSAGE_UPDATED";
        long sequence = repo.recordChange(msg.conversationId(), type, messageId, null);
        DmMessageEntity updated = repo.findById(messageId).orElseThrow();
        MessageResponse response = presenter.responses(List.of(updated), userId, conv).getFirst();

        emitAfterCommit(userId, type,
            DmStreamEvent.change(type, msg.conversationId(), userId, response, messageId, null, sequence));
        if (!hiddenFor(updated, peer)) {
            emitAfterCommit(peer, type, DmStreamEvent.change(type, msg.conversationId(), userId,
                presenter.responses(List.of(updated), peer, conv).getFirst(), messageId, null, sequence));
        }
        return response;
    }

    @Transactional
    @Override
    public void deleteMessage(UUID userId, UUID messageId, DeleteScope scope) {
        DmMessageEntity msg = repo.findById(messageId)
            .orElseThrow(() -> new HttpStatusException(HttpStatus.NOT_FOUND, "Message not found"));
        DmConversationRow conv = requireParticipant(msg.conversationId(), userId);

        if (scope == DeleteScope.SELF) {
            if (repo.hideForUser(messageId, userId) == 1) {
                repo.recomputeMemberUnread(msg.conversationId(), userId);
                String type = "DM_MESSAGE_HIDDEN";
                long sequence = repo.recordChange(msg.conversationId(), type, messageId, userId);
                emitAfterCommit(userId, type,
                    DmStreamEvent.change(type, msg.conversationId(), userId, null, messageId, null, sequence));
            }
            return;
        }
        if (!msg.senderId().equals(userId)) throw new HttpStatusException(HttpStatus.FORBIDDEN, "Not message author");

        Instant now = Instant.now();
        if (repo.tombstoneMessage(messageId, userId, now) != 1) return;
        repo.recomputeMemberUnread(msg.conversationId(), conv.peerOf(userId));
        if (msg.mediaObjectKey() != null && !repo.isMessageReported(messageId)) {
            repo.enqueueMediaCleanup(msg.mediaObjectKey(), "DELETED_BY_SENDER");
        }
        String type = "DM_MESSAGE_DELETED";
        long sequence = repo.recordChange(msg.conversationId(), type, messageId, null);
        var event = DmStreamEvent.change(type, msg.conversationId(), userId, null, messageId, null, sequence);
        emitAfterCommit(userId, type, event);
        emitAfterCommit(conv.peerOf(userId), type, event);
    }

    @Transactional
    @Override
    public void reportMessage(UUID reporterId, UUID messageId, ReportMessageRequest req) {
        DmMessageEntity msg = repo.findById(messageId)
            .orElseThrow(() -> new HttpStatusException(HttpStatus.NOT_FOUND, "Message not found"));
        requireParticipant(msg.conversationId(), reporterId);
        repo.insertReport(UUID.randomUUID(), messageId, reporterId, req.reason(),
            presenter.serializeJson(presenter.toResponse(msg, null, List.of()), "DM report snapshot"));
    }

    @Transactional
    @Override
    public void markRead(UUID userId, UUID conversationId, ReadReceiptRequest req) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        if (repo.advanceReadCursor(conversationId, userId, req.lastReadMessageId()) == 0) return;
        if (!Boolean.TRUE.equals(req.shareReceipt()) || requestState(conv) != ConversationState.ACTIVE) return;

        UUID peerId = conv.peerOf(userId);
        if (preferences.shareReadReceipts(userId, peerId)
            && repo.findById(req.lastReadMessageId()).filter(target -> peerId.equals(target.senderId())).isPresent()) {
            Instant now = Instant.now();
            emitAfterCommit(peerId, "DM_READ",
                new DmStreamEvent("DM_READ", conversationId, userId, null, req.lastReadMessageId(), req.lastReadMessageId(), now));
        }
    }

    @Transactional
    @Override
    public void setMute(UUID userId, UUID conversationId, Instant mutedUntil) {
        requireParticipant(conversationId, userId);
        repo.updateMute(conversationId, userId, mutedUntil);
    }

    @Transactional
    @Override
    public void setArchived(UUID userId, UUID conversationId, boolean archived) {
        requireParticipant(conversationId, userId);
        repo.updateArchive(conversationId, userId, archived ? Instant.now() : null);
    }

    @Override
    public void emitTyping(UUID userId, UUID conversationId) {
        DmConversationRow conv = requireParticipant(conversationId, userId);
        if (requestState(conv) != ConversationState.ACTIVE) return;
        UUID peerId = conv.peerOf(userId);
        if (relationships.blockedBetween(userId, peerId)) return;
        if (!redis.tryAcquireTypingCooldown(conversationId, userId)) return;
        if (fanout.isOnline(peerId)) {
            fanout.emitStream(peerId, "DM_TYPING",
                new DmStreamEvent("DM_TYPING", conversationId, userId, null, null, null, Instant.now().plusSeconds(4)));
        }
    }

    private void emitAfterCommit(UUID recipient, String type, DmStreamEvent event) {
        transactions.findTransactionStatus().orElseThrow().registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                sendLive(recipient, type, event);
            }
        });
    }

    private void sendLive(UUID recipient, String type, DmStreamEvent event) {
        try {
            fanout.emitStream(recipient, type, event);
        } catch (RuntimeException ex) {
            LOG.warn("Could not deliver direct message event {}", type, ex);
        }
    }

    private void assertCanMessage(UUID senderId, UUID recipientId) {
        if (relationships.blockedBetween(senderId, recipientId)) {
            throw new HttpStatusException(HttpStatus.FORBIDDEN, "Messaging unavailable");
        }
        String policy = preferences.allowDirectMessages(recipientId);
        boolean allowed = switch (policy == null ? "EVERYONE" : policy) {
            case "NOBODY" -> false;
            case "FOLLOWING" -> relationships.existsFollow(recipientId, senderId);
            case "MUTUAL" -> relationships.existsFollow(recipientId, senderId) && relationships.existsFollow(senderId, recipientId);
            default -> true;
        };
        if (!allowed) throw new HttpStatusException(HttpStatus.FORBIDDEN, "Recipient restricts direct messages");
    }

    private DmConversationRow requireParticipant(UUID conversationId, UUID userId) {
        DmConversationRow row = repo.findConversationById(conversationId)
            .orElseThrow(() -> new HttpStatusException(HttpStatus.NOT_FOUND, "Conversation not found"));
        if (!row.userLowId().equals(userId) && !row.userHighId().equals(userId)) {
            throw new HttpStatusException(HttpStatus.FORBIDDEN, "Not a conversation participant");
        }
        return row;
    }
}
