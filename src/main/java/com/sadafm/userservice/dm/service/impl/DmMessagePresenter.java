package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.domain.ConversationState;
import com.sadafm.userservice.dm.domain.DmConversationRow;
import com.sadafm.userservice.dm.domain.DmMessageEntity;
import com.sadafm.userservice.dm.domain.InboxRow;
import com.sadafm.userservice.dm.domain.MessageKind;
import com.sadafm.userservice.dm.dto.ConversationSummary;
import com.sadafm.userservice.dm.dto.MessageResponse;
import com.sadafm.userservice.dm.dto.ReactionEntry;
import com.sadafm.userservice.dm.dto.ReplyPreview;
import com.sadafm.userservice.dm.dto.RoomInvitation;
import com.sadafm.userservice.dm.dto.SendMessageRequest;
import com.sadafm.userservice.dm.repository.DmRepository;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.type.Argument;
import io.micronaut.serde.ObjectMapper;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Singleton
class DmMessagePresenter {

    private final DmRepository repo;
    private final ObjectMapper mapper;

    DmMessagePresenter(DmRepository repo, ObjectMapper mapper) {
        this.repo = repo;
        this.mapper = mapper;
    }

    ConversationSummary summarize(InboxRow row, UUID userId, Instant now) {
        ConversationState state = ConversationState.valueOf(row.state());
        boolean incoming = state == ConversationState.PENDING_REQUEST && !row.requestedById().equals(userId);
        boolean muted = row.mutedUntil() != null && row.mutedUntil().isAfter(now);
        return new ConversationSummary(
                row.id(), row.peerOf(userId), state, incoming,
                row.lastMessageKind(), row.lastMessagePreview(), row.lastMessageAt(), muted,
                row.mutedUntil(), row.archivedAt() != null, row.unreadCount(), row.lastReadMessageId(),
                row.requestExpiresAt()
        );
    }

    List<MessageResponse> responses(List<DmMessageEntity> rows, UUID viewer, DmConversationRow conv) {
        if (rows.isEmpty()) {
            return List.of();
        }
        var replyIds = rows.stream()
                .filter(row -> row.deletedAt() == null)
                .map(DmMessageEntity::replyToMessageId)
                .filter(Objects::nonNull)
                .distinct()
                .toList();
        Map<UUID, ReplyPreview> quotes = new HashMap<>();
        if (!replyIds.isEmpty()) {
            for (var parent : repo.findReplyTargets(conv.id(), viewer, replyIds)) {
                MessageKind kind = parent.kind() == null ? null : MessageKind.valueOf(parent.kind());
                quotes.put(parent.id(), new ReplyPreview(parent.id(), parent.senderId(), kind,
                        kind == null ? null : DmTextSanitizer.preview(kind, parent.body(), parent.voiceDurationMs()),
                        kind == null));
            }
        }
        return rows.stream().map(row -> toResponse(row,
                row.replyToMessageId() == null ? null : quotes.getOrDefault(row.replyToMessageId(),
                        new ReplyPreview(row.replyToMessageId(), null, null, null, true)),
                row.deletedAt() == null ? reactions(conv, row.reactionLow(), row.reactionHigh()) : List.of())).toList();
    }

    MessageResponse toResponse(DmMessageEntity e, @Nullable ReplyPreview reply, List<ReactionEntry> reactions) {
        boolean deleted = e.deletedAt() != null;
        List<Integer> waveform = List.of();
        if (!deleted && e.voiceWaveformJson() != null) {
            try {
                waveform = mapper.readValue(e.voiceWaveformJson(), Argument.listOf(Integer.class));
            } catch (Exception ignored) {
            }
        }
        return new MessageResponse(
                e.id(), e.conversationId(), e.senderId(), e.clientMsgId(),
                MessageKind.valueOf(e.kind()),
                deleted || linkedCorrection(e) ? null : e.body(),
                deleted ? null : e.correctedBody(),
                deleted ? null : e.mediaUrl(),
                e.mediaObjectKey() != null && !deleted,
                deleted ? null : e.voiceDurationMs(),
                deleted ? null : e.voiceCodec(),
                waveform, deleted, e.editedAt(), e.createdAt(), deleted ? null : reply, reactions,
                deleted ? null : invitation(e)
        );
    }

    List<ReactionEntry> reactions(DmConversationRow conv, @Nullable String low, @Nullable String high) {
        var list = new ArrayList<ReactionEntry>(2);
        if (low != null) {
            list.add(new ReactionEntry(conv.userLowId(), low));
        }
        if (high != null) {
            list.add(new ReactionEntry(conv.userHighId(), high));
        }
        return list;
    }

    ReplyPreview quote(DmMessageEntity target) {
        MessageKind kind = MessageKind.valueOf(target.kind());
        return new ReplyPreview(target.id(), target.senderId(), kind,
                DmTextSanitizer.preview(kind, linkedCorrection(target) ? null : target.body(), target.voiceDurationMs()), false);
    }

    boolean linkedCorrection(DmMessageEntity row) {
        return "CORRECTION".equals(row.kind()) && (row.replyToMessageId() != null || row.body() == null);
    }

    @Nullable
    RoomInvitation invitation(DmMessageEntity message) {
        if (message.roomInvitationJson() == null) {
            return null;
        }
        try {
            return mapper.readValue(message.roomInvitationJson(), RoomInvitation.class);
        } catch (IOException ex) {
            throw new UncheckedIOException("Could not read room invitation", ex);
        }
    }

    String serializeJson(Object value, String description) {
        try {
            return mapper.writeValueAsString(value);
        } catch (IOException ex) {
            throw new UncheckedIOException("Could not serialize " + description, ex);
        }
    }

    String hashPayload(SendMessageRequest req) {
        try {
            byte[] bytes = mapper.writeValueAsBytes(new Object[]{
                    req.kind(), req.body(), req.correctedBody(), req.mediaUrl(),
                    req.mediaObjectKey(), req.voiceDurationMs(), req.voiceCodec(), req.voiceWaveform(), req.replyToMessageId()
            });
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (IOException ex) {
            throw new UncheckedIOException("Could not serialize direct message identity", ex);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
