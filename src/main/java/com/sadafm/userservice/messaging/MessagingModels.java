package com.sadafm.userservice.messaging;

import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;
import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Immutable messaging state, SQL projections and transport records. */
public final class MessagingModels {
    private MessagingModels() {}

    public record VoiceMedia(byte[] bytes, String mediaType) {}

    @MappedEntity(value = "conversation", schema = UserConstants.SCHEMA)
    public record Conversation(
            @Id UUID id,
            UUID userLow,
            UUID userHigh,
            ConversationStatus status,
            long nextSequence,
            Instant createdAt,
            Instant updatedAt) {
    }

    /** Unlocked admission facts; never authorizes a committed write. */
    @Introspected
    public record SendPreflight(
            UUID recipientId,
            ConversationStatus status,
            @Nullable Boolean senderActive,
            @Nullable Boolean recipientActive,
            @Nullable MessagingContactPolicy contactPolicy,
            boolean blocked,
            boolean retryCandidate) {}

    /** Validated message metadata; raw private audio is persisted separately. */
    public record MessagePayload(String kind, @Nullable String text, @Nullable String reference,
        @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
        @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
        @Nullable GifSize gifSize, @Nullable GifSize previewSize, @Nullable UUID replyToMessageId) {

        public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
                              @Nullable GifSize gifSize, @Nullable GifSize previewSize) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, waveform, gifSize, previewSize, null);
        }

        public MessagePayload replyingTo(@Nullable UUID target) {
            if (target == null) return this;
            return new MessagePayload(kind, text, reference, url, previewUrl, altText, durationMs, mediaType,
                    waveform, gifSize, previewSize, target);
        }

        public record GifSize(int width, int height) {
            public static final int MAX_DIMENSION = 8192;

            public GifSize {
                if (width < 1 || height < 1 || width > MAX_DIMENSION || height > MAX_DIMENSION) {
                    throw new IllegalArgumentException("Invalid GIF dimensions");
                }
            }
        }

        public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, waveform, null, null);
        }

        public MessagePayload {
            waveform = List.copyOf(waveform);
        }

        public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, List.of());
        }

        public static MessagePayload text(String text) {
            return new MessagePayload("TEXT", text, null, null, null, null, null, null);
        }

        public boolean matches(ChatMessageRow row, List<Double> storedWaveform, boolean exactText) {
            return kind.equals(row.kind()) && exactText
                && java.util.Objects.equals(reference, row.mediaReference())
                && java.util.Objects.equals(replyToMessageId, row.replyToMessageId())
                && java.util.Objects.equals(durationMs, row.durationMs())
                && java.util.Objects.equals(mediaType, row.mediaType())
                && waveform.equals(storedWaveform);
        }
    }

    @Introspected
    public record ChatMessageRow(
            UUID id,
            UUID conversationId,
            long sequence,
            UUID senderId,
            UUID clientMessageId,
            @Nullable String text,
            Instant createdAt,
            @Nullable Instant editedAt,
            @Nullable Instant deletedAt,
            String kind,
            @Nullable String mediaReference,
            @Nullable String mediaUrl,
            @Nullable String previewUrl,
            @Nullable String altText,
            @Nullable Integer durationMs,
            @Nullable String mediaType,
            @Nullable String waveformJson,
            @Nullable Integer gifWidth,
            @Nullable Integer gifHeight,
            @Nullable Integer previewWidth,
            @Nullable Integer previewHeight,
            @Nullable UUID replyToMessageId) {
    }

    @Introspected
    public record ConversationRow(
            UUID id,
            UUID userLow,
            UUID userHigh,
            ConversationStatus status) {

        public UUID otherParticipant(UUID userId) {
            if (userLow.equals(userId)) {
                return userHigh;
            }
            if (userHigh.equals(userId)) {
                return userLow;
            }
            throw new IllegalArgumentException("User is not a conversation participant");
        }
    }

    @Introspected
    public record MessageQuoteRow(UUID messageId, UUID senderId, String kind, @Nullable String text) {}

    @Introspected
    public record MessageRequestRow(
            UUID conversationId,
            UUID requesterId,
            UUID recipientId,
            MessageRequestStatus status,
            Instant expiresAt) {
    }

    @Serdeable
    public enum ConversationStatus {
        ACTIVE,
        PENDING,
        CLOSED,
        RESTRICTED
    }

    public enum MessageRequestStatus {
        PENDING,
        ACCEPTED,
        DECLINED,
        EXPIRED
    }

    @Introspected
    public record ConversationInboxRow(
            UUID conversationId,
            ConversationStatus status,
            UUID participantId,
            @Nullable String lastMessagePreview,
            Instant lastActivityAt,
            long unreadCount,
            @Nullable String lastMessageKind,
            @Nullable Integer lastMessageDurationMs,
            @Nullable Instant mutedUntil,
            boolean mutedIndefinitely) {
    }

    @Introspected
    public record MessageMutationTarget(UUID senderId, String kind, @Nullable String text, Instant createdAt,
                                        @Nullable Instant editedAt, boolean deleted, boolean hidden) {}

    public enum MessagingContactPolicy { OFF, MUTUALS, ALLOW_REQUESTS }

    @Introspected
    public record MessagingAccountPolicy(MessagingContactPolicy contactPolicy) {}

    @Introspected
    public record ConversationMemberState(long lastReadSequence, @Nullable Instant mutedUntil, boolean mutedIndefinitely) {}

    @Introspected
    public record PendingMessageRequestRow(
            UUID conversationId,
            UUID requesterId,
            Instant expiresAt,
            @Nullable Instant seenAt,
            UUID messageId,
            long sequence,
            UUID clientMessageId,
            @Nullable String text,
            Instant createdAt) {
    }
}
