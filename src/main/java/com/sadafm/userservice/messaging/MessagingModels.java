package com.sadafm.userservice.messaging;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import com.sadafm.userservice.shared.config.UserConstants;
import com.sadafm.userservice.shared.text.VisibleText;
import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;
import io.micronaut.data.annotation.TypeDef;
import io.micronaut.data.model.DataType;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Immutable messaging state, SQL projections and transport records. */
public final class MessagingModels {
    private MessagingModels() {}

    @Introspected
    public record VoiceMedia(@TypeDef(type = DataType.BYTE_ARRAY) byte[] bytes, String mediaType) {}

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
            boolean mutual,
            boolean retryCandidate,
            long lastReadSequence, @Nullable Instant mutedUntil, boolean mutedIndefinitely) {
        public boolean canReceive(MessagingContactPolicy policy) {
            return policy == MessagingContactPolicy.ALLOW_REQUESTS ||
                    (policy == MessagingContactPolicy.MUTUALS && mutual);
        }
    }

    public enum MessageKind { TEXT, GIF, VOICE }

    /** Validated message metadata; raw private audio is persisted separately. */
    public record MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
        @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
        @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
        @Nullable GifSize gifSize, @Nullable GifSize previewSize, @Nullable UUID replyToMessageId) {

        public MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
                              @Nullable GifSize gifSize, @Nullable GifSize previewSize) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, waveform, gifSize, previewSize, null);
        }

        public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
                              @Nullable GifSize gifSize, @Nullable GifSize previewSize) {
            this(MessageKind.valueOf(kind), text, reference, url, previewUrl, altText, durationMs, mediaType,
                    waveform, gifSize, previewSize);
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

        public MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, waveform, null, null);
        }

        public MessagePayload {
            java.util.Objects.requireNonNull(kind);
            waveform = List.copyOf(waveform);
        }

        public MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, List.of());
        }

        public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType) {
            this(MessageKind.valueOf(kind), text, reference, url, previewUrl, altText, durationMs, mediaType);
        }

        public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform) {
            this(MessageKind.valueOf(kind), text, reference, url, previewUrl, altText, durationMs, mediaType, waveform);
        }

        public static MessagePayload text(String text) {
            return new MessagePayload(MessageKind.TEXT, text, null, null, null, null, null, null);
        }

        public boolean matches(ChatMessageRow row, List<Double> storedWaveform, boolean exactText) {
            return kind.name().equals(row.kind()) && exactText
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

    /** One bounded enrichment result per message/reaction group; a missing quote stays private. */
    @Introspected
    public record MessageEnrichment(UUID messageId, @Nullable UUID quoteId, @Nullable UUID quoteSenderId,
            @Nullable String quoteKind, @Nullable String quoteText, @Nullable String emoji,
            @Nullable Long reactionCount, @Nullable Boolean reactedByMe) {}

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

    /** An ephemeral recipient-only interruption, never an Alerts item or replay cursor. */
    @Serdeable
    public record MessagingNotice(UUID id, UUID conversationId, UUID messageId, Kind kind,
                                  MediaType mediaType, boolean previewAllowed, boolean soundAllowed) {
        public enum Kind { MESSAGE, REQUEST }
        public enum MediaType { TEXT, GIF, VOICE }

        public MessagingNotice withoutSound() {
            return new MessagingNotice(id, conversationId, messageId, kind, mediaType, previewAllowed, false);
        }
    }

    @Serdeable
    public record SendMessageRequest(
            @NotNull UUID clientMessageId,
            @NotBlank @VisibleText(multiline = true) @Size(max = MessagingConstants.MAX_TEXT_LENGTH) String text,
            @Nullable UUID replyToMessageId) {
        public SendMessageRequest(UUID clientMessageId, String text) {
            this(clientMessageId, text, null);
        }
    }

    @Serdeable
    public record ChatMessageResponse(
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
            @Nullable Gif gif,
            @Nullable Voice voice,
            @Nullable Reply reply,
            List<MessageReactionSummary> reactions) {
        @Serdeable
        public record Reply(UUID messageId, boolean available, @Nullable UUID senderId,
                            @Nullable String kind, @Nullable String text) {}

        public ChatMessageResponse(UUID id, UUID conversationId, long sequence, UUID senderId, UUID clientMessageId,
                                   String text, Instant createdAt, Instant editedAt, Instant deletedAt,
                                   String kind, Gif gif, Voice voice) {
            this(id, conversationId, sequence, senderId, clientMessageId, text, createdAt, editedAt, deletedAt,
                    kind, gif, voice, null, List.of());
        }
        @Serdeable
        public record Gif(String providerId, String url, @Nullable String previewUrl, @Nullable String altText,
                          @Nullable Integer width, @Nullable Integer height,
                          @Nullable Integer previewWidth, @Nullable Integer previewHeight) {}
        @Serdeable
        public record Voice(int durationMs, String mediaType, List<Double> waveform) {}
    }

    @Serdeable
    public record ReportMessageRequest(@NotNull Reason reason) {
        public enum Reason { SPAM, HARASSMENT, UNSAFE_CONTENT, OTHER }
    }

    @Serdeable
    public record ConversationInboxItem(
            UUID conversationId,
            ConversationStatus status,
            UserSummaryResponse participant,
            @Nullable String lastMessagePreview,
            Instant lastActivityAt,
            long unreadCount,
            @Nullable String lastMessageKind,
            @Nullable Integer lastMessageDurationMs,
            @Nullable Instant mutedUntil,
            boolean mutedIndefinitely) {
    }

    @Serdeable
    public record EditChatMessageRequest(
            @NotBlank @VisibleText(multiline = true) @Size(max = MessagingConstants.MAX_TEXT_LENGTH) String text,
            @Nullable Instant expectedEditedAt) {}

    @Introspected
    @Serdeable
    public record MessageReactionSummary(String emoji, long count, boolean reactedByMe) {}

    @Serdeable
    public record EditChatMessageResponse(Instant editedAt) {}

    @Serdeable
    public record StartConversationRequest(
            @NotNull UUID recipientId,
            @NotNull UUID clientMessageId,
            @NotBlank @VisibleText(multiline = true) @Size(max = MessagingConstants.MAX_TEXT_LENGTH) String text) {
    }

    @Serdeable
    public record ConversationReadResponse(long lastReadSequence, long unreadCount) {
    }

    @Serdeable
    public record MessageReactionsResponse(List<MessageReactionSummary> reactions) {}

    @Serdeable
    public record ConversationMuteResponse(@Nullable Instant mutedUntil, boolean mutedIndefinitely) {}

    @Serdeable
    public record MessagingPrivacyResponse(boolean eligible, MessagingContactPolicy contactPolicy) {}

    @Serdeable
    public record SetMessageReactionRequest(
            @NotNull @Pattern(regexp = "❤️|👍|😂|👏|😊|🔥", message = "Choose a supported reaction") String emoji) {}

    @Serdeable
    public record ConversationInboxResponse(
            List<ConversationInboxItem> items,
            @Nullable Instant nextBeforeActivityAt,
            @Nullable UUID nextBeforeConversationId) {
    }

    @Serdeable
    public record ChatMessageHistoryResponse(List<ChatMessageResponse> messages, @Nullable Long nextBeforeSequence) {
    }

    @Serdeable
    public record PendingMessageRequestsPage(List<PendingMessageRequestResponse> items,
                                             @Nullable Instant nextExpiresAt,
                                             @Nullable UUID nextConversationId) {}

    @Serdeable
    public record ChatMessageUpdatesResponse(
            @JsonInclude(JsonInclude.Include.ALWAYS) List<ChatMessageResponse> messages,
            boolean hasMore) {}

    @Serdeable
    public record ChatMessageActionsResponse(boolean canEdit, boolean canDeleteForMe,
                                             boolean canDeleteForEveryone, @Nullable Instant editedAt) {}

    @Serdeable
    public record ChatMessageContextResponse(List<ChatMessageResponse> messages, UUID anchorMessageId,
                                             @Nullable Long olderBeforeSequence, @Nullable Long newerAfterSequence) {}

    @Serdeable
    public record ConversationMessageResponse(
            UUID conversationId,
            ConversationStatus status,
            ChatMessageResponse message,
            @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable InboxUpdate inboxUpdate) {

        /** Sender-only inbox activity from a fresh, active conversation write. */
        @Serdeable
        public record InboxUpdate(Instant lastActivityAt, long unreadCount) {}
    }

    @Serdeable
    public record ConversationDetailsResponse(
            UUID conversationId, ConversationStatus status, UserSummaryResponse participant, boolean canSend,
            long lastReadSequence, @Nullable Instant mutedUntil, boolean mutedIndefinitely) {}

    @Serdeable
    public record UpdateMessagingPrivacyRequest(@NotNull MessagingContactPolicy contactPolicy) {}

    @Serdeable
    public record PendingMessageRequestResponse(
            UUID conversationId,
            UUID requesterId,
            Instant expiresAt,
            @Nullable Instant seenAt,
            ChatMessageResponse initialMessage) {
    }

    @Serdeable
    public record UpdateConversationMuteRequest(@NotNull Duration duration) {
        @Serdeable
        public enum Duration {
            ONE_HOUR, EIGHT_HOURS, TWENTY_FOUR_HOURS, INDEFINITE, OFF
        }
    }

    @Serdeable
    public record MessagingNotificationActivity(@NotNull UUID clientId, @NotNull Boolean foreground,
                                                @Nullable UUID conversationId, @NotNull Surface surface,
                                                @NotNull Voice voice) {
        public enum Surface { CHAT, INBOX, OTHER }
        public enum Voice { NONE, LISTENING, SPEAKING }
    }

    @Serdeable
    public record AdvanceConversationReadRequest(@NotNull @Min(0) Long throughSequence) {
    }

    @Serdeable
    public record ConversationUnreadSummaryResponse(long unreadMessages, long unreadConversations, long pendingRequests,
                                                    long unseenRequests) {}

    @Serdeable
    public record MessagingNotificationPreviewResponse(
            String senderName, @Nullable String senderAvatarUrl, @Nullable String text, @Nullable Integer durationMs) {}

    public static final class MessagingConstants {

        public static final int DEFAULT_PAGE_SIZE = 30;
        public static final int MAX_PAGE_SIZE = 50;
        public static final int MAX_PENDING_REQUESTS = DEFAULT_PAGE_SIZE;
        public static final int MAX_TEXT_LENGTH = 4000;
        public static final java.time.Duration REQUEST_LIFETIME = java.time.Duration.ofDays(7);

        private MessagingConstants() {
        }
    }
}
