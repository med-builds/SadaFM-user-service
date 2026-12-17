package com.sadafm.userservice.messaging;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import com.sadafm.userservice.shared.config.UserConstants;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.text.VisibleText;
import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;
import io.micronaut.data.annotation.TypeDef;
import io.micronaut.data.model.DataType;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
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
            boolean blocked,
            boolean retryCandidate,
            long lastReadSequence, @Nullable Instant mutedUntil, boolean mutedIndefinitely) {}

    public enum MessageKind { TEXT, GIF, VOICE }

    /** A peer-authored language suggestion; the original message remains a private reply. */
    @Serdeable
    public record Correction(
            @NotBlank @VisibleText(multiline = true) @Size(max = MessagingConstants.MAX_TEXT_LENGTH) String wording,
            @Nullable @VisibleText(allowEmpty = true, multiline = true) @Size(max = 300) String explanation) {
        public Correction {
            if (explanation != null && explanation.isEmpty()) explanation = null;
        }

        String fallbackText() {
            return "Suggested correction:\n" + wording + (explanation == null ? "" : "\n\n" + explanation);
        }
    }

    /** Metadata from the live service, never accepted on public chat SEND. */
    @Serdeable
    public record RoomInvitation(
            @NotNull UUID roomId,
            @NotBlank @VisibleText @Size(max = 80) String title,
            @NotBlank @Size(max = 10) String targetLanguage) {
        String fallbackText() {
            return "Room invitation: " + title;
        }
    }

    @Serdeable.Deserializable
    public record RoomInvitationRequest(
            @NotNull UUID senderId, @NotNull UUID targetUserId,
            @NotNull UUID conversationId, @NotNull UUID clientMessageId,
            @NotNull @Valid RoomInvitation invitation) {}

    /** Validated message metadata; raw private audio is persisted separately. */
    public record MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
        @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
        @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
        @Nullable GifSize gifSize, @Nullable GifSize previewSize, @Nullable UUID replyToMessageId,
        @Nullable Correction correction, @Nullable RoomInvitation invitation) {

        public MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
                              @Nullable GifSize gifSize, @Nullable GifSize previewSize, @Nullable UUID replyToMessageId) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, waveform, gifSize, previewSize,
                    replyToMessageId, null, null);
        }

        public MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
                              @Nullable GifSize gifSize, @Nullable GifSize previewSize) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, waveform, gifSize, previewSize, null);
        }

        public MessagePayload replyingTo(@Nullable UUID target) {
            if (target == null) return this;
            return new MessagePayload(kind, text, reference, url, previewUrl, altText, durationMs, mediaType,
                    waveform, gifSize, previewSize, target, correction, invitation);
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
            Objects.requireNonNull(kind);
            waveform = List.copyOf(waveform);
        }

        public MessagePayload(MessageKind kind, @Nullable String text, @Nullable String reference,
                              @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                              @Nullable Integer durationMs, @Nullable String mediaType) {
            this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, List.of());
        }

        public static MessagePayload text(String text) {
            return new MessagePayload(MessageKind.TEXT, text, null, null, null, null, null, null);
        }

        static MessagePayload roomInvitation(RoomInvitation invitation) {
            return new MessagePayload(MessageKind.TEXT, invitation.fallbackText(), null, null, null, null,
                    null, null, List.of(), null, null, null, null, invitation);
        }

        public static MessagePayload gifReference(String reference) {
            return new MessagePayload(MessageKind.GIF, null, reference, null, null, null, null, null);
        }

        public static MessagePayload gif(String reference, String url, @Nullable String previewUrl,
                                         @Nullable String altText, @Nullable GifSize gifSize,
                                         @Nullable GifSize previewSize) {
            return new MessagePayload(MessageKind.GIF, null, reference, url, previewUrl, altText,
                    null, null, List.of(), gifSize, previewSize);
        }

        public static MessagePayload voice(String digest, int durationMs, String mediaType, List<Double> waveform) {
            return new MessagePayload(MessageKind.VOICE, null, digest, null, null, null,
                    durationMs, mediaType, waveform);
        }

        public boolean matches(ChatMessageRow row, List<Double> storedWaveform, boolean exactText) {
            // Room titles are server snapshots, so a rename does not change an invitation's retry identity.
            return kind.name().equals(row.kind()) && (exactText || invitation != null)
                && Objects.equals(invitation == null ? null : invitation.roomId(), row.invitedRoomId())
                && Objects.equals(reference, row.mediaReference())
                && Objects.equals(replyToMessageId, row.replyToMessageId())
                && Objects.equals(correction, row.correction())
                && Objects.equals(durationMs, row.durationMs())
                && Objects.equals(mediaType, row.mediaType())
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
            @Nullable UUID replyToMessageId,
            @Nullable String correctionWording,
            @Nullable String correctionExplanation,
            @Nullable UUID invitedRoomId,
            @Nullable String invitedRoomTitle,
            @Nullable String invitedRoomLanguage) {
        @Nullable
        public RoomInvitation invitation() {
            return invitedRoomId == null ? null : new RoomInvitation(invitedRoomId, invitedRoomTitle, invitedRoomLanguage);
        }

        @Nullable
        public Correction correction() {
            return correctionWording == null ? null : new Correction(correctionWording, correctionExplanation);
        }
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
            boolean mutedIndefinitely,
            long lastReadSequence) {
    }

    @Introspected
    public record MessageMutationTarget(UUID senderId, String kind, @Nullable String text, Instant createdAt,
                                        @Nullable Instant editedAt, boolean deleted, boolean hidden, boolean structured) {}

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
            @Nullable UUID replyToMessageId,
            @Nullable @Valid Correction correction) {
        public SendMessageRequest(UUID clientMessageId, String text) {
            this(clientMessageId, text, null, null);
        }

        public SendMessageRequest(UUID clientMessageId, String text, @Nullable UUID replyToMessageId) {
            this(clientMessageId, text, replyToMessageId, null);
        }

        MessagePayload payload() {
            if (correction == null) return MessagePayload.text(text).replyingTo(replyToMessageId);
            if (replyToMessageId == null || !correction.fallbackText().equals(text)) {
                throw ProblemType.INVALID_INPUT.because("Correction requires a reply and matching fallback text");
            }
            return new MessagePayload(MessageKind.TEXT, text, null, null, null, null, null, null,
                    List.of(), null, null, replyToMessageId, correction, null);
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
            List<MessageReactionSummary> reactions,
            @Nullable @JsonInclude(JsonInclude.Include.NON_NULL) Correction correction,
            @Nullable @JsonInclude(JsonInclude.Include.NON_NULL) RoomInvitation invitation) {
        @Serdeable
        public record Reply(UUID messageId, boolean available, @Nullable UUID senderId,
                            @Nullable String kind, @Nullable String text) {}

        public ChatMessageResponse(UUID id, UUID conversationId, long sequence, UUID senderId, UUID clientMessageId,
                                   String text, Instant createdAt, Instant editedAt, Instant deletedAt,
                                   String kind, Gif gif, Voice voice) {
            this(id, conversationId, sequence, senderId, clientMessageId, text, createdAt, editedAt, deletedAt,
                    kind, gif, voice, null, List.of(), null, null);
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
    public record MessagingPrivacyResponse(boolean eligible, String contactPolicy, boolean readSnapshots) {}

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
        public static final Duration REQUEST_LIFETIME = Duration.ofDays(7);

        private MessagingConstants() {
        }
    }
}
