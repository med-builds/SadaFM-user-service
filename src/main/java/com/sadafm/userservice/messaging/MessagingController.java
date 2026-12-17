package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.MessagingModels.ChatMessageActionsResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageContextResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageUpdatesResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationDetailsResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationInboxResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationMessageResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationMuteResponse;
import com.sadafm.userservice.messaging.MessagingModels.ConversationUnreadSummaryResponse;
import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.messaging.MessagingModels.MessagingConstants;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationPreviewResponse;
import com.sadafm.userservice.messaging.MessagingModels.MessagingPrivacyResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestsPage;
import com.sadafm.userservice.messaging.MessagingModels.ReportMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.RoomInvitationRequest;
import com.sadafm.userservice.shared.security.InternalServiceAuthorization;
import com.sadafm.userservice.messaging.MessagingModels.UpdateConversationMuteRequest;
import com.sadafm.userservice.messaging.MessagingService.VoiceWaveform;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Delete;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Header;
import io.micronaut.http.annotation.Part;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.Put;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.http.annotation.ResponseFilter;
import io.micronaut.http.annotation.ServerFilter;
import io.micronaut.http.multipart.CompletedFileUpload;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.serde.annotation.Serdeable;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Controller("/api/v1")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
class MessagingController {
    private static final int MAX_BYTES = 1_048_576;
    private static final int MAX_DURATION_MS = VoiceAudioValidator.MAX_DURATION_MS;

    private final MessagingService conversations;
    private final MessageSendAdmission admission;
    private final KlipyLookup klipy;
    private final VoiceAudioValidator audioValidator;
    private final VoiceWaveform waveformCodec;
    private final InternalServiceAuthorization internalAuthorization;

    MessagingController(
            MessagingService conversations,
            MessageSendAdmission admission,
            KlipyLookup klipy,
            VoiceWaveform waveformCodec,
            InternalServiceAuthorization internalAuthorization,
            @Value("${sadafm.messaging.voice.enabled:false}") boolean voiceEnabled,
            @Value("${sadafm.messaging.voice.ffprobe:}") String ffprobe,
            @Value("${sadafm.messaging.voice.ffmpeg:}") String ffmpeg) {
        this.conversations = conversations;
        this.admission = admission;
        this.waveformCodec = waveformCodec;
        this.internalAuthorization = internalAuthorization;
        this.klipy = klipy;
        this.audioValidator = new VoiceAudioValidator(voiceEnabled, ffprobe, ffmpeg);
    }

    @Get("/conversations")
    HttpResponse<ConversationInboxResponse> inbox(
            @CurrentUser UUID userId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @Nullable @QueryValue Instant beforeActivityAt,
            @Nullable @QueryValue UUID beforeConversationId,
            @QueryValue(defaultValue = "false") boolean unreadOnly,
            @Nullable @QueryValue @Size(max = 80) String query) {
        return HttpResponse.ok(conversations.inbox(userId, size, beforeActivityAt,
                beforeConversationId, unreadOnly, query == null ? "" : query));
    }

    @Get("/conversations/bootstrap")
    HttpResponse<MessagingService.InboxBootstrap> bootstrap(
            @CurrentUser UUID userId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @QueryValue(defaultValue = "false") boolean unreadOnly,
            @Nullable @QueryValue @Size(max = 80) String query) {
        return HttpResponse.ok(conversations.bootstrap(userId, size, unreadOnly, query == null ? "" : query));
    }

    /** Idempotent recovery for a text SEND whose socket acknowledgement was unavailable. */
    @Post("/conversations/{conversationId}/messages")
    HttpResponse<ConversationMessageResponse> sendText(
            @CurrentUser UUID userId, @PathVariable UUID conversationId,
            @Body @Valid SendMessageRequest request) {
        return admission.sendText(userId, conversationId, request);
    }

    @Get("/conversations/unread-summary")
    HttpResponse<ConversationUnreadSummaryResponse> unreadSummary(@CurrentUser UUID userId) {
        return HttpResponse.ok(conversations.unreadSummary(userId));
    }

    @Put("/conversations/{conversationId}/mute")
    HttpResponse<ConversationMuteResponse> updateMute(@CurrentUser UUID userId, @PathVariable UUID conversationId,
                                                      @Body @Valid UpdateConversationMuteRequest request) {
        return HttpResponse.ok(conversations.updateMute(userId, conversationId, request));
    }

    @Delete("/conversations/{conversationId}")
    HttpResponse<Void> deleteConversation(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        conversations.deleteConversationForMe(userId, conversationId);
        return HttpResponse.noContent();
    }

    @Get("/conversations/{conversationId}")
    HttpResponse<ConversationDetailsResponse> details(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        return HttpResponse.ok(conversations.details(userId, conversationId));
    }

    @Get("/conversations/with/{recipientId}")
    HttpResponse<ConversationDetailsResponse> withRecipient(@CurrentUser UUID userId, @PathVariable UUID recipientId) {
        return HttpResponse.ok(conversations.withRecipient(userId, recipientId));
    }

    // Temporary read-only compatibility for browser bundles released before open messaging.
    @Get("/conversations/privacy")
    HttpResponse<MessagingPrivacyResponse> privacy(@CurrentUser UUID userId) {
        return HttpResponse.ok(conversations.privacy(userId));
    }

    @Get("/conversations/{conversationId}/thread")
    HttpResponse<MessagingService.ThreadSnapshot> thread(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size) {
        return HttpResponse.ok(conversations.thread(userId, conversationId, size));
    }

    @Get("/conversations/{conversationId}/messages")
    HttpResponse<ChatMessageHistoryResponse> history(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @Nullable @QueryValue @Min(1) Long beforeSequence) {
        return HttpResponse.ok(conversations.history(userId, conversationId, size, beforeSequence));
    }

    @Get("/conversations/{conversationId}/messages/after")
    HttpResponse<ChatMessageUpdatesResponse> newerMessages(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @QueryValue @Min(0) long afterSequence,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size) {
        return HttpResponse.ok(conversations.newerMessages(userId, conversationId, size, afterSequence));
    }

    @Get("/conversations/{conversationId}/messages/{messageId}/context")
    HttpResponse<ChatMessageContextResponse> context(
            @CurrentUser UUID userId, @PathVariable UUID conversationId, @PathVariable UUID messageId) {
        return HttpResponse.ok(conversations.context(userId, conversationId, messageId));
    }

    @Post("/conversations/{conversationId}/messages/{messageId}/report")
    HttpResponse<?> report(@CurrentUser UUID userId, @PathVariable UUID conversationId,
                           @PathVariable UUID messageId, @Body @Valid ReportMessageRequest request) {
        conversations.reportMessage(userId, conversationId, messageId, request);
        return HttpResponse.noContent();
    }

    @Get("/message-requests")
    HttpResponse<List<PendingMessageRequestResponse>> pending(@CurrentUser UUID recipientId) {
        return HttpResponse.ok(conversations.pendingRequests(recipientId));
    }

    @Get("/message-requests/page")
    HttpResponse<PendingMessageRequestsPage> page(@CurrentUser UUID recipientId,
                                                   @QueryValue(defaultValue = "30") @Min(1) @Max(30) int size,
                                                   @Nullable @QueryValue Instant afterExpiresAt,
                                                   @Nullable @QueryValue UUID afterConversationId) {
        return HttpResponse.ok(
                conversations.pendingRequestsPage(recipientId, size, afterExpiresAt, afterConversationId));
    }

    @Get("/message-requests/{conversationId}")
    HttpResponse<PendingMessageRequestResponse> request(
            @CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        return HttpResponse.ok(conversations.pendingRequest(recipientId, conversationId));
    }

    @Put("/message-requests/{conversationId}/seen")
    HttpResponse<?> markSeen(@CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        conversations.markRequestSeen(recipientId, conversationId);
        return HttpResponse.noContent();
    }

    @Post("/message-requests/{conversationId}/accept")
    HttpResponse<?> accept(@CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        if (!conversations.acceptRequest(recipientId, conversationId)) {
            throw ProblemType.MESSAGE_REQUEST_EXPIRED.because("This message request has expired");
        }
        return HttpResponse.noContent();
    }

    @Post("/message-requests/{conversationId}/decline")
    HttpResponse<?> decline(@CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        conversations.declineRequest(recipientId, conversationId);
        return HttpResponse.noContent();
    }

    @Get("/conversations/{conversationId}/messages/{messageId}/actions")
    HttpResponse<ChatMessageActionsResponse> actions(@CurrentUser UUID actor, @PathVariable UUID conversationId,
                                                    @PathVariable UUID messageId) {
        return HttpResponse.ok(conversations.actions(actor, conversationId, messageId));
    }

    @Serdeable
    record Capabilities(boolean gif, boolean voice, int maxVoiceDurationMs, int maxVoiceBytes,
                        boolean conversationLookup, boolean inboxFilters, boolean voiceWaveform, boolean privateReplies,
                        boolean messageMutations, boolean messageReactions, boolean structuredCorrections,
                        boolean persistentRoomInvites, boolean conversationDelete) {}

    @Serdeable
    record GifRequest(@NotNull UUID clientMessageId,
                      @NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,128}") String providerId, @Nullable UUID replyToMessageId) {}

    @Get("/conversations/media-capabilities")
    HttpResponse<Capabilities> capabilities() {
        return HttpResponse.ok(new Capabilities(
                klipy.available(), audioValidator.available(), MAX_DURATION_MS, MAX_BYTES,
                true, true, true, true, true, true, true, internalAuthorization.configured(), true));
    }

    @Post("/conversations/{conversationId}/messages/gif")
    HttpResponse<ConversationMessageResponse> gif(
            @CurrentUser UUID actor, @PathVariable UUID conversationId, @Body @Valid GifRequest request) {
        var candidate = MessagePayload.gifReference(request.providerId())
                .replyingTo(request.replyToMessageId());
        var prepared = conversations.prepareSend(actor, conversationId, request.clientMessageId(), candidate);
        return admission.send(actor, prepared, klipy::available,
                () -> resolveAndSendGif(actor, conversationId, request));
    }

    private HttpResponse<ConversationMessageResponse> resolveAndSendGif(
            UUID actor, UUID conversationId, GifRequest request) {
        try {
            var resolved = klipy.resolve(request.providerId());
            if (resolved.isEmpty()) return HttpResponse.status(HttpStatus.UNPROCESSABLE_ENTITY);
            return HttpResponse.created(conversations.sendMedia(actor, conversationId, request.clientMessageId(),
                    resolved.get().replyingTo(request.replyToMessageId()), null));
        } catch (IOException unavailable) {
            return HttpResponse.status(HttpStatus.BAD_GATEWAY);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE);
        }
    }

    @Post(value = "/conversations/{conversationId}/messages/voice", consumes = MediaType.MULTIPART_FORM_DATA)
    HttpResponse<ConversationMessageResponse> voice(
            @CurrentUser UUID actor, @PathVariable UUID conversationId,
            @Part UUID clientMessageId, @Part int durationMs, @Part CompletedFileUpload file,
            @Nullable @Part String waveform, @Nullable @Part UUID replyToMessageId) {
        try (file) {
            if (durationMs <= 0 || durationMs > MAX_DURATION_MS || file.getSize() < 12 || file.getSize() > MAX_BYTES) {
                return HttpResponse.badRequest();
            }
            var samples = waveformCodec.parse(waveform);
            byte[] audio = file.getBytes();
            if (audio.length < 12 || audio.length > MAX_BYTES) return HttpResponse.badRequest();
            String mime = file.getContentType().map(MediaType::getName).orElse("").toLowerCase(Locale.ROOT);
            if (!matchesHeader(mime, audio)) return HttpResponse.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE);
            String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(audio));
            var body = MessagePayload.voice(digest, durationMs, mime, samples)
                    .replyingTo(replyToMessageId);
            var prepared = conversations.prepareSend(actor, conversationId, clientMessageId, body);
            return admission.send(actor, prepared, audioValidator::available,
                    () -> validateAndSendVoice(actor, conversationId, clientMessageId, body, audio));
        } catch (IOException | IllegalArgumentException failure) {
            return HttpResponse.badRequest();
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private HttpResponse<ConversationMessageResponse> validateAndSendVoice(
            UUID actor, UUID conversationId, UUID clientMessageId, MessagePayload body, byte[] audio) {
        return switch (audioValidator.inspect(body.mediaType(), audio, body.durationMs())) {
            case VALID -> HttpResponse.created(conversations.sendMedia(actor, conversationId, clientMessageId, body, audio));
            case INVALID -> HttpResponse.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE);
            case BUSY -> HttpResponse.<ConversationMessageResponse>status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.RETRY_AFTER, "2");
            case UNAVAILABLE -> HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE);
        };
    }

    @Get("/conversations/{conversationId}/messages/{messageId}/voice")
    HttpResponse<byte[]> voice(@CurrentUser UUID actor, @PathVariable UUID conversationId, @PathVariable UUID messageId) {
        var media = conversations.readVoice(actor, conversationId, messageId);
        return HttpResponse.ok(media.bytes()).contentType(MediaType.of(media.mediaType()))
                .header("X-Content-Type-Options", "nosniff");
    }

    static boolean matchesHeader(String mime, byte[] bytes) {
        return bytes.length >= 12 && switch (mime) {
            case "audio/webm" -> bytes[0] == 0x1a && bytes[1] == 0x45
                    && bytes[2] == (byte) 0xdf && bytes[3] == (byte) 0xa3;
            case "audio/ogg" -> bytes[0] == 'O' && bytes[1] == 'g' && bytes[2] == 'g' && bytes[3] == 'S';
            case "audio/mp4" -> bytes[4] == 'f' && bytes[5] == 't' && bytes[6] == 'y' && bytes[7] == 'p';
            default -> false;
        };
    }

    @Get("/conversations/{conversationId}/notification-preview/{messageId}")
    HttpResponse<MessagingNotificationPreviewResponse> preview(
            @CurrentUser UUID recipientId, @PathVariable UUID conversationId, @PathVariable UUID messageId) {
        return conversations.notificationPreview(recipientId, conversationId, messageId)
                .map(HttpResponse::ok)
                .orElseGet(HttpResponse::notFound);
    }
}

/** Same authenticated internal boundary as room notification dispatch; no public SEND can create an invitation. */
@Controller("/api/v1/notifications/internal/chat-invitations")
@Secured(SecurityRule.IS_ANONYMOUS)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
class InternalChatInvitationController {
    private final InternalServiceAuthorization authorization;
    private final MessagingService conversations;
    private final MessageSendAdmission admission;

    InternalChatInvitationController(InternalServiceAuthorization authorization,
                                     MessagingService conversations, MessageSendAdmission admission) {
        this.authorization = authorization;
        this.conversations = conversations;
        this.admission = admission;
    }

    @Post
    HttpResponse<Void> invite(@Nullable @Header("X-Internal-Service-Secret") String secret,
                              @Body @Valid RoomInvitationRequest request) {
        if (!authorization.authorized(secret)) return HttpResponse.unauthorized();
        var prepared = conversations.prepareInvitation(request);
        if (prepared.isEmpty()) return HttpResponse.noContent();
        var response = admission.send(request.senderId(), prepared.get(), () -> true, () -> {
            conversations.sendInvitation(request);
            return HttpResponse.noContent();
        });
        if (response.getStatus() == HttpStatus.CREATED || response.getStatus() == HttpStatus.NO_CONTENT) {
            return HttpResponse.noContent();
        }
        var rejected = HttpResponse.<Void>status(response.getStatus());
        var retryAfter = response.getHeaders().get(HttpHeaders.RETRY_AFTER);
        if (retryAfter != null) rejected.header(HttpHeaders.RETRY_AFTER, retryAfter);
        return rejected;
    }
}

@ServerFilter({"/api/v1/conversations", "/api/v1/conversations/**",
        "/api/v1/message-requests", "/api/v1/message-requests/**"})
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingCacheControl {
    @ResponseFilter
    void privateResponse(MutableHttpResponse<?> response) {
        var headers = response.getHeaders();
        headers.set(HttpHeaders.CACHE_CONTROL, "private, no-store");
        boolean variesByAuthorization = headers.getAll(HttpHeaders.VARY).stream()
                .flatMap(value -> Arrays.stream(value.split(",")))
                .map(String::strip)
                .anyMatch(value -> value.equals("*") || value.equalsIgnoreCase(HttpHeaders.AUTHORIZATION));
        if (!variesByAuthorization) headers.add(HttpHeaders.VARY, HttpHeaders.AUTHORIZATION);
    }
}
