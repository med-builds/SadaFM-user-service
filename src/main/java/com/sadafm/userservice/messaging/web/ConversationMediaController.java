package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.messaging.domain.VoiceWaveform;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.messaging.MessagingModels.ConversationMessageResponse;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import io.micronaut.http.*;
import io.micronaut.http.annotation.*;
import io.micronaut.http.multipart.CompletedFileUpload;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.serde.annotation.Serdeable;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.UUID;

@Controller("/api/v1/conversations")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
class ConversationMediaController {
    private static final int MAX_BYTES = 1_048_576;
    private static final int MAX_DURATION_MS = VoiceAudioValidator.MAX_DURATION_MS;

    private final ConversationService conversations;
    private final MessageSendAdmission admission;
    private final KlipyLookup klipy;
    private final VoiceAudioValidator audioValidator;
    private final VoiceWaveform waveformCodec;

    ConversationMediaController(ConversationService conversations, MessageSendAdmission admission,
                                KlipyLookup klipy, VoiceWaveform waveformCodec,
                                @Value("${sadafm.messaging.voice.enabled:false}") boolean voiceEnabled,
                                @Value("${sadafm.messaging.voice.ffprobe:}") String ffprobe,
                                @Value("${sadafm.messaging.voice.ffmpeg:}") String ffmpeg) {
        this.conversations = conversations;
        this.admission = admission;
        this.waveformCodec = waveformCodec;
        this.klipy = klipy;
        this.audioValidator = new VoiceAudioValidator(voiceEnabled, ffprobe, ffmpeg);
    }

    @Serdeable
    record Capabilities(boolean gif, boolean voice, int maxVoiceDurationMs, int maxVoiceBytes,
                        boolean conversationLookup, boolean inboxFilters, boolean voiceWaveform, boolean privateReplies,
                        boolean messageMutations, boolean messageReactions) {}

    @Serdeable
    record GifRequest(@NotNull UUID clientMessageId,
                      @NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,128}") String providerId, @Nullable UUID replyToMessageId) {}

    @Get("/media-capabilities")
    HttpResponse<Capabilities> capabilities() {
        return HttpResponse.ok(new Capabilities(klipy.available(), audioValidator.available(), MAX_DURATION_MS, MAX_BYTES, true, true, true, true, true, true));
    }

    @Post("/{conversationId}/messages/gif")
    HttpResponse<ConversationMessageResponse> gif(
            @CurrentUser UUID actor, @PathVariable UUID conversationId, @Body @Valid GifRequest request) {
        var candidate = new MessagePayload("GIF", null, request.providerId(), null, null, null, null, null)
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

    @Post(value = "/{conversationId}/messages/voice", consumes = MediaType.MULTIPART_FORM_DATA)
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
            var body = new MessagePayload("VOICE", null, digest, null, null, null, durationMs, mime, samples)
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

    @Get("/{conversationId}/messages/{messageId}/voice")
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
}


