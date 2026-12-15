package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.domain.MessagePayload;
import com.sadafm.userservice.messaging.domain.VoiceWaveform;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.messaging.service.MessagingAdmissionLimiter;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.lettuce.core.RedisException;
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
import java.time.Duration;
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
    private final MessagingAdmissionLimiter limiter;
    private final KlipyLookup klipy;
    private final VoiceAudioValidator audioValidator;

    ConversationMediaController(ConversationService conversations, MessagingAdmissionLimiter limiter,
                                KlipyLookup klipy,
                                @Value("${sadafm.messaging.voice.enabled:false}") boolean voiceEnabled,
                                @Value("${sadafm.messaging.voice.ffprobe:}") String ffprobe,
                                @Value("${sadafm.messaging.voice.ffmpeg:}") String ffmpeg) {
        this.conversations = conversations;
        this.limiter = limiter;
        this.klipy = klipy;
        this.audioValidator = new VoiceAudioValidator(voiceEnabled, ffprobe, ffmpeg);
    }

    @Serdeable
    record Capabilities(boolean gif, boolean voice, int maxVoiceDurationMs, int maxVoiceBytes,
                        boolean conversationLookup, boolean inboxFilters, boolean voiceWaveform) {}

    @Serdeable
    record GifRequest(@NotNull UUID clientMessageId,
                      @NotNull @Pattern(regexp = "[A-Za-z0-9_-]{1,128}") String providerId) {}

    @Get("/media-capabilities")
    HttpResponse<Capabilities> capabilities() {
        return privateResponse(HttpResponse.ok(new Capabilities(klipy.available(), audioValidator.available(), MAX_DURATION_MS, MAX_BYTES, true, true, true)));
    }

    @Post("/{conversationId}/messages/gif")
    HttpResponse<?> gif(@CurrentUser UUID actor, @PathVariable UUID conversationId, @Body @Valid GifRequest request) {
        var retried = conversations.retryGif(actor, conversationId, request.clientMessageId(), request.providerId());
        if (retried.isPresent()) return privateResponse(HttpResponse.created(retried.get()));
        if (!klipy.available()) return privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
        HttpResponse<?> denied = admission(actor, conversationId);
        if (denied != null) return denied;
        try {
            var resolved = klipy.resolve(request.providerId());
            if (resolved.isEmpty()) return privateResponse(HttpResponse.status(HttpStatus.UNPROCESSABLE_ENTITY));
            return privateResponse(HttpResponse.created(
                    conversations.sendMedia(actor, conversationId, request.clientMessageId(), resolved.get(), null)));
        } catch (IOException unavailable) {
            return privateResponse(HttpResponse.status(HttpStatus.BAD_GATEWAY));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
        }
    }

    @Post(value = "/{conversationId}/messages/voice", consumes = MediaType.MULTIPART_FORM_DATA)
    HttpResponse<?> voice(@CurrentUser UUID actor, @PathVariable UUID conversationId,
                          @Part UUID clientMessageId, @Part int durationMs, @Part CompletedFileUpload file,
                          @Nullable @Part String waveform) {
        try (file) {
            if (!audioValidator.available()) return privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
            if (durationMs <= 0 || durationMs > MAX_DURATION_MS || file.getSize() < 12 || file.getSize() > MAX_BYTES) {
                return privateResponse(HttpResponse.badRequest());
            }
            var samples = VoiceWaveform.parse(waveform);
            HttpResponse<?> denied = admission(actor, conversationId);
            if (denied != null) return denied;
            byte[] audio = file.getBytes();
            if (audio.length < 12 || audio.length > MAX_BYTES) return privateResponse(HttpResponse.badRequest());
            String mime = file.getContentType().map(MediaType::getName).orElse("").toLowerCase(Locale.ROOT);
            if (!matchesHeader(mime, audio)) return privateResponse(HttpResponse.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE));
            var validation = audioValidator.inspect(mime, audio, durationMs);
            if (validation != VoiceAudioValidator.Result.VALID) {
                return switch (validation) {
                    case INVALID -> privateResponse(HttpResponse.status(HttpStatus.UNSUPPORTED_MEDIA_TYPE));
                    case BUSY -> privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE)
                            .header(HttpHeaders.RETRY_AFTER, "2"));
                    case UNAVAILABLE -> privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
                    case VALID -> throw new IllegalStateException("Unexpected valid result");
                };
            }
            String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(audio));
            var body = new MessagePayload("VOICE", null, digest, null, null, null, durationMs, mime,
                    samples);
            return privateResponse(HttpResponse.created(conversations.sendMedia(actor, conversationId, clientMessageId, body, audio)));
        } catch (IOException | IllegalArgumentException failure) {
            return privateResponse(HttpResponse.badRequest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    @Get("/{conversationId}/messages/{messageId}/voice")
    HttpResponse<byte[]> voice(@CurrentUser UUID actor, @PathVariable UUID conversationId, @PathVariable UUID messageId) {
        var media = conversations.readVoice(actor, conversationId, messageId);
        return privateResponse(HttpResponse.ok(media.bytes()).contentType(MediaType.of(media.mediaType()))
                .header("X-Content-Type-Options", "nosniff"));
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

    private HttpResponse<?> admission(UUID actor, UUID conversationId) {
        UUID recipient = conversations.recipientForMedia(actor, conversationId);
        if (!limiter.configured()) return privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
        try {
            Duration delay = limiter.reserve(actor, recipient);
            return delay.isZero() ? null : privateResponse(HttpResponse.status(HttpStatus.TOO_MANY_REQUESTS)
                    .header(HttpHeaders.RETRY_AFTER, Long.toString(Math.max(1, delay.toSeconds()))));
        } catch (RedisException failure) {
            return privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
        }
    }

    private static <T> MutableHttpResponse<T> privateResponse(MutableHttpResponse<T> response) {
        return response.header(HttpHeaders.CACHE_CONTROL, "private, no-store");
    }
}
