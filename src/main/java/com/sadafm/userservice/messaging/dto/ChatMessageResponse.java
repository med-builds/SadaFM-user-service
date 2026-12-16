package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;

import java.util.List;
import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;
import java.util.UUID;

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
        @Nullable Voice voice) {
    @Serdeable
    public record Gif(String providerId, String url, @Nullable String previewUrl, @Nullable String altText,
                      @Nullable Integer width, @Nullable Integer height,
                      @Nullable Integer previewWidth, @Nullable Integer previewHeight) {}
    @Serdeable
    public record Voice(int durationMs, String mediaType, List<Double> waveform) {}
}

