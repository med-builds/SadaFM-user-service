package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;

import java.time.Instant;
import java.util.UUID;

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

