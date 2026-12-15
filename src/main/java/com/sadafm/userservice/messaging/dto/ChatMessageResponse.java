package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;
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
        @Nullable Instant deletedAt) {
}
