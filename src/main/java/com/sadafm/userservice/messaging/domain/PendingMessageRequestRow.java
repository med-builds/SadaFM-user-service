package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;

import java.time.Instant;
import java.util.UUID;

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
