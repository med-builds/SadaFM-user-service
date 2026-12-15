package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;

import java.time.Instant;
import java.util.UUID;

@Introspected
public record MessageRequestRow(
        UUID conversationId,
        UUID requesterId,
        UUID recipientId,
        MessageRequestStatus status,
        Instant expiresAt) {
}
