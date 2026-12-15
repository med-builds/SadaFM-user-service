package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;
import java.util.UUID;

@Serdeable
public record PendingMessageRequestResponse(
        UUID conversationId,
        UUID requesterId,
        Instant expiresAt,
        ChatMessageResponse initialMessage) {
}
