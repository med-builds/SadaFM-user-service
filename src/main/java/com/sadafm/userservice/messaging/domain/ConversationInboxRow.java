package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;

import java.time.Instant;
import java.util.UUID;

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
        boolean mutedIndefinitely) {
}
