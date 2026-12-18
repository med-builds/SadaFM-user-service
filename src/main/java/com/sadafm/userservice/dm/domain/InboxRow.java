package com.sadafm.userservice.dm.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import java.time.Instant;
import java.util.UUID;

@Introspected
public record InboxRow(
    UUID id,
    UUID userLowId,
    UUID userHighId,
    String state,
    UUID requestedById,
    @Nullable UUID lastMessageId,
    @Nullable String lastMessageKind,
    @Nullable String lastMessagePreview,
    Instant lastMessageAt,
    @Nullable UUID lastReadMessageId,
    @Nullable Instant mutedUntil,
    @Nullable Instant archivedAt,
    long unreadCount,
    @Nullable Instant requestExpiresAt
) {
    public UUID peerOf(UUID currentUserId) {
        return userLowId.equals(currentUserId) ? userHighId : userLowId;
    }
}
