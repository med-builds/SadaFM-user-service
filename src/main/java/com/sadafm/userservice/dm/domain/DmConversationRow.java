package com.sadafm.userservice.dm.domain;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;
import java.time.Instant;
import java.util.UUID;

@MappedEntity(value = "dm_conversations", schema = "dm_schema")
public record DmConversationRow(
    @Id UUID id,
    UUID userLowId,
    UUID userHighId,
    String state,
    UUID requestedById,
    @Nullable UUID lastMessageId,
    @Nullable String lastMessageKind,
    @Nullable String lastMessagePreview,
    Instant lastMessageAt,
    Instant createdAt,
    @Nullable Instant requestExpiresAt,
    @Nullable Instant declinedUntil,
    int pendingMessageCount,
    long lastChangeSequence
) {
    public UUID peerOf(UUID currentUserId) {
        return userLowId.equals(currentUserId) ? userHighId : userLowId;
    }
}
