package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.util.UUID;
import java.util.List;

@Serdeable
public record DmStreamEvent(
    String type,
    UUID conversationId,
    UUID actorId,
    @Nullable MessageResponse message,
    @Nullable UUID targetMessageId,
    @Nullable UUID lastReadMessageId,
    @Nullable Instant expiresAt,
    @Nullable List<ReactionEntry> reactions,
    @Nullable Boolean request,
    @Nullable Boolean muted
) {
    public DmStreamEvent(String type, UUID conversationId, UUID actorId,
        @Nullable MessageResponse message, @Nullable UUID targetMessageId,
        @Nullable UUID lastReadMessageId, @Nullable Instant expiresAt) {
        this(type, conversationId, actorId, message, targetMessageId, lastReadMessageId, expiresAt, null, null, null);
    }
    public DmStreamEvent(String type, UUID conversationId, UUID actorId,
        @Nullable MessageResponse message, @Nullable UUID targetMessageId,
        @Nullable UUID lastReadMessageId, @Nullable Instant expiresAt, @Nullable List<ReactionEntry> reactions) {
        this(type, conversationId, actorId, message, targetMessageId, lastReadMessageId, expiresAt,
            reactions, null, null);
    }
}
