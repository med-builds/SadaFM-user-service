package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.dm.domain.ConversationState;
import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.util.UUID;

@Serdeable
public record ConversationSummary(
    UUID id,
    UUID peerId,
    ConversationState state,
    boolean incomingRequest,
    @Nullable String lastMessageKind,
    @Nullable String lastMessagePreview,
    Instant lastMessageAt,
    boolean muted,
    @Nullable Instant mutedUntil,
    boolean archived,
    long unreadCount,
    @Nullable UUID lastReadMessageId,
    @Nullable Instant requestExpiresAt
) {}
