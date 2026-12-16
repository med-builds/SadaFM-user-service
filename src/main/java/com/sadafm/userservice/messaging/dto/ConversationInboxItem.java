package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;
import java.util.UUID;

@Serdeable
public record ConversationInboxItem(
        UUID conversationId,
        ConversationStatus status,
        UserSummaryResponse participant,
        @Nullable String lastMessagePreview,
        Instant lastActivityAt,
        long unreadCount,
        @Nullable String lastMessageKind,
        @Nullable Integer lastMessageDurationMs,
        @Nullable Instant mutedUntil,
        boolean mutedIndefinitely) {
}
