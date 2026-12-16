package com.sadafm.userservice.messaging.dto;

import java.time.Instant;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import io.micronaut.serde.annotation.Serdeable;

import java.util.UUID;

@Serdeable
public record ConversationDetailsResponse(
        UUID conversationId, ConversationStatus status, UserSummaryResponse participant, boolean canSend,
        long lastReadSequence, @Nullable Instant mutedUntil, boolean mutedIndefinitely) {}

