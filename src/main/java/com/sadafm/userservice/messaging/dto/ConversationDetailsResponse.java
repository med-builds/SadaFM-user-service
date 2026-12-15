package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import io.micronaut.serde.annotation.Serdeable;

import java.util.UUID;

@Serdeable
public record ConversationDetailsResponse(
        UUID conversationId, ConversationStatus status, UserSummaryResponse participant, boolean canSend,
        long lastReadSequence) {}
