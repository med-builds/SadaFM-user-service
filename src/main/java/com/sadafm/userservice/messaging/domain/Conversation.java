package com.sadafm.userservice.messaging.domain;

import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;

import java.time.Instant;
import java.util.UUID;

@MappedEntity(value = "conversation", schema = UserConstants.SCHEMA)
public record Conversation(
        @Id UUID id,
        UUID userLow,
        UUID userHigh,
        ConversationStatus status,
        long nextSequence,
        Instant createdAt,
        Instant updatedAt) {
}
