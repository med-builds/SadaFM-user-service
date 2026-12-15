package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;

import java.util.UUID;

@Introspected
public record ConversationRow(
        UUID id,
        UUID userLow,
        UUID userHigh,
        ConversationStatus status) {

    public UUID otherParticipant(UUID userId) {
        if (userLow.equals(userId)) {
            return userHigh;
        }
        if (userHigh.equals(userId)) {
            return userLow;
        }
        throw new IllegalArgumentException("User is not a conversation participant");
    }
}
