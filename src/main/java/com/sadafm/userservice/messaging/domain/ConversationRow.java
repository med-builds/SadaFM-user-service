package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;

import java.util.UUID;

@Introspected
public record ConversationRow(
        UUID id,
        UUID userLow,
        UUID userHigh,
        String status,
        long nextSequence,
        long clearedBeforeSequence) {
}
