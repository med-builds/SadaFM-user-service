package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;

import java.util.UUID;

/** Unlocked admission facts; never authorizes a committed write. */
@Introspected
public record SendPreflight(
        UUID recipientId,
        ConversationStatus status,
        @Nullable Boolean senderActive,
        @Nullable Boolean recipientActive,
        @Nullable MessagingContactPolicy contactPolicy,
        boolean blocked,
        boolean retryCandidate) {}
