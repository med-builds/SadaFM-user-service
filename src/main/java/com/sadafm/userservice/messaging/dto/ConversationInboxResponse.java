package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Serdeable
public record ConversationInboxResponse(
        List<ConversationInboxItem> items,
        @Nullable Instant nextBeforeActivityAt,
        @Nullable UUID nextBeforeConversationId) {
}
