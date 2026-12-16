package com.sadafm.userservice.messaging.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.sadafm.userservice.messaging.domain.ConversationStatus;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;
import java.util.UUID;

@Serdeable
public record ConversationMessageResponse(
        UUID conversationId,
        ConversationStatus status,
        ChatMessageResponse message,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable InboxUpdate inboxUpdate) {

    /** Sender-only inbox activity from a fresh, active conversation write. */
    @Serdeable
    public record InboxUpdate(Instant lastActivityAt, long unreadCount) {}
}
