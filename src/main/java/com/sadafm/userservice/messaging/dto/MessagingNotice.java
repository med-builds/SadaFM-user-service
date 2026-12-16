package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;
import java.util.UUID;

/** An ephemeral recipient-only interruption, never an Alerts item or replay cursor. */
@Serdeable
public record MessagingNotice(UUID id, UUID conversationId, UUID messageId, Kind kind,
                              MediaType mediaType, boolean previewAllowed, boolean soundAllowed) {
    public enum Kind { MESSAGE, REQUEST }
    public enum MediaType { TEXT, GIF, VOICE }

    public MessagingNotice withoutSound() {
        return new MessagingNotice(id, conversationId, messageId, kind, mediaType, previewAllowed, false);
    }
}
