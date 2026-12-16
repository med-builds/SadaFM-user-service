package com.sadafm.userservice.shared.realtime;

import java.util.UUID;

/** Internal transport contract. No message content, contact name, or attachment metadata. */
public record MessagingPushNotice(UUID eventId, UUID accountId, UUID conversationId, Kind kind) {
    public enum Kind { MESSAGE, REQUEST }
}
