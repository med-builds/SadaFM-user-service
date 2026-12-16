package com.sadafm.userservice.messaging.service;

import java.util.UUID;

public interface MessagingSync {
    enum Kind { MESSAGE_CREATED, MESSAGE_CHANGED, READ_CHANGED, REQUEST_CREATED, REQUEST_CHANGED, RESTRICTION_CHANGED }

    default void messageCreated(Kind kind, UUID conversationId, UUID messageId, UUID senderId, UUID recipientId) {
        changed(kind, senderId, recipientId);
    }

    /** Called inside the transaction that changed these users' messaging state. */
    void changed(Kind kind, UUID... recipients);
}
