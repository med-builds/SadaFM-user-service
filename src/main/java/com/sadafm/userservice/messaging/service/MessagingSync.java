package com.sadafm.userservice.messaging.service;

import java.util.UUID;

public interface MessagingSync {
    enum Kind { MESSAGE_CREATED, MESSAGE_CHANGED, READ_CHANGED, REQUEST_CREATED, REQUEST_CHANGED, RESTRICTION_CHANGED }

    /** The append statement already persisted both outboxes; wake workers only after commit. */
    void messagePersisted();

    /** A read or another atomic write already persisted its revision. */
    void revisionPersisted();

    /** Called inside the transaction that changed these users' messaging state. */
    void changed(Kind kind, UUID... recipients);
}
