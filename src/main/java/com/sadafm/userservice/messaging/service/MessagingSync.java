package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import io.micronaut.core.annotation.Nullable;
import reactor.core.publisher.Flux;

import java.util.UUID;

public interface MessagingSync {
    record LiveRevision(long value, boolean invalidateHistory, @Nullable UUID conversationId) {}

    long revision(UUID userId);
    Flux<LiveRevision> liveRevisions(UUID userId);
    Flux<MessagingNotice> liveNotices(UUID userId);

    enum Kind { MESSAGE_CREATED, MESSAGE_CHANGED, READ_CHANGED, REQUEST_CREATED, REQUEST_CHANGED, RESTRICTION_CHANGED }

    /** The append statement already persisted both outboxes; wake workers only after commit. */
    void messagePersisted();

    /** A read or another atomic write already persisted its revision. */
    void revisionPersisted();

    /** Called inside the transaction that changed these users' messaging state. */
    void changed(Kind kind, UUID... recipients);
}
