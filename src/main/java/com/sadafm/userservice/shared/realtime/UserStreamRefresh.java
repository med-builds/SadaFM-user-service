package com.sadafm.userservice.shared.realtime;

import io.micronaut.core.annotation.Nullable;

import java.util.UUID;
import reactor.core.publisher.Flux;

/** A versioned refresh hint for the authenticated user's own stream. */
public interface UserStreamRefresh {
    String eventName();
    long revision(UUID userId);
    Flux<LiveRevision> liveRevisions(UUID userId);

    record LiveRevision(long value, boolean invalidateHistory, @Nullable UUID conversationId) {}
}
