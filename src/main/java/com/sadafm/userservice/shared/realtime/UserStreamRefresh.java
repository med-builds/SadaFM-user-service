package com.sadafm.userservice.shared.realtime;

import java.util.UUID;
import reactor.core.publisher.Flux;

/** A version-only refresh hint for the authenticated user's own stream. */
public interface UserStreamRefresh {
    String eventName();
    long revision(UUID userId);
    Flux<LiveRevision> liveRevisions(UUID userId);

    record LiveRevision(long value, boolean invalidateHistory) {}
}
