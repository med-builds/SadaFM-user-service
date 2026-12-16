package com.sadafm.userservice.shared.realtime;

import io.micronaut.http.sse.Event;
import reactor.core.publisher.Flux;
import java.util.UUID;

/** A live-only recipient-scoped stream source. Events must not carry a durable replay cursor. */
public interface UserStreamNotice {
    Flux<Event<?>> liveNotices(UUID userId);
}
