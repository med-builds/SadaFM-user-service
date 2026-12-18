package com.sadafm.userservice.notification.service;

import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.dto.RelationshipChangedResponse;
import io.micronaut.http.sse.Event;
import reactor.core.publisher.Sinks;

import java.util.UUID;

/**
 * Tracks active in-memory SSE streams for connected users.
 * Swappable to a Redis Pub/Sub-backed implementation if horizontally scaled beyond a single node.
 */
public interface NotificationStreamRegistry {

    Sinks.Many<Event<?>> register(UUID userId);

    /** Non-blocking in-memory cleanup safe to call from Reactor {@code doFinally} on Netty event-loop threads. */
    void unregister(UUID userId, Sinks.Many<Event<?>> sink);

    boolean isOnline(UUID userId);

    void emitTransient(UUID userId, String eventType, Object payload);

    void emit(UUID userId, NotificationResponse notification);

    /** Realtime follow-state sync to every session of the user. */
    void emitRelationship(UUID userId, RelationshipChangedResponse change);
}
