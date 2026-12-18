package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.dto.RelationshipChangedResponse;
import com.sadafm.userservice.notification.service.NotificationService;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import io.micronaut.http.sse.Event;
import jakarta.inject.Singleton;
import reactor.core.publisher.Sinks;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Singleton
class InMemoryNotificationStreamRegistryImpl implements NotificationStreamRegistry {

    private static final int SINK_BUFFER_SIZE = 64;

    private final ConcurrentHashMap<UUID, Set<Sinks.Many<Event<?>>>> streams = new ConcurrentHashMap<>();

    @Override
    public Sinks.Many<Event<?>> register(UUID userId) {
        Sinks.Many<Event<?>> sink = Sinks.many().multicast().onBackpressureBuffer(SINK_BUFFER_SIZE, false);
        streams.computeIfAbsent(userId, _ -> ConcurrentHashMap.newKeySet()).add(sink);
        return sink;
    }

    @Override
    public void unregister(UUID userId, Sinks.Many<Event<?>> sink) {
        streams.computeIfPresent(userId, (_, set) -> {
            set.remove(sink);
            return set.isEmpty() ? null : set;
        });
        sink.tryEmitComplete();
    }

    @Override
    public boolean isOnline(UUID userId) {
        Set<Sinks.Many<Event<?>>> userSinks = streams.get(userId);
        return userSinks != null && !userSinks.isEmpty();
    }

    @Override
    public void emit(UUID userId, NotificationResponse notification) {
        emitEvent(userId, Event.of(notification)
                .name("notification")
                .id(NotificationService.formatSseEventId(notification)));
    }

    @Override
    public void emitRelationship(UUID userId, RelationshipChangedResponse change) {
        emitEvent(userId, Event.of(change).name("relationship"));
    }

    @Override
    public void emitTransient(UUID userId, String eventType, Object payload) {
        emitEvent(userId, Event.of(payload).name(eventType));
    }

    private void emitEvent(UUID userId, Event<?> event) {
        Set<Sinks.Many<Event<?>>> userSinks = streams.get(userId);
        if (userSinks == null || userSinks.isEmpty()) {
            return;
        }
        for (Sinks.Many<Event<?>> sink : userSinks) {
            Sinks.EmitResult result = sink.tryEmitNext(event);
            if (result.isFailure() && (result == Sinks.EmitResult.FAIL_TERMINATED || result == Sinks.EmitResult.FAIL_CANCELLED)) {
                unregister(userId, sink);
            }
        }
    }
}
