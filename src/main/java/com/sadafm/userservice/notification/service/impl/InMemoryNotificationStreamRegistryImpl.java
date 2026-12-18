package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.dto.RelationshipChangedResponse;
import com.sadafm.userservice.notification.service.NotificationService;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import io.micronaut.http.sse.Event;
import jakarta.inject.Singleton;
import reactor.core.publisher.Sinks;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

@Singleton
class InMemoryNotificationStreamRegistryImpl implements NotificationStreamRegistry {

    private static final int SINK_BUFFER_SIZE = 64;
    private static final int MAX_STREAMS_PER_USER = 5;

    private final ConcurrentHashMap<UUID, Deque<Sinks.Many<Event<?>>>> streams = new ConcurrentHashMap<>();

    @Override
    public Sinks.Many<Event<?>> register(UUID userId) {
        Sinks.Many<Event<?>> sink = Sinks.many().multicast().onBackpressureBuffer(SINK_BUFFER_SIZE, false);
        AtomicReference<Sinks.Many<Event<?>>> evicted = new AtomicReference<>();
        streams.compute(userId, (_, existing) -> {
            Deque<Sinks.Many<Event<?>>> deque = existing != null ? existing : new ArrayDeque<>(MAX_STREAMS_PER_USER + 1);
            deque.addLast(sink);
            if (deque.size() > MAX_STREAMS_PER_USER) {
                evicted.set(deque.pollFirst());
            }
            return deque;
        });
        Sinks.Many<Event<?>> old = evicted.get();
        if (old != null) {
            old.tryEmitComplete();
        }
        return sink;
    }

    @Override
    public void unregister(UUID userId, Sinks.Many<Event<?>> sink) {
        streams.computeIfPresent(userId, (_, deque) -> {
            deque.remove(sink);
            return deque.isEmpty() ? null : deque;
        });
        sink.tryEmitComplete();
    }

    @Override
    public boolean isOnline(UUID userId) {
        boolean[] online = new boolean[1];
        streams.computeIfPresent(userId, (_, deque) -> {
            online[0] = !deque.isEmpty();
            return deque;
        });
        return online[0];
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
        List<Sinks.Many<Event<?>>> snapshot = snapshotOf(userId);
        if (snapshot.isEmpty()) {
            return;
        }
        for (Sinks.Many<Event<?>> sink : snapshot) {
            Sinks.EmitResult result = sink.tryEmitNext(event);
            if (result.isFailure() && (result == Sinks.EmitResult.FAIL_TERMINATED || result == Sinks.EmitResult.FAIL_CANCELLED)) {
                unregister(userId, sink);
            }
        }
    }

    private List<Sinks.Many<Event<?>>> snapshotOf(UUID userId) {
        AtomicReference<List<Sinks.Many<Event<?>>>> copy = new AtomicReference<>(List.of());
        streams.computeIfPresent(userId, (_, deque) -> {
            copy.set(List.copyOf(deque));
            return deque;
        });
        return copy.get();
    }
}
