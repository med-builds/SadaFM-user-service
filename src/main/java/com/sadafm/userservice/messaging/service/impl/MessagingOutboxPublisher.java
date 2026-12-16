package com.sadafm.userservice.messaging.service.impl;

import io.micronaut.context.annotation.Requires;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.Scheduled;
import io.micronaut.transaction.annotation.TransactionalEventListener;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@Slf4j
class MessagingOutboxPublisher {
    private final JdbcOperations jdbc;
    private final MessagingRedisSignals signals;
    private final AtomicBoolean running = new AtomicBoolean();
    private final ExecutorService executor;

    MessagingOutboxPublisher(JdbcOperations jdbc, MessagingRedisSignals signals,
                             @Named(TaskExecutors.VIRTUAL) ExecutorService executor) {
        this.jdbc = jdbc;
        this.signals = signals;
        this.executor = executor;
    }

    @TransactionalEventListener
    void wake(MessagingOutboxWake event) {
        scheduleDrain();
    }

    @Scheduled(fixedDelay = "2s")
    void scheduleDrain() {
        if (!running.compareAndSet(false, true)) return;
        try {
            executor.execute(() -> {
                try {
                    drain();
                } catch (RuntimeException failure) {
                    log.warn("Messaging outbox delivery deferred ({})", failure.getClass().getSimpleName());
                } finally {
                    running.set(false);
                }
            });
        } catch (RejectedExecutionException shuttingDown) {
            running.set(false);
        }
    }

    @Scheduled(fixedDelay = "1h")
    void removeOldPublications() {
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    DELETE FROM user_service.messaging_event_outbox event
                    USING (SELECT user_id, revision FROM user_service.messaging_event_outbox
                           WHERE published_at < CURRENT_TIMESTAMP - INTERVAL '24 hours'
                           ORDER BY published_at LIMIT 10000) expired
                    WHERE event.user_id = expired.user_id AND event.revision = expired.revision
                    """)) {
                return statement.executeUpdate();
            }
        });
    }

    private void drain() {
        var events = pending();
        int published = 0;
        try {
            for (var event : events) {
                // A crash before acknowledgment can redeliver a revision; receivers deduplicate it.
                signals.publish(event.userId(), event.revision(), event.invalidateHistory());
                published++;
            }
        } finally {
            // If Redis stops mid-batch, only acknowledge the successfully published prefix.
            if (published > 0) acknowledge(events.subList(0, published));
        }
    }

    private void acknowledge(List<Pending> events) {
        // Only the number of placeholders varies; keys are always JDBC parameters.
        var keys = String.join(", ", Collections.nCopies(events.size(), "(?, ?)"));
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE user_service.messaging_event_outbox SET published_at = CURRENT_TIMESTAMP
                    WHERE published_at IS NULL AND (user_id, revision) IN (%s)
                    """.formatted(keys))) {
                int parameter = 1;
                for (var event : events) {
                    statement.setObject(parameter++, event.userId());
                    statement.setLong(parameter++, event.revision());
                }
                return statement.executeUpdate();
            }
        });
    }

    private List<Pending> pending() {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT user_id, revision, kind IN ('MESSAGE_CHANGED', 'RESTRICTION_CHANGED')
                    FROM user_service.messaging_event_outbox
                    WHERE published_at IS NULL ORDER BY created_at, user_id, revision LIMIT 64
                    """); var rows = statement.executeQuery()) {
                var events = new ArrayList<Pending>();
                while (rows.next()) events.add(new Pending(rows.getObject(1, UUID.class), rows.getLong(2), rows.getBoolean(3)));
                return events;
            }
        });
    }

    private record Pending(UUID userId, long revision, boolean invalidateHistory) {}
}

