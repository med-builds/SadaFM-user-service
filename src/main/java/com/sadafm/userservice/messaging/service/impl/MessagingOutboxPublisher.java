package com.sadafm.userservice.messaging.service.impl;

import io.micronaut.context.annotation.Requires;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.scheduling.annotation.Scheduled;
import io.micronaut.transaction.annotation.TransactionalEventListener;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import jakarta.annotation.PreDestroy;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@Slf4j
class MessagingOutboxPublisher {
    private final JdbcOperations jdbc;
    private final MessagingRedisSignals signals;
    private final AtomicBoolean running = new AtomicBoolean();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    MessagingOutboxPublisher(JdbcOperations jdbc, MessagingRedisSignals signals) {
        this.jdbc = jdbc;
        this.signals = signals;
    }

    @TransactionalEventListener
    void wake(MessagingOutboxWake event) {
        scheduleDrain();
    }

    @Scheduled(fixedDelay = "2s")
    void scheduleDrain() {
        if (!running.compareAndSet(false, true)) return;
        try {
            executor.submit(() -> {
                try {
                    drain();
                } catch (RuntimeException failure) {
                    log.warn("Messaging outbox delivery deferred ({})", failure.getClass().getSimpleName());
                } finally {
                    running.set(false);
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException shuttingDown) {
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
        for (var event : pending()) {
            // A worker crash here can redeliver a revision. Receivers deduplicate by monotonic revision.
            signals.publish(event.userId(), event.revision());
            jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement("""
                        UPDATE user_service.messaging_event_outbox SET published_at = CURRENT_TIMESTAMP
                        WHERE user_id = ? AND revision = ? AND published_at IS NULL
                        """)) {
                    statement.setObject(1, event.userId());
                    statement.setLong(2, event.revision());
                    return statement.executeUpdate();
                }
            });
        }
    }

    private List<Pending> pending() {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT user_id, revision FROM user_service.messaging_event_outbox
                    WHERE published_at IS NULL ORDER BY created_at, user_id, revision LIMIT 64
                    """); var rows = statement.executeQuery()) {
                var events = new ArrayList<Pending>();
                while (rows.next()) events.add(new Pending(rows.getObject(1, UUID.class), rows.getLong(2)));
                return events;
            }
        });
    }

    @PreDestroy
    void stop() {
        executor.shutdownNow();
    }

    private record Pending(UUID userId, long revision) {}
}
