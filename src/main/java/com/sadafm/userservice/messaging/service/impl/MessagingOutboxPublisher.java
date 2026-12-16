package com.sadafm.userservice.messaging.service.impl;

import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.propagation.PropagatedContext;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.Scheduled;
import io.micronaut.transaction.annotation.TransactionalEventListener;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micronaut.scheduling.TaskScheduler;
import jakarta.inject.Inject;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Supplier;
import java.util.function.Consumer;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@Slf4j
class MessagingOutboxPublisher {
    private static final int BATCH_SIZE = 64;
    private static final int MAX_BATCHES_PER_TASK = 8;
    private static final long FIRST_RETRY_MS = 250;
    private static final long MAX_RETRY_MS = 2_000;

    private final JdbcOperations jdbc;
    private final Operations operations;
    private final Executor executor;
    private final DelayedExecutor delayed;
    private final MeterRegistry metrics;

    private final Object wakeup = new Object();
    // All four fields are owned by the wakeup monitor. The monitor never guards I/O.
    private boolean running;
    private boolean requested;
    private boolean retryScheduled;
    private long nextRetryMs = FIRST_RETRY_MS;

    @Inject
    MessagingOutboxPublisher(JdbcOperations jdbc, MessagingRedisSignals signals,
                             @Named(TaskExecutors.VIRTUAL) ExecutorService executor,
                             TaskScheduler scheduler, MeterRegistry metrics) {
        this(jdbc, new DurableOperations(jdbc, signals), executor, (delay, task) -> scheduler.schedule(delay, task), metrics);
    }

    MessagingOutboxPublisher(JdbcOperations jdbc, Operations operations, Executor executor,
                             DelayedExecutor delayed, MeterRegistry metrics) {
        this.jdbc = jdbc;
        this.operations = operations;
        this.executor = executor;
        this.delayed = delayed;
        this.metrics = metrics;
    }

    @TransactionalEventListener(TransactionalEventListener.TransactionPhase.AFTER_COMMIT)
    void wake(MessagingOutboxWake event) {
        scheduleDrain();
    }

    @Scheduled(fixedDelay = "${sadafm.messaging.outbox.recovery-interval:5s}")
    void scheduleDrain() {
        synchronized (wakeup) {
            requested = true;
        }
        submitIfRequested();
    }

    private void submitIfRequested() {
        synchronized (wakeup) {
            if (running || retryScheduled || !requested) return;
            running = true;
        }
        try {
            // AFTER_COMMIT still carries the caller's context (including its pool connection).
            // A detached worker must not reuse it, and holds no connection during Redis publication.
            executor.execute(PropagatedContext.empty().wrap(this::runDrain));
        } catch (RejectedExecutionException shuttingDown) {
            synchronized (wakeup) {
                running = false;
            }
        }
    }

    private void runDrain() {
        boolean failed = true;
        try {
            for (int batch = 0; batch < MAX_BATCHES_PER_TASK; batch++) {
                synchronized (wakeup) {
                    requested = false;
                }
                boolean more = drainBatch();
                synchronized (wakeup) {
                    requested |= more;
                    if (!requested) break;
                }
            }
            failed = false;
        } catch (RuntimeException deferred) {
            // Stage diagnostics above are sanitized; do not let an executor print the raw exception.
        } finally {
            // Check the request again after making the worker idle, so a commit between the last
            // empty SELECT and worker release cannot disappear. A full batch yields after a finite run.
            completeRun(failed);
        }
    }

    private void completeRun(boolean failed) {
        Duration retry = null;
        synchronized (wakeup) {
            running = false;
            if (failed) {
                requested = true;
                retryScheduled = true;
                retry = Duration.ofMillis(nextRetryMs);
                nextRetryMs = Math.min(nextRetryMs * 2, MAX_RETRY_MS);
            } else {
                nextRetryMs = FIRST_RETRY_MS;
            }
        }
        if (retry == null) {
            submitIfRequested();
            return;
        }
        try {
            delayed.execute(retry, this::retry);
        } catch (RejectedExecutionException shuttingDown) {
            synchronized (wakeup) {
                retryScheduled = false;
            }
        }
    }

    private void retry() {
        synchronized (wakeup) {
            retryScheduled = false;
        }
        submitIfRequested();
    }

    private boolean drainBatch() {
        var events = stage("read", operations::pending);
        if (events.isEmpty()) return false;
        var published = new ArrayList<Pending>(events.size());
        try {
            stage("publish", () -> {
                operations.publish(events, published::add);
                return null;
            });
        } finally {
            // Acknowledge only the confirmed prefix; later deliveries may be replayed safely.
            if (!published.isEmpty()) {
                stage("acknowledge", () -> {
                    operations.acknowledge(published);
                    return null;
                });
            }
        }
        return events.size() == BATCH_SIZE;
    }

    private <T> T stage(String stage, Supplier<T> action) {
        var timer = Timer.start(metrics);
        String outcome = "ok";
        try {
            return action.get();
        } catch (RuntimeException failure) {
            outcome = "failed";
            metrics.counter("sadafm.messaging.outbox.failures", "stage", stage).increment();
            log.warn("Messaging outbox delivery deferred (stage={}, failure={}, rootCause={}, sqlState={})",
                    stage, failure.getClass().getSimpleName(), rootCauseName(failure), sqlState(failure));
            throw failure;
        } finally {
            timer.stop(metrics.timer("sadafm.messaging.outbox.stage", "stage", stage, "outcome", outcome));
        }
    }

    private static String rootCauseName(Throwable error) {
        for (int depth = 0; error.getCause() != null && depth < 16; depth++) error = error.getCause();
        return error.getClass().getSimpleName();
    }

    static String sqlState(Throwable failure) {
        // Exception messages and stack traces can contain connection endpoints and persisted data.
        for (int depth = 0; failure != null && depth < 16; depth++, failure = failure.getCause()) {
            if (failure instanceof SQLException sql) {
                for (int chain = 0; sql != null && chain < 8; chain++, sql = sql.getNextException()) {
                    String state = sql.getSQLState();
                    if (state != null && state.matches("[0-9A-Z]{5}")) return state;
                }
            }
        }
        return "none";
    }

    @FunctionalInterface
    interface DelayedExecutor {
        void execute(Duration delay, Runnable task);
    }

    interface Operations {
        List<Pending> pending();
        void publish(List<Pending> events, Consumer<Pending> confirmed);
        void acknowledge(List<Pending> events);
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

    record Pending(UUID userId, long revision, boolean invalidateHistory, @Nullable UUID conversationId) {}

    private record DurableOperations(JdbcOperations jdbc, MessagingRedisSignals signals) implements Operations {
        @Override
        public void publish(List<Pending> events, Consumer<Pending> confirmed) {
            var pending = events.stream().map(event -> signals.publishRevision(event.userId(), event.revision(),
                    event.invalidateHistory(), event.conversationId())).toList();
            // Lettuce sends the whole bounded batch without waiting for each network response.
            for (int i = 0; i < pending.size(); i++) {
                signals.awaitRevision(pending.get(i));
                confirmed.accept(events.get(i));
            }
        }

        @Override
        public void acknowledge(List<Pending> events) {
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

        @Override
        public List<Pending> pending() {
            return jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement("""
                        SELECT user_id, revision, kind IN ('MESSAGE_CHANGED', 'RESTRICTION_CHANGED'),
                               CASE WHEN kind = 'MESSAGE_CREATED' THEN conversation_id END
                        FROM user_service.messaging_event_outbox
                        WHERE published_at IS NULL ORDER BY created_at, user_id, revision LIMIT %d
                        """.formatted(BATCH_SIZE))) {
                    try (var rows = statement.executeQuery()) {
                        var events = new ArrayList<Pending>();
                        while (rows.next()) {
                            events.add(new Pending(rows.getObject(1, UUID.class), rows.getLong(2), rows.getBoolean(3),
                                    rows.getObject(4, UUID.class)));
                        }
                        return events;
                    }
                }
            });
        }
    }
}
