package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.service.impl.MessagingOutboxPublisher.Pending;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micronaut.core.propagation.PropagatedContext;
import io.micronaut.core.propagation.PropagatedContextElement;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.LongStream;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

class MessagingOutboxPublisherTest {
    @Test
    void workerDropsTheAfterCommitContextEvenWhenTheExecutorPropagatesIt() {
        var fixture = new Fixture();
        fixture.add(1, 1);
        fixture.afterRead = () -> assertTrue(PropagatedContext.getOrEmpty().find(StaleConnection.class).isEmpty());
        PropagatedContext.getOrEmpty().plus(new StaleConnection()).propagate(() -> {
            fixture.wake();
            fixture.run();
            assertTrue(PropagatedContext.getOrEmpty().find(StaleConnection.class).isPresent());
        });
        assertEquals(List.of(1L), fixture.published);
    }

    private record StaleConnection() implements PropagatedContextElement {}

    @Test
    void wakesArrivingAfterAnEmptyReadAreNotLost() {
        var fixture = new Fixture();
        fixture.afterRead = () -> {
            fixture.add(1, 1);
            fixture.wake();
            fixture.wake();
        };
        fixture.wake();
        fixture.run();
        assertEquals(List.of(1L), fixture.published);
        assertTrue(fixture.ready.isEmpty());
        assertTrue(fixture.backoff.isEmpty());
    }

    @Test
    void continuesAcrossFullBatchesAndYieldsAfterABoundedTask() {
        var fixture = new Fixture();
        fixture.add(1, 550);
        fixture.wake();
        fixture.run();
        assertEquals(512, fixture.published.size());
        assertEquals(1, fixture.ready.size());
        fixture.run();
        assertEquals(550, fixture.published.size());
        assertTrue(fixture.rows.isEmpty());
        assertTrue(fixture.ready.isEmpty());
    }

    @Test
    void publicationFailureAcknowledgesOnlyPublishedPrefixAndRetriesWithoutAnotherWake() {
        var fixture = new Fixture();
        fixture.add(1, 3);
        fixture.failPublish = 2L;
        fixture.wake();
        fixture.run();
        assertEquals(List.of(1L), fixture.published);
        assertEquals(List.of(2L, 3L), fixture.rows.stream().map(Pending::revision).toList());
        assertEquals(List.of(Duration.ofMillis(250)), fixture.delays);
        assertEquals(1.0, fixture.failureCount("publish"));
        fixture.wake(); // An arriving commit coalesces while the database/Redis circuit waits.
        assertTrue(fixture.ready.isEmpty());
        fixture.failPublish = 0L;
        fixture.retry();
        assertEquals(List.of(1L, 2L, 3L), fixture.published);
        assertTrue(fixture.rows.isEmpty());
        assertEquals(1L, fixture.metrics.get("sadafm.messaging.outbox.stage")
                .tags("stage", "publish", "outcome", "ok").timer().count());
    }

    @Test
    void readAndAcknowledgementFailuresBackOffAndRowsRemainReplayable() {
        var fixture = new Fixture();
        fixture.add(1, 1);
        fixture.failRead = true;
        fixture.wake();
        fixture.run();
        assertTrue(fixture.published.isEmpty());
        assertEquals(1.0, fixture.failureCount("read"));

        fixture.failRead = false;
        fixture.failAck = true;
        fixture.retry();
        assertEquals(List.of(1L), fixture.published);
        assertEquals(1, fixture.rows.size());
        assertEquals(1.0, fixture.failureCount("acknowledge"));
        assertEquals(List.of(Duration.ofMillis(250), Duration.ofMillis(500)), fixture.delays);

        fixture.failAck = false;
        fixture.retry();
        assertEquals(List.of(1L, 1L), fixture.published);
        assertTrue(fixture.rows.isEmpty());
    }

    @Test
    void diagnosticsReturnOnlyBoundedSqlStateNotExceptionText() {
        var bad = new SQLException("private host and payload", "SECRET-INVALID");
        bad.setNextException(new SQLException("private data", "08006"));
        assertEquals("08006", MessagingOutboxPublisher.sqlState(new IllegalStateException("some URL", bad)));
        assertEquals("none", MessagingOutboxPublisher.sqlState(new IllegalStateException("private URL")));
    }

    private static final class Fixture implements MessagingOutboxPublisher.Operations {
        private final ArrayDeque<Runnable> ready = new ArrayDeque<>();
        private final ArrayDeque<Runnable> backoff = new ArrayDeque<>();
        private final List<Duration> delays = new ArrayList<>();
        private final List<Pending> rows = new ArrayList<>();
        private final List<Long> published = new ArrayList<>();
        private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
        private final MessagingOutboxPublisher publisher = new MessagingOutboxPublisher(null, this,
                ready::add, (delay, task) -> { delays.add(delay); backoff.add(task); }, metrics);
        private final UUID user = UUID.randomUUID();
        private Runnable afterRead;
        private long failPublish;
        private boolean failRead;
        private boolean failAck;

        void wake() { publisher.wake(new MessagingOutboxWake()); }
        void run() { ready.remove().run(); }
        void retry() { backoff.remove().run(); run(); }
        void add(long from, long to) {
            LongStream.rangeClosed(from, to).mapToObj(revision -> new Pending(user, revision, false, null)).forEach(rows::add);
        }
        double failureCount(String stage) {
            return metrics.get("sadafm.messaging.outbox.failures").tag("stage", stage).counter().count();
        }

        @Override
        public List<Pending> pending() {
            if (failRead) throw databaseFailure();
            var snapshot = List.copyOf(rows.subList(0, Math.min(64, rows.size())));
            if (afterRead != null) {
                var completed = afterRead;
                afterRead = null;
                completed.run();
            }
            return snapshot;
        }

        @Override
        public void publish(List<Pending> events, Consumer<Pending> confirmed) {
            for (var event : events) {
                if (event.revision() == failPublish) throw new IllegalStateException("nonpublic connection detail");
                published.add(event.revision());
                confirmed.accept(event);
            }
        }

        @Override
        public void acknowledge(List<Pending> events) {
            if (failAck) throw databaseFailure();
            rows.removeAll(events);
        }

        private static IllegalStateException databaseFailure() {
            return new IllegalStateException("private details", new SQLException("private details", "08006"));
        }
    }
}
