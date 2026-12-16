package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import com.sadafm.userservice.messaging.service.MessagingNoticeEligibility;
import com.sadafm.userservice.shared.realtime.MessagingPushNotice;
import com.sadafm.userservice.shared.realtime.MessagingPushDispatcher;
import io.micrometer.core.instrument.MeterRegistry;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.propagation.PropagatedContext;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.TaskScheduler;
import io.micronaut.scheduling.annotation.Scheduled;
import io.micronaut.transaction.annotation.TransactionalEventListener;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@Slf4j
class MessagingNoticePublisher {
    private static final String CLAIM = """
            WITH next_job AS (
                SELECT message_id FROM user_service.messaging_interruption_outbox
                 WHERE finished_at IS NULL AND (claimed_until IS NULL OR claimed_until < CURRENT_TIMESTAMP)
                   AND created_at > CURRENT_TIMESTAMP - INTERVAL '2 minutes'
                 ORDER BY created_at, message_id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE user_service.messaging_interruption_outbox j
               SET claim_id = ?, claimed_until = CURRENT_TIMESTAMP + INTERVAL '30 seconds'
              FROM next_job WHERE j.message_id = next_job.message_id
             RETURNING j.message_id, j.user_id, j.kind,
                       j.created_at <= CURRENT_TIMESTAMP - INTERVAL '2 seconds' AS push_ready,
                       (EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP - j.created_at)) * 1000)::bigint AS age_ms
            """;

    private final JdbcOperations jdbc;
    private final RedisMessagingActivity activity;
    private final MessagingNoticeEligibility eligibility;
    private final MessagingRedisSignals signals;
    private final MessagingPushDispatcher push;
    private final TaskScheduler scheduler;
    private final MeterRegistry metrics;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean pending = new AtomicBoolean();
    private final AtomicBoolean graceScheduled = new AtomicBoolean();
    private final ExecutorService executor;

    MessagingNoticePublisher(JdbcOperations jdbc, RedisMessagingActivity activity, MessagingNoticeEligibility eligibility,
                            MessagingRedisSignals signals, MessagingPushDispatcher push, TaskScheduler scheduler,
                            MeterRegistry metrics, @Named(TaskExecutors.VIRTUAL) ExecutorService executor) {
        this.jdbc = jdbc;
        this.activity = activity;
        this.eligibility = eligibility;
        this.signals = signals;
        this.push = push;
        this.scheduler = scheduler;
        this.metrics = metrics;
        this.executor = executor;
    }

    @TransactionalEventListener(TransactionalEventListener.TransactionPhase.AFTER_COMMIT)
    void wake(MessagingNoticeOutboxWake ignored) {
        scheduleDrain();
    }

    @Scheduled(fixedDelay = "${sadafm.messaging.notice.recovery-interval:15s}")
    void scheduleDrain() {
        pending.set(true);
        if (!running.compareAndSet(false, true)) return;
        try {
            // The committing request may still carry its JDBC context. The worker owns its own.
            executor.execute(PropagatedContext.empty().wrap(this::runDrain));
        } catch (RejectedExecutionException shuttingDown) {
            running.set(false);
        }
    }

    private void runDrain() {
        try {
            pending.set(false);
            drain();
        } catch (RuntimeException failure) {
            log.warn("Private message notice worker deferred ({})", failure.getClass().getSimpleName());
        } finally {
            running.set(false);
            if (pending.get()) scheduleDrain();
        }
    }

    private void drain() {
        for (int i = 0; i < 32; i++) {
            var job = claim();
            if (job.isEmpty()) return;
            try {
                deliver(job.get());
            } catch (RuntimeException failure) {
                // A failed preflight claim is retried once the short lease expires, within the freshness window.
                log.warn("Private message notice deferred ({})", failure.getClass().getSimpleName());
            }
        }
        pending.set(true);
    }

    private void deliver(Job job) {
        var candidate = eligibility.eligible(job.userId(), job.messageId(), job.kind());
        if (candidate.isEmpty()) {
            if (finish(job)) recordDecision(job, "ineligible");
            return;
        }
        var notice = candidate.get();
        var attention = activity.attention(job.userId(), notice.conversationId());

        if (!attention.foreground() && !job.pushReady()) {
            postponeForPushGrace(job);
            return;
        }

        // Commit the attempt BEFORE interruption: avoid duplicate external sends after an ambiguous crash/timeout.
        // If a worker dies after committing, the normal sync/inbox still delivers the message, but not the cue.
        if (!finish(job)) return;
        if (attention.alreadyCovered()) {
            recordDecision(job, "already_covered");
            return;
        }
        if (attention.foreground()) {
            recordDecision(job, "foreground_attempt");
            signals.publishNotice(job.userId(), attention.voiceActive() ? notice.withoutSound() : notice);
        } else {
            recordDecision(job, "background_attempt");
            var pushNotice = new MessagingPushNotice(notice.id(), job.userId(), notice.conversationId(),
                    MessagingPushNotice.Kind.valueOf(notice.kind().name()));
            push.sendMessagingNotice(pushNotice, () ->
                    eligibility.eligible(job.userId(), job.messageId(), job.kind()).isPresent()
                    && !activity.attention(job.userId(), notice.conversationId()).foreground());
        }
    }

    private void recordDecision(Job job, String result) {
        metrics.counter("sadafm.messaging.notice.decisions", "result", result).increment();
        metrics.timer("sadafm.messaging.notice.queue_delay", "result", result)
                .record(Duration.ofMillis(Math.max(0, job.ageMs())));
    }

    private void postponeForPushGrace(Job job) {
        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    UPDATE user_service.messaging_interruption_outbox
                       SET claimed_until = created_at + INTERVAL '2 seconds'
                     WHERE message_id = ? AND claim_id = ? AND finished_at IS NULL
                    """)) {
                stmt.setObject(1, job.messageId());
                stmt.setObject(2, job.claimId());
                return stmt.executeUpdate();
            }
        });
        if (graceScheduled.compareAndSet(false, true)) {
            try {
                scheduler.schedule(Duration.ofSeconds(2), (Runnable) () -> {
                    graceScheduled.set(false);
                    scheduleDrain();
                });
            } catch (RejectedExecutionException shuttingDown) {
                graceScheduled.set(false);
            }
        }
    }

    @Scheduled(fixedDelay = "1h")
    void retain() {
        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    DELETE FROM user_service.messaging_interruption_outbox
                    WHERE message_id IN (
                        SELECT message_id FROM user_service.messaging_interruption_outbox
                        WHERE created_at < CURRENT_TIMESTAMP - INTERVAL '24 hours'
                        ORDER BY created_at LIMIT 10000
                    )
                    """)) {
                return stmt.executeUpdate();
            }
        });
    }

    private Optional<Job> claim() {
        UUID claimId = UUID.randomUUID();
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement(CLAIM)) {
                stmt.setObject(1, claimId);
                try (var rows = stmt.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    return Optional.of(new Job(rows.getObject(1, UUID.class), rows.getObject(2, UUID.class),
                            MessagingNotice.Kind.valueOf(rows.getString(3)), claimId, rows.getBoolean(4), rows.getLong(5)));
                }
            }
        });
    }

    private boolean finish(Job job) {
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    UPDATE user_service.messaging_interruption_outbox SET finished_at = CURRENT_TIMESTAMP
                     WHERE message_id = ? AND claim_id = ? AND finished_at IS NULL
                    """)) {
                stmt.setObject(1, job.messageId());
                stmt.setObject(2, job.claimId());
                return stmt.executeUpdate() == 1;
            }
        });
    }

    private record Job(UUID messageId, UUID userId, MessagingNotice.Kind kind, UUID claimId, boolean pushReady, long ageMs) {}
}
