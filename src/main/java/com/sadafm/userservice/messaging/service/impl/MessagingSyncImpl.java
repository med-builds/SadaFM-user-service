package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.service.MessagingSync;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.ApplicationEventPublisher;
import reactor.core.publisher.Flux;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.transaction.TransactionDefinition;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;

import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingSyncImpl implements MessagingSync {
    private final JdbcOperations jdbc;

    private final ApplicationEventPublisher<MessagingOutboxWake> publisher;
    private final MessagingRedisSignals signals;
    private final ApplicationEventPublisher<MessagingNoticeOutboxWake> noticePublisher;

    MessagingSyncImpl(JdbcOperations jdbc, ApplicationEventPublisher<MessagingOutboxWake> publisher,
                      MessagingRedisSignals signals, ApplicationEventPublisher<MessagingNoticeOutboxWake> noticePublisher) {
        this.jdbc = jdbc;
        this.publisher = publisher;
        this.signals = signals;
        this.noticePublisher = noticePublisher;
    }

    private static final String REVISION_WRITE = """
            changed AS (
                INSERT INTO user_service.messaging_sync_revision AS sync (user_id, revision)
                SELECT DISTINCT recipient, 1 FROM unnest(?::uuid[]) AS ids(recipient) ORDER BY recipient
                ON CONFLICT (user_id) DO UPDATE SET revision = sync.revision + 1
                RETURNING user_id, revision
            )
            INSERT INTO user_service.messaging_event_outbox (user_id, revision, kind, conversation_id)
            SELECT user_id, revision, ?, ? FROM changed
            """;

    @Override
    @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
    public void changed(Kind kind, UUID... recipients) {
        if (recipients.length == 0) return;
        jdbc.execute(connection -> {
            var ids = connection.createArrayOf("uuid", recipients);
            try (var statement = connection.prepareStatement("WITH " + REVISION_WRITE)) {
                statement.setArray(1, ids);
                statement.setString(2, kind.name());
                statement.setNull(3, java.sql.Types.OTHER);
                return statement.executeUpdate();
            } finally {
                ids.free();
            }
        });
        revisionPersisted();
    }

    @Override
    @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
    public void revisionPersisted() {
        publisher.publishEvent(new MessagingOutboxWake());
    }

    @Override
    @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
    public void messagePersisted() {
        revisionPersisted();
        noticePublisher.publishEvent(new MessagingNoticeOutboxWake());
    }

    @Override
    public Flux<LiveRevision> liveRevisions(UUID userId) {
        return signals.liveRevisions(userId);
    }

    @Override
    public long revision(UUID userId) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT revision FROM user_service.messaging_sync_revision WHERE user_id = ?")) {
                statement.setObject(1, userId);
                try (var rows = statement.executeQuery()) {
                    return rows.next() ? rows.getLong(1) : 0L;
                }
            }
        });
    }

    @Override
    public Flux<MessagingNotice> liveNotices(UUID userId) {
        return signals.liveNotices(userId);
    }
}
