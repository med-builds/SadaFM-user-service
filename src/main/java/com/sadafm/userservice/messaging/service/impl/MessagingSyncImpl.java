package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.service.MessagingSync;
import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.core.annotation.Nullable;
import reactor.core.publisher.Flux;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.transaction.TransactionDefinition;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;

import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingSyncImpl implements MessagingSync, UserStreamRefresh {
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

    private static final String MESSAGE_WRITE = """
            WITH notice AS (
                INSERT INTO user_service.messaging_interruption_outbox (message_id, user_id, kind)
                VALUES (?, ?, ?)
                ON CONFLICT (message_id) DO NOTHING
            ),
            """ + REVISION_WRITE;

    @Override
    @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
    public void changed(Kind kind, UUID... recipients) {
        if (recipients.length == 0) return;
        writeChanges(kind, null, null, null, recipients);
    }

    @Override
    @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
    public void messageCreated(Kind kind, UUID conversationId, UUID messageId, UUID senderId, UUID recipientId) {
        writeChanges(kind, kind == Kind.MESSAGE_CREATED ? conversationId : null, messageId, recipientId, senderId, recipientId);
        noticePublisher.publishEvent(new MessagingNoticeOutboxWake());
    }

    private void writeChanges(Kind kind, @Nullable UUID conversationId, @Nullable UUID messageId,
                              @Nullable UUID noticeRecipient,
                              UUID... recipients) {
        boolean withNotice = messageId != null;
        jdbc.execute(connection -> {
            var ids = connection.createArrayOf("uuid", recipients);
            try (var statement = connection.prepareStatement(withNotice ? MESSAGE_WRITE : "WITH " + REVISION_WRITE)) {
                int parameter = 1;
                if (withNotice) {
                    statement.setObject(parameter++, messageId);
                    statement.setObject(parameter++, noticeRecipient);
                    statement.setString(parameter++, kind == Kind.REQUEST_CREATED ? "REQUEST" : "MESSAGE");
                }
                statement.setArray(parameter++, ids);
                statement.setString(parameter++, kind.name());
                statement.setObject(parameter, conversationId);
                return statement.executeUpdate();
            } finally {
                ids.free();
            }
        });
        publisher.publishEvent(new MessagingOutboxWake());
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
    public String eventName() {
        return "messaging.refresh";
    }
}
