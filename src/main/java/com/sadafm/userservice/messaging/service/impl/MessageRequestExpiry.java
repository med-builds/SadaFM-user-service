package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.service.MessagingSync;
import io.micronaut.context.annotation.Requires;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.scheduling.annotation.Scheduled;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.Clock;
import java.time.ZoneOffset;
import java.util.LinkedHashSet;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
class MessageRequestExpiry {
    private final JdbcOperations jdbc;
    private final Clock clock;
    private final MessagingSync sync;

    @Scheduled(fixedDelay = "1m", initialDelay = "1m")
    @Transactional
    void reconcile() {
        var now = clock.instant().atOffset(ZoneOffset.UTC);
        var recipients = jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    WITH candidates AS (
                        SELECT request.conversation_id
                        FROM user_service.message_request request
                        JOIN user_service.conversation conversation ON conversation.id = request.conversation_id
                        JOIN user_service.social_pair_guards guard ON guard.user_low = conversation.user_low
                                                                  AND guard.user_high = conversation.user_high
                        WHERE request.status = 'PENDING' AND request.expires_at <= ?
                          AND conversation.status = 'PENDING'
                        ORDER BY request.expires_at, request.conversation_id
                        LIMIT 64
                        FOR UPDATE OF guard SKIP LOCKED
                    ), expired AS (
                        UPDATE user_service.message_request request
                        SET status = 'EXPIRED', responded_at = ?
                        FROM candidates WHERE request.conversation_id = candidates.conversation_id
                          AND request.status = 'PENDING' AND request.expires_at <= ?
                        RETURNING request.conversation_id, request.requester_id, request.recipient_id
                    ), closed AS (
                        UPDATE user_service.conversation conversation
                        SET status = 'CLOSED', updated_at = ?
                        FROM expired WHERE conversation.id = expired.conversation_id AND conversation.status = 'PENDING'
                        RETURNING expired.requester_id, expired.recipient_id
                    )
                    SELECT requester_id, recipient_id FROM closed
                    """)) {
                for (int index = 1; index <= 4; index++) statement.setObject(index, now);
                try (var rows = statement.executeQuery()) {
                    var ids = new LinkedHashSet<UUID>();
                    while (rows.next()) {
                        ids.add(rows.getObject(1, UUID.class));
                        ids.add(rows.getObject(2, UUID.class));
                    }
                    return ids;
                }
            }
        });
        if (!recipients.isEmpty()) sync.changed(MessagingSync.Kind.REQUEST_CHANGED, recipients.toArray(UUID[]::new));
    }
}
