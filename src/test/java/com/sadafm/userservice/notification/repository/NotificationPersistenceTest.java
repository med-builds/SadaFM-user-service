package com.sadafm.userservice.notification.repository;

import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.service.NotificationService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.exceptions.DataAccessException;
import io.micronaut.http.HttpRequest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micronaut.transaction.SynchronousTransactionManager;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NotificationPersistenceTest extends ApiTestBase {
    @Inject
    NotificationBulkRepository bulk;

    @Inject
    NotificationService service;

    @Inject
    SynchronousTransactionManager<Connection> transactions;

    @BeforeEach
    void clearDispatchClaims() throws SQLException {
        transactions.executeWrite(status -> {
            try (Statement statement = status.getConnection().createStatement()) {
                return statement.executeUpdate("DELETE FROM notifications_schema.dispatch_claims");
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        });
    }

    @Test
    void retriesAfterInsertRollbackAndDeduplicatesAfterCommit() {
        var recipients = List.of(UUID.randomUUID(), UUID.randomUUID());
        UUID actor = UUID.randomUUID();
        UUID room = UUID.randomUUID();
        assertThrows(DataAccessException.class, () -> insert(recipients, actor, room, "x".repeat(121)));
        assertEquals(2, insert(recipients, actor, room, "Host is live").size());
        assertTrue(insert(recipients, actor, room, "Host is live").isEmpty());
    }

    @Test
    void rechecksAMuteAfterRecipientSelectionAndReleasesUnsentClaim() {
        register("host");
        register("alice");
        follow("alice", "host");
        var selectedBeforeMute = List.of(id("alice"));
        UUID room = UUID.randomUUID();
        String path = userPath("host", "/follow/live-notifications");

        patchLiveAlerts(path, true);
        var skipped = bulk.insertBatch(selectedBeforeMute, id("host"), "Host", null, NotificationType.HOST_WENT_LIVE,
                room, "Host is live", null, Instant.now(), Duration.ofMinutes(30));
        assertTrue(skipped.insertedIds().isEmpty());
        assertEquals(false, skipped.deduplicated());

        patchLiveAlerts(path, false);
        assertEquals(1, insert(selectedBeforeMute, id("host"), room, "Host is live").size());
    }

    private void patchLiveAlerts(String path, boolean muted) {
        send(HttpRequest.PATCH(path, Map.of("muted", muted)), "alice");
    }

    @Test
    void unreadCountTracksDatabaseChangesWithoutRedis() {
        var recipient = UUID.randomUUID();
        var first = insert(List.of(recipient), UUID.randomUUID(), UUID.randomUUID(), "First").get(recipient);
        insert(List.of(recipient), UUID.randomUUID(), UUID.randomUUID(), "Second");
        assertEquals(2, service.unreadCount(recipient));

        service.markRead(recipient, first);
        assertEquals(1, service.unreadCount(recipient));
        service.clearNotifications(recipient, "unread");
        assertEquals(0, service.unreadCount(recipient));

        insert(List.of(recipient), UUID.randomUUID(), UUID.randomUUID(), "Third");
        service.markAllRead(recipient);
        assertEquals(0, service.unreadCount(recipient));
    }

    @Test
    void roomInvitationClaimRollsBackOnFailureAndAllowsOnlyOneConcurrentInviter() throws Exception {
        register("host");
        register("alice");
        register("bob");
        var room = UUID.randomUUID();
        var recipient = id("alice");
        assertThrows(DataAccessException.class,
                () -> invite(room, id("host"), recipient, "x".repeat(121)));

        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> {
                start.await();
                return invite(room, id("host"), recipient, "Host invite");
            });
            var second = pool.submit(() -> {
                start.await();
                return invite(room, id("bob"), recipient, "Bob invite");
            });
            start.countDown();
            assertEquals(1, first.get().insertedIds().size() + second.get().insertedIds().size());
        }

        service.clearNotifications(recipient, "all");
        assertTrue(invite(room, id("host"), recipient, "Repeated invite").deduplicated());
        assertEquals(1, invite(UUID.randomUUID(), id("host"), recipient, "Different room").insertedIds().size());
        assertEquals(1, invite(room, id("host"), id("bob"), "Different recipient").insertedIds().size());
    }

    private NotificationStore.BatchInsertResult invite(UUID room, UUID actor, UUID recipient, String title) {
        return bulk.insertBatch(List.of(recipient), actor, null, null, NotificationType.ROOM_DIRECT_INVITE,
                room, title, null, Instant.now(), Duration.ofMinutes(5));
    }

    private Map<UUID, UUID> insert(List<UUID> recipients, UUID actor, UUID room, String title) {
        return bulk.insertBatch(recipients, actor, "Host", null, NotificationType.HOST_WENT_LIVE,
                room, title, null, Instant.now(), Duration.ofMinutes(30)).insertedIds();
    }
}
