package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingModels.MessagingContactPolicy;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessagingModels.UpdateMessagingPrivacyRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.messaging.service.MessagingSync;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.transaction.SynchronousTransactionManager;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class MessagingOutboxCommitTest extends ApiTestBase {
    @Inject MessagingSync sync;
    @Inject ConversationService conversations;
    @Inject JdbcOperations jdbc;
    @Inject SynchronousTransactionManager<Connection> transactions;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        return properties;
    }

    @Test
    void afterCommitWakeDrainsMultipleBatchesWithoutAdditionalUserTraffic() throws InterruptedException {
        register("sample");
        UUID user = id("sample");
        // Warm the DB/Redis worker before taking the measurement window.
        transactions.executeWrite(status -> { sync.changed(MessagingSync.Kind.READ_CHANGED, user); return null; });
        awaitPublished(user, 1);
        int limit = 192;
        // A single commit generates three full batches; one wake should drain all of them.
        transactions.executeWrite(status -> {
            for (int i = 0; i < limit; i++) sync.changed(MessagingSync.Kind.READ_CHANGED, user);
            assertEquals(1, publicationDelays(user).size(), "uncommitted revisions cannot be published yet");
            return null;
        });
        long commitReturned = System.nanoTime();
        var rows = awaitPublished(user, limit + 1);
        var measured = rows.stream().skip(1).sorted().toList();
        double median = measured.get(measured.size() / 2);
        double p95 = measured.get((int) Math.ceil(measured.size() * .95) - 1);
        System.out.printf(Locale.ROOT,
                "OUTBOX_LAB sample=%d ack_p50_ms=%.3f ack_p95_ms=%.3f post_commit_all_ms=%.3f%n", measured.size(),
                median, p95, (System.nanoTime() - commitReturned) / 1e6);
    }

    @Test
    void messageAndBothOutboxesCommitOrRollBackTogether() {
        register("sender");
        register("recipient");
        UUID sender = id("sender");
        UUID recipient = id("recipient");
        conversations.updatePrivacy(recipient, new UpdateMessagingPrivacyRequest(MessagingContactPolicy.ALLOW_REQUESTS));
        var request = new StartConversationRequest(recipient, UUID.randomUUID(), "Hello");
        var rolledBackMessage = new AtomicReference<UUID>();

        assertThrows(IllegalStateException.class, () -> transactions.executeWrite(status -> {
            var response = conversations.start(sender, request);
            rolledBackMessage.set(response.message().id());
            assertOutboxCounts(sender, recipient, response.message().id(), 2, 1);
            throw new IllegalStateException("rollback");
        }));
        assertNotNull(rolledBackMessage.get());
        assertOutboxCounts(sender, recipient, rolledBackMessage.get(), 0, 0);

        var committed = conversations.start(sender, request);
        assertOutboxCounts(sender, recipient, committed.message().id(), 2, 1);
        var retry = conversations.start(sender, request);
        assertEquals(committed.message().id(), retry.message().id());
        assertOutboxCounts(sender, recipient, committed.message().id(), 2, 1);
    }

    private void assertOutboxCounts(UUID sender, UUID recipient, UUID message, long events, long notices) {
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT (SELECT COUNT(*) FROM user_service.messaging_event_outbox
                            WHERE user_id IN (?, ?) AND kind = 'REQUEST_CREATED'),
                           (SELECT COUNT(*) FROM user_service.messaging_interruption_outbox
                            WHERE message_id = ? AND user_id = ? AND kind = 'REQUEST')
                    """)) {
                statement.setObject(1, sender);
                statement.setObject(2, recipient);
                statement.setObject(3, message);
                statement.setObject(4, recipient);
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(events, rows.getLong(1));
                    assertEquals(notices, rows.getLong(2));
                }
            }
            return null;
        });
    }

    private List<Double> awaitPublished(UUID user, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(12).toNanos();
        List<Double> observed;
        do {
            observed = publicationDelays(user);
            if (observed.size() >= expected) return observed;
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        fail("Expected " + expected + " published revisions, got " + observed.size());
        return observed;
    }

    private List<Double> publicationDelays(UUID user) {
        return jdbc.execute(connection -> {
            try (var query = connection.prepareStatement("""
                    SELECT EXTRACT(EPOCH FROM (published_at - created_at)) * 1000
                    FROM user_service.messaging_event_outbox WHERE user_id = ? AND published_at IS NOT NULL
                    ORDER BY revision
                    """)) {
                query.setObject(1, user);
                try (var rows = query.executeQuery()) {
                    var found = new ArrayList<Double>();
                    while (rows.next()) found.add(rows.getDouble(1));
                    return found;
                }
            }
        });
    }
}
