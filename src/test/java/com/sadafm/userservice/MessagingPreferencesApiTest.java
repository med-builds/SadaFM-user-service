package com.sadafm.userservice;

import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.transaction.SynchronousTransactionManager;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MessagingPreferencesApiTest extends ApiTestBase {
    private static final String PREFERENCES = "/api/v1/users/me/preferences";
    private static final String LEGACY = "/api/v1/conversations/privacy";

    @Inject List<UserStreamRefresh> streams;
    @Inject JdbcOperations jdbc;
    @Inject SynchronousTransactionManager<Connection> transactions;
    @Inject com.sadafm.userservice.preferences.service.MessagingPreferences preferences;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        return properties;
    }

    @Test
    void settingsAndLegacyEndpointsSharePolicyAndMessagingStillEnforcesIt() {
        register("alice");
        register("bob");
        var stream = streams.stream().filter(it -> "messaging.refresh".equals(it.eventName())).findFirst().orElseThrow();
        assertEquals("OFF", policy(get(PREFERENCES, "alice")));

        assertEquals(HttpStatus.NO_CONTENT,
                send(HttpRequest.PUT(LEGACY, Map.of("contactPolicy", "ALLOW_REQUESTS")), "alice").getStatus());
        assertEquals("ALLOW_REQUESTS", policy(get(PREFERENCES, "alice")));
        var revision = stream.revision(id("alice"));

        var changed = patch(PREFERENCES, "alice", Map.of(
                "privacy", Map.of("messagingContactPolicy", "MUTUALS", "showOnlineStatus", false)));
        assertEquals("MUTUALS", policy(changed));
        assertEquals(false, ((Map<?, ?>) changed.get("privacy")).get("showOnlineStatus"));
        assertEquals(revision + 1, stream.revision(id("alice")));
        assertEquals("MUTUALS", get(LEGACY, "alice").get("contactPolicy"));
        assertEquals("MUTUALS", policy(patch(PREFERENCES, "alice", Map.of("theme", "DARK"))));

        send(HttpRequest.DELETE(PREFERENCES), "alice");
        assertEquals("MUTUALS", policy(get(PREFERENCES, "alice")));
        var denied = assertThrows(HttpClientResponseException.class,
                () -> post("/api/v1/conversations", "bob", Map.of(
                        "recipientId", id("alice"), "clientMessageId", java.util.UUID.randomUUID(), "text", "Hello")));
        assertEquals(HttpStatus.FORBIDDEN, denied.getStatus());
    }

    @Test
    void forwardMigrationCopiesPolicyForNewAndExistingPreferenceDocuments() throws Exception {
        register("alice");
        register("bob");
        patch(PREFERENCES, "alice", Map.of(
                "theme", "DARK", "privacy", Map.of("showOnlineStatus", false)));
        // Simulate older documents that did not have this preference property.
        jdbc.execute(connection -> {
            try (var trim = connection.prepareStatement("""
                    UPDATE user_service.user_preferences
                    SET preferences = preferences #- '{privacy,messagingContactPolicy}'
                    WHERE user_id = ?
                    """);
                 var legacy = connection.prepareStatement("""
                    INSERT INTO user_service.messaging_account_policy (user_id, contact_policy) VALUES
                    (?, 'MUTUALS'), (?, 'ALLOW_REQUESTS')
                    """)) {
                trim.setObject(1, id("alice"));
                trim.executeUpdate();
                legacy.setObject(1, id("alice"));
                legacy.setObject(2, id("bob"));
                return legacy.executeUpdate();
            }
        });
        String migration;
        try (var input = getClass().getResourceAsStream(
                "/db/migration/V21__messaging_contact_policy_preferences.sql")) {
            migration = new String(java.util.Objects.requireNonNull(input).readAllBytes(), StandardCharsets.UTF_8);
        }
        jdbc.execute(connection -> {
            try (var statement = connection.createStatement()) {
                return statement.executeUpdate(migration);
            }
        });
        var alice = get(PREFERENCES, "alice");
        assertEquals("DARK", alice.get("theme"));
        assertEquals(false, ((Map<?, ?>) alice.get("privacy")).get("showOnlineStatus"));
        assertEquals("MUTUALS", policy(alice));
        assertEquals("ALLOW_REQUESTS", policy(get(PREFERENCES, "bob")));
        patch(PREFERENCES, "bob", Map.of("privacy", Map.of("messagingContactPolicy", "OFF")));
        assertEquals("OFF", get(LEGACY, "bob").get("contactPolicy"));
    }

    @Test
    void aConcurrentSendWaitsForPrivacyCommitAndChecksTheNewPolicy() throws Exception {
        register("alice");
        register("bob");
        patch(PREFERENCES, "alice", Map.of("privacy", Map.of("messagingContactPolicy", "ALLOW_REQUESTS")));
        var launched = new CountDownLatch(1);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var sending = transactions.executeWrite(status -> {
                preferences.updateContactPolicy(id("alice"),
                        com.sadafm.userservice.preferences.service.MessagingContactPolicy.OFF);
                var result = executor.submit(() -> {
                    launched.countDown();
                    var denied = assertThrows(HttpClientResponseException.class,
                            () -> post("/api/v1/conversations", "bob", Map.of(
                                    "recipientId", id("alice"), "clientMessageId", UUID.randomUUID(), "text", "Hello")));
                    return denied.getStatus();
                });
                try {
                    org.junit.jupiter.api.Assertions.assertTrue(launched.await(3, TimeUnit.SECONDS));
                    assertThrows(TimeoutException.class, () -> result.get(300, TimeUnit.MILLISECONDS));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return result;
            });
            assertEquals(HttpStatus.FORBIDDEN, sending.get(5, TimeUnit.SECONDS));
        }
    }

    private static Object policy(Map<String, Object> preferences) {
        return ((Map<?, ?>) preferences.get("privacy")).get("messagingContactPolicy");
    }
}
