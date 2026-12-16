package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

@EnabledIfEnvironmentVariable(named = "SADAFM_MESSAGING_BENCHMARK", matches = "true")
class MessagingBenchmarkTest extends ApiTestBase {
    @Inject ConversationService conversations;
    @Inject JdbcOperations jdbc;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        properties.put("sadafm.messaging.admission.sender-limit", "200");
        properties.put("sadafm.messaging.admission.pair-limit", "200");
        properties.put("sadafm.messaging.admission.inbound-limit", "200");
        properties.put("sadafm.messaging.admission.distinct-limit", "20");
        return properties;
    }

    /** Run only against a disposable PostgreSQL with pg_stat_statements preloaded. */
    @Test
    void establishedConversationSend() throws Exception {
        register("alex");
        register("sam");
        jdbc.execute(connection -> {
            try (var statement = connection.createStatement()) {
                statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
                statement.execute("""
                        INSERT INTO user_service.messaging_account_policy (user_id, contact_policy)
                        SELECT id, 'ALLOW_REQUESTS' FROM user_service.users
                        """);
            }
            return null;
        });
        var sender = id("alex");
        var recipient = id("sam");
        var conversation = conversations.start(sender, new StartConversationRequest(recipient, UUID.randomUUID(), "Warmup"))
                .conversationId();
        conversations.acceptRequest(recipient, conversation);
        for (int i = 0; i < 10; i++) {
            conversations.send(sender, conversation, new SendMessageRequest(UUID.randomUUID(), "Warmup"));
        }
        measure("service", () -> conversations.send(sender, conversation, new SendMessageRequest(UUID.randomUUID(), "Synthetic measure")));
        try (var client = java.net.http.HttpClient.newHttpClient(); var socket = connectSocket(client, "alex")) {
            Runnable send = () -> {
                try {
                    var frame = socket.command("SEND", conversation, "send",
                            Map.of("clientMessageId", UUID.randomUUID(), "text", "Socket measure"));
                    if (statusOf(frame) != 201) throw new AssertionError("Send failed: " + statusOf(frame));
                } catch (Exception failure) {
                    throw new AssertionError(failure);
                }
            };
            for (int i = 0; i < 10; i++) send.run();
            measure("websocket", send);
        }
    }

    private void measure(String path, Runnable send) {
        jdbc.execute(connection -> {
            try (var statement = connection.createStatement()) {
                statement.execute("SELECT pg_stat_statements_reset()");
            }
            return null;
        });
        var nanos = new long[80];
        for (int i = 0; i < nanos.length; i++) {
            long begin = System.nanoTime();
            send.run();
            nanos[i] = System.nanoTime() - begin;
        }
        // Global counters on the disposable database may include concurrent outbox work.
        long statements = jdbc.execute(connection -> {
            try (var query = connection.prepareStatement("""
                    SELECT COALESCE(SUM(calls),0) FROM pg_stat_statements
                    WHERE query ILIKE '%user_service.%'
                    AND query NOT SIMILAR TO '(SELECT user_id, revision FROM |UPDATE |DELETE FROM )user_service.messaging_event_outbox%'
                    """); var rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        });
        Arrays.sort(nanos);
        System.out.printf(Locale.ROOT, "MESSAGING_BENCH path=%s n=%d p50_ms=%.3f p95_ms=%.3f observed_sql_calls=%d observed_sql_per_send=%.2f%n",
                path, nanos.length, nanos[39] / 1e6, nanos[75] / 1e6, statements, statements / (double) nanos.length);
    }
}
