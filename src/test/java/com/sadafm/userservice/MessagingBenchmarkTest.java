package com.sadafm.userservice;

import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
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
        return properties;
    }

    /** Run only against a disposable PostgreSQL with pg_stat_statements preloaded. */
    @Test
    void establishedConversationSend() {
        register("alex");
        register("sam");
        jdbc.execute(connection -> {
            try (var statement = connection.createStatement()) {
                statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
                statement.execute("""
                        INSERT INTO user_service.user_preferences (user_id, preferences)
                        SELECT id, jsonb_build_object('privacy', jsonb_build_object('messagingContactPolicy', 'ALLOW_REQUESTS'))
                    FROM user_service.users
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
        jdbc.execute(connection -> {
            try (var statement = connection.createStatement()) {
                statement.execute("SELECT pg_stat_statements_reset()");
            }
            return null;
        });
        var nanos = new long[80];
        for (int i = 0; i < nanos.length; i++) {
            var request = new SendMessageRequest(UUID.randomUUID(), "Synthetic measure");
            long begin = System.nanoTime();
            conversations.send(sender, conversation, request);
            nanos[i] = System.nanoTime() - begin;
        }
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
        System.out.printf(Locale.ROOT, "MESSAGING_BENCH n=%d p50_ms=%.3f p95_ms=%.3f app_sql_calls=%d sql_per_send=%.2f%n",
                nanos.length, nanos[39] / 1e6, nanos[75] / 1e6, statements, statements / (double) nanos.length);
    }
}
