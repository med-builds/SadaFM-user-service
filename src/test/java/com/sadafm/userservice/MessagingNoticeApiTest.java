package com.sadafm.userservice;

import com.sadafm.userservice.messaging.service.MessagingNoticeEligibility;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class MessagingNoticeApiTest extends ApiTestBase {
    private static final String CHAT = "/api/v1/conversations";
    @Inject MessagingNoticeEligibility eligibility;
    @Inject JdbcOperations jdbc;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        properties.put("sadafm.messaging.admission.window", "1m");
        properties.put("sadafm.messaging.admission.sender-limit", "50");
        properties.put("sadafm.messaging.admission.pair-limit", "30");
        properties.put("sadafm.messaging.admission.distinct-limit", "20");
        properties.put("sadafm.messaging.admission.inbound-limit", "30");
        return properties;
    }

    @Test
    void committedRequestNotifiesOnlyRecipientAndIsNotAnAlertOrReplayCursor() throws Exception {
        register("notice_sender");
        register("notice_recipient");
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.PUT(CHAT + "/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), "notice_recipient").getStatus());
        var initialAlerts = alertUnreadCount();
        var visible = UUID.randomUUID();
        var hidden = UUID.randomUUID();
        lease(visible, true);
        lease(hidden, true);
        lease(hidden, false);

        var endpoint = "/api/v1/notifications/stream";
        var auth = withDpop(HttpRequest.GET(endpoint), "notice_recipient");
        try (var client = HttpClient.newHttpClient(); var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var stream = client.send(java.net.http.HttpRequest.newBuilder(URI.create(baseUrl() + endpoint))
                    .header("Accept", "text/event-stream")
                    .header("Authorization", auth.getHeaders().get("Authorization"))
                    .header("DPoP", auth.getHeaders().get("DPoP"))
                    .timeout(Duration.ofSeconds(8)).GET().build(), HttpResponse.BodyHandlers.ofInputStream());
            assertEquals(200, stream.statusCode());
            try (var reader = new java.io.BufferedReader(new java.io.InputStreamReader(stream.body()))) {
                assertTrue(executor.submit(reader::readLine).get(4, TimeUnit.SECONDS).contains("connected"));
                // Allow the initial snapshot to finish before publishing the fresh message.
                assertTrue(executor.submit(() -> {
                    boolean refresh = false;
                    boolean live = false;
                    for (String line; (line = reader.readLine()) != null;) {
                        if (line.isEmpty()) {
                            if (refresh && !live) return true;
                            refresh = live = false;
                        } else if (line.startsWith("event:")) {
                            refresh = line.substring(6).trim().equals("messaging.refresh");
                        } else if (line.startsWith(":")) {
                            live = line.substring(1).trim().startsWith("live");
                        }
                    }
                    return false;
                }).get(5, TimeUnit.SECONDS));
                var body = Map.of("recipientId", id("notice_recipient"), "clientMessageId", UUID.randomUUID(), "text", "Secret text");
                var started = post(CHAT, "notice_sender", body);
                var message = (Map<?, ?>) started.get("message");
                var messageId = UUID.fromString((String) message.get("id"));
                String notice = executor.submit(() -> {
                    boolean inNotice = false;
                    boolean markedLive = false;
                    boolean inRefresh = false;
                    boolean sawLiveRefresh = false;
                    String noticeData = "";
                    for (String line; (line = reader.readLine()) != null;) {
                        if (line.isEmpty()) {
                            sawLiveRefresh |= inRefresh && markedLive;
                            inNotice = inRefresh = markedLive = false;
                            if (!noticeData.isEmpty() && sawLiveRefresh) return noticeData;
                        } else if (line.startsWith(":") && line.substring(1).trim().startsWith("live")) {
                            markedLive = true;
                        } else if (line.startsWith("event:")) {
                            var event = line.substring(6).trim();
                            inNotice = event.equals("messaging.notice");
                            inRefresh = event.equals("messaging.refresh");
                        } else if (inNotice && line.startsWith("id:")) {
                            fail("Ephemeral event must not modify the replay cursor");
                        } else if (inNotice && line.startsWith("data:")) {
                            noticeData = line;
                        }
                    }
                    return "";
                }).get(8, TimeUnit.SECONDS);
                assertTrue(notice.contains(messageId.toString()));
                assertTrue(notice.contains("REQUEST"));
                assertFalse(notice.contains("Secret text"));
                assertFalse(notice.contains("notice_sender"));
                assertTrue(eligibility.eligible(id("notice_sender"), messageId).isEmpty());
                assertEquals(initialAlerts, alertUnreadCount());

                // A retry preserves the event identity and leaves just one outbox row.
                assertEquals(messageId.toString(), ((Map<?, ?>) post(CHAT, "notice_sender", body).get("message")).get("id"));
                assertEquals(1L, jdbc.execute(c -> {
                    try (var stmt = c.prepareStatement("""
                            SELECT count(*) FROM user_service.messaging_interruption_outbox WHERE message_id = ?
                            """)) {
                        stmt.setObject(1, messageId);
                        try (var rows = stmt.executeQuery()) {
                            rows.next();
                            return rows.getLong(1);
                        }
                    }
                }).longValue());
            }
        }
    }

    @Test
    void requestNoticeEligibilityHonorsCurrentPreferencesQuietHoursAndSeenState() {
        register("notice_sender");
        register("notice_recipient");
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.PUT(CHAT + "/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), "notice_recipient").getStatus());
        var started = post(CHAT, "notice_sender",
                Map.of("recipientId", id("notice_recipient"), "clientMessageId", UUID.randomUUID(), "text", "Hello"));
        var message = (Map<?, ?>) started.get("message");
        var messageId = UUID.fromString((String) message.get("id"));
        var conversationId = UUID.fromString((String) started.get("conversationId"));
        var recipient = id("notice_recipient");
        assertFalse(eligibility.eligible(recipient, messageId).orElseThrow().previewAllowed());

        String preferences = "/api/v1/users/me/preferences";
        patch(preferences, "notice_recipient", Map.of("notifications", Map.of("messageRequests", false)));
        assertTrue(eligibility.eligible(recipient, messageId).isEmpty());

        // Cover the actual database time in a valid short window, including a midnight wrap.
        var now = java.time.LocalTime.now(java.time.Clock.systemUTC()).truncatedTo(java.time.temporal.ChronoUnit.MINUTES);
        patch(preferences, "notice_recipient", Map.of("notifications", Map.of("messageRequests", true,
                "quietHours", Map.of("start", now.minusMinutes(2).withNano(0).toString(),
                        "end", now.plusMinutes(2).withNano(0).toString(), "timezone", "UTC"))));
        assertTrue(eligibility.eligible(recipient, messageId).isEmpty());

        var enabled = new java.util.HashMap<String, Object>();
        enabled.put("quietHours", null);
        enabled.put("messagePreviews", true);
        patch(preferences, "notice_recipient", Map.of("notifications", enabled));
        assertTrue(eligibility.eligible(recipient, messageId).orElseThrow().previewAllowed());

        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    UPDATE user_service.message_request SET seen_at = CURRENT_TIMESTAMP
                     WHERE conversation_id = ? AND recipient_id = ?
                    """)) {
                stmt.setObject(1, conversationId);
                stmt.setObject(2, recipient);
                return stmt.executeUpdate();
            }
        });
        assertTrue(eligibility.eligible(recipient, messageId).isEmpty());
    }

    private long alertUnreadCount() {
        return ((Number) get("/api/v1/notifications/unread-count", "notice_recipient").get("count")).longValue();
    }

    private void lease(UUID clientId, boolean foreground) {
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.PUT(CHAT + "/notification-activity",
                Map.of("clientId", clientId, "foreground", foreground, "surface", "OTHER", "voice", "NONE")),
                "notice_recipient").getStatus());
    }
}
