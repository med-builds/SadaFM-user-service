package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingService.MessagingSync;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;

import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessagingRealtimeDeliveryTest extends ApiTestBase {
    private static final String CHAT = "/api/v1/conversations";
    private static final String SENDER = "realtime_sender";
    private static final String RECIPIENT = "realtime_receiver";
    @Inject MessagingSync refresh;

    @Override
    public Map<String, String> getProperties() {
        var config = super.getProperties();
        config.put("sadafm.messaging.enabled", "true");
        config.put("sadafm.messaging.admission.window", "1m");
        config.put("sadafm.messaging.admission.sender-limit", "50");
        config.put("sadafm.messaging.admission.pair-limit", "30");
        config.put("sadafm.messaging.admission.distinct-limit", "20");
        config.put("sadafm.messaging.admission.inbound-limit", "30");
        return config;
    }

    @Test
    void committedMessagesReachBothAuthenticatedSocketsAndCanBeReadImmediately(TestReporter reporter) throws Exception {
        register(SENDER);
        register(RECIPIENT);
        send(HttpRequest.PUT(CHAT + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), RECIPIENT);
        var started = startChat(SENDER, Map.of("recipientId", id(RECIPIENT),
                "clientMessageId", UUID.randomUUID(), "text", "Request"));
        var conversation = started.get("conversationId");
        send(HttpRequest.POST("/api/v1/message-requests/" + conversation + "/accept", Map.of()), RECIPIENT);
        var deliveryMillis = new ArrayList<Long>();
        try (var client = HttpClient.newHttpClient();
             var sender = connectSocket(client, SENDER);
             var senderTab = connectSocket(client, SENDER);
             var recipient = connectSocket(client, RECIPIENT)) {
            long senderRevision = refresh.revision(id(SENDER));
            long recipientRevision = refresh.revision(id(RECIPIENT));
            for (int i = 0; i < 10; i++) {
                long begin = System.nanoTime();
                var result = sender.command("SEND", conversation, "send",
                        Map.of("clientMessageId", UUID.randomUUID(), "text", "Local message " + i));
                assertEquals(201, statusOf(result));
                long senderExpected = ++senderRevision;
                var senderEvent = senderTab.next(frame -> "revision".equals(frame.get("type"))
                        && ((Number) frame.get("revision")).longValue() >= senderExpected);
                assertEquals(senderExpected, ((Number) senderEvent.get("revision")).longValue());
                assertEquals(conversation, senderEvent.get("conversationId"));
                long expected = ++recipientRevision;
                var received = recipient.next(frame -> "revision".equals(frame.get("type"))
                        && ((Number) frame.get("revision")).longValue() >= expected);
                assertEquals(expected, ((Number) received.get("revision")).longValue());
                assertEquals(conversation, received.get("conversationId"));
                deliveryMillis.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin));
                var saved = ((Map<?, ?>) ((Map<?, ?>) result.get("body")).get("message")).get("id");
                var history = (List<?>) get(CHAT + "/" + conversation + "/messages", RECIPIENT).get("messages");
                assertTrue(history.stream().anyMatch(row -> saved.equals(((Map<?, ?>) row).get("id"))));
            }
        }
        reporter.publishEntry("socket send to recipient revision, ms", deliveryMillis.toString());
    }

    @Test
    void mutePropagatesToBothAuthenticatedSessionsOfTheCurrentMember() throws Exception {
        register(SENDER);
        register(RECIPIENT);
        send(HttpRequest.PUT(CHAT + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), RECIPIENT);
        var started = startChat(SENDER, Map.of("recipientId", id(RECIPIENT),
                "clientMessageId", UUID.randomUUID(), "text", "Request"));
        var conversation = CHAT + "/" + started.get("conversationId");
        send(HttpRequest.POST("/api/v1/message-requests/" + started.get("conversationId") + "/accept", Map.of()), RECIPIENT);
        try (var client = HttpClient.newHttpClient();
             var first = connectSocket(client, RECIPIENT);
             var second = connectSocket(client, RECIPIENT)) {
            long expected = refresh.revision(id(RECIPIENT)) + 1;
            long peerRevision = refresh.revision(id(SENDER));
            assertEquals(HttpStatus.OK, send(HttpRequest.PUT(conversation + "/mute",
                    Map.of("duration", "INDEFINITE")), RECIPIENT).getStatus());
            for (var session : List.of(first, second)) {
                var event = session.next(frame -> "revision".equals(frame.get("type"))
                        && ((Number) frame.get("revision")).longValue() >= expected);
                assertEquals(expected, ((Number) event.get("revision")).longValue());
                assertEquals(true, event.get("invalidateHistory"));
            }
            assertEquals(true, get(conversation, RECIPIENT).get("mutedIndefinitely"));
            assertEquals(false, get(conversation, SENDER).get("mutedIndefinitely"));
            assertEquals(peerRevision, refresh.revision(id(SENDER)));
        }
    }

    @Test
    void removedHttpCommandRoutesAreNotAvailable() {
        register(SENDER);
        var conversation = UUID.randomUUID();
        for (var request : List.of(
                HttpRequest.POST(CHAT, Map.of()),
                HttpRequest.POST(CHAT + "/" + conversation + "/messages", Map.of()),
                HttpRequest.PUT(CHAT + "/" + conversation + "/read", Map.of()),
                HttpRequest.PUT(CHAT + "/notification-activity", Map.of()))) {
            var failure = assertThrows(HttpClientResponseException.class,
                    () -> send(request, SENDER));
            assertTrue(failure.getStatus() == HttpStatus.NOT_FOUND
                    || failure.getStatus() == HttpStatus.METHOD_NOT_ALLOWED);
        }
    }

    @Test
    void authenticatedSocketSendsWatchesReadsAndRejectsOutsiders() throws Exception {
        String outsider = "socket_outsider";
        register(SENDER);
        register(RECIPIENT);
        register(outsider);
        send(HttpRequest.PUT(CHAT + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), RECIPIENT);
        var initial = startChat(SENDER, Map.of("recipientId", id(RECIPIENT),
                "clientMessageId", UUID.randomUUID(), "text", "Initial"));
        var conversation = initial.get("conversationId");
        send(HttpRequest.POST("/api/v1/message-requests/" + conversation + "/accept", Map.of()), RECIPIENT);

        try (var client = HttpClient.newHttpClient()) {
            assertThrows(ExecutionException.class, () -> client.newWebSocketBuilder()
                    .buildAsync(socketUri(), new WebSocket.Listener() {}).get(6, TimeUnit.SECONDS));
            try (var sender = connectSocket(client, SENDER);
                 var recipient = connectSocket(client, RECIPIENT);
                 var secondTab = connectSocket(client, RECIPIENT);
                 var excluded = connectSocket(client, outsider)) {
                var watch = UUID.randomUUID();
                recipient.send(Map.of("requestId", watch, "operation", "WATCH",
                        "conversationId", conversation, "afterSequence", 1));
                assertEquals(200, statusOf(recipient.ack(watch)));
                secondTab.send(Map.of("requestId", watch, "operation", "WATCH",
                        "conversationId", conversation, "afterSequence", 1));
                assertEquals(200, statusOf(secondTab.ack(watch)));
                var denied = UUID.randomUUID();
                excluded.send(Map.of("requestId", denied, "operation", "WATCH",
                        "conversationId", conversation, "afterSequence", 0));
                assertEquals(404, statusOf(excluded.ack(denied)));

                var request = UUID.randomUUID();
                var clientId = UUID.randomUUID();
                var body = Map.of("clientMessageId", clientId, "text", "Socket message");
                sender.send(Map.of("requestId", request, "operation", "SEND",
                        "conversationId", conversation, "send", body));
                var sent = sender.ack(request);
                assertEquals(201, statusOf(sent));
                var saved = (Map<?, ?>) ((Map<?, ?>) sent.get("body")).get("message");
                var pushed = recipient.next(frame -> frame.get("updates") instanceof Map<?, ?> updates
                        && updates.get("messages") instanceof List<?> messages
                        && messages.stream().anyMatch(row -> saved.get("id").equals(((Map<?, ?>) row).get("id"))));
                assertEquals(conversation, pushed.get("conversationId"));
                var secondPush = secondTab.next(frame -> frame.get("updates") instanceof Map<?, ?> updates
                        && updates.get("messages") instanceof List<?> messages
                        && messages.stream().anyMatch(row -> saved.get("id").equals(((Map<?, ?>) row).get("id"))));
                assertEquals(pushed.get("updates"), secondPush.get("updates"));

                var retry = UUID.randomUUID();
                sender.send(Map.of("requestId", retry, "operation", "SEND",
                        "conversationId", conversation, "send", body));
                var retried = (Map<?, ?>) ((Map<?, ?>) sender.ack(retry).get("body")).get("message");
                assertEquals(saved.get("id"), retried.get("id"));

                var receipt = UUID.randomUUID();
                recipient.send(Map.of("requestId", receipt, "operation", "READ", "conversationId", conversation,
                        "read", Map.of("throughSequence", saved.get("sequence"))));
                var read = recipient.ack(receipt);
                assertEquals(200, statusOf(read));
                assertEquals(0L, ((Number) ((Map<?, ?>) read.get("body")).get("unreadCount")).longValue());

                sender.send(Map.of("requestId", UUID.randomUUID(), "operation", "TYPING", "conversationId", conversation));
                var typing = recipient.next(frame -> "typing".equals(frame.get("type")));
                assertEquals(conversation, typing.get("conversationId"));
                assertEquals(id(SENDER).toString(), typing.get("senderId"));
                long ttl = redis.sync().ttl("sadafm:messaging:presence:" + id(RECIPIENT));
                assertTrue(ttl > 0 && ttl <= 60);
            }
        }
    }

}
