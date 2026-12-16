package com.sadafm.userservice;

import com.sadafm.userservice.support.ApiTestBase;
import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import jakarta.inject.Inject;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import io.micronaut.serde.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;

class MessagingRealtimeDeliveryTest extends ApiTestBase {
    private static final String CHAT = "/api/v1/conversations";
    private static final String SSE = "/api/v1/notifications/stream";
    private static final String SENDER = "realtime_sender";
    private static final String RECIPIENT = "realtime_receiver";
    @Inject List<UserStreamRefresh> refreshSources;

    @Override
    public Map<String, String> getProperties() {
        var config = super.getProperties();
        config.put("sadafm.messaging.enabled", "true");
        config.put("sadafm.messaging.socket.enabled", "true");
        config.put("sadafm.messaging.admission.window", "1m");
        config.put("sadafm.messaging.admission.sender-limit", "50");
        config.put("sadafm.messaging.admission.pair-limit", "30");
        config.put("sadafm.messaging.admission.distinct-limit", "20");
        config.put("sadafm.messaging.admission.inbound-limit", "30");
        return config;
    }

    @Test
    void committedMessagesReachBothAuthenticatedStreamsAndCanBeReadImmediately(TestReporter reporter) throws Exception {
        register(SENDER);
        register(RECIPIENT);
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.PUT(CHAT + "/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), RECIPIENT).getStatus());
        var started = post(CHAT, SENDER, Map.of("recipientId", id(RECIPIENT),
                "clientMessageId", UUID.randomUUID(), "text", "Request"));
        var conversation = started.get("conversationId");
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.POST(
                "/api/v1/message-requests/" + conversation + "/accept", Map.of()), RECIPIENT).getStatus());
        var messages = CHAT + "/" + conversation + "/messages";
        var refresh = refreshSources.stream()
                .filter(source -> source.eventName().equals("messaging.refresh")).findFirst().orElseThrow();
        long senderInitial = refresh.revision(id(SENDER));
        long recipientInitial = refresh.revision(id(RECIPIENT));

        try (var worker = Executors.newVirtualThreadPerTaskExecutor();
             var senderClient = HttpClient.newHttpClient();
             var recipientClient = HttpClient.newHttpClient();
             var sender = connect(senderClient, SENDER);
             var recipient = connect(recipientClient, RECIPIENT, true)) {
            long senderBaseline = worker.submit(() -> nextRevision(sender, senderInitial - 1)).get(6, TimeUnit.SECONDS).number();
            long recipientBaseline = worker.submit(() -> nextRevision(recipient, recipientInitial - 1)).get(6, TimeUnit.SECONDS).number();
            var deliveryMillis = new ArrayList<Long>();
            for (int i = 0; i < 10; i++) {
                long senderCursor = senderBaseline;
                long recipientCursor = recipientBaseline;
                var senderEvent = worker.submit(() -> nextRevision(sender, senderCursor));
                var recipientEvent = worker.submit(() -> nextRevision(recipient, recipientCursor));
                long begin = System.nanoTime();
                var result = post(messages, SENDER, Map.of("clientMessageId", UUID.randomUUID(), "text", "Local message " + i));
                var committedId = ((Map<?, ?>) result.get("message")).get("id");
                var publishedForSender = senderEvent.get(5, TimeUnit.SECONDS);
                var publishedForRecipient = recipientEvent.get(5, TimeUnit.SECONDS);
                deliveryMillis.add(TimeUnit.NANOSECONDS.toMillis(publishedForRecipient.seenAt() - begin));
                assertEquals(senderCursor + 1, publishedForSender.number());
                assertEquals(recipientCursor + 1, publishedForRecipient.number());
                assertEquals("live", publishedForSender.comment(), "legacy clients retain the numeric live frame");
                assertEquals("live chat " + conversation, publishedForRecipient.comment(), "opt-in routing is end-to-end");
                var history = (java.util.List<?>) get(messages, RECIPIENT).get("messages");
                assertTrue(history.stream().anyMatch(value -> committedId.equals(((Map<?, ?>) value).get("id"))));
                senderBaseline = publishedForSender.number();
                recipientBaseline = publishedForRecipient.number();
            }
            reporter.publishEntry("local POST start to recipient SSE hint, ms", deliveryMillis.toString());
        }
    }

    @Test
    void mutePropagatesToBothAuthenticatedSessionsOfTheCurrentMember() throws Exception {
        String peer = "mute_stream_peer";
        String member = "mute_stream_member";
        register(peer);
        register(member);
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.PUT(CHAT + "/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), member).getStatus());
        var started = post(CHAT, peer, Map.of("recipientId", id(member),
                "clientMessageId", UUID.randomUUID(), "text", "Request"));
        var conversationId = started.get("conversationId");
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.POST(
                "/api/v1/message-requests/" + conversationId + "/accept", Map.of()), member).getStatus());
        var conversation = CHAT + "/" + conversationId;
        var refresh = refreshSources.stream()
                .filter(source -> source.eventName().equals("messaging.refresh")).findFirst().orElseThrow();
        long memberRevision = refresh.revision(id(member));
        long peerRevision = refresh.revision(id(peer));

        try (var worker = Executors.newVirtualThreadPerTaskExecutor();
             var firstClient = HttpClient.newHttpClient();
             var secondClient = HttpClient.newHttpClient();
             var first = connect(firstClient, member);
             var second = connect(secondClient, member, true)) {
            long firstBaseline = worker.submit(() -> nextRevision(first, memberRevision - 1)).get(6, TimeUnit.SECONDS).number();
            long secondBaseline = worker.submit(() -> nextRevision(second, memberRevision - 1)).get(6, TimeUnit.SECONDS).number();
            var firstRevision = worker.submit(() -> nextRevision(first, firstBaseline));
            var secondRevision = worker.submit(() -> nextRevision(second, secondBaseline));
            assertEquals(HttpStatus.OK, sendWithDpop(HttpRequest.PUT(conversation + "/mute",
                    Map.of("duration", "INDEFINITE")), member).getStatus());
            assertEquals(memberRevision + 1, firstRevision.get(5, TimeUnit.SECONDS).number());
            var scopedClientRevision = secondRevision.get(5, TimeUnit.SECONDS);
            assertEquals(memberRevision + 1, scopedClientRevision.number());
            assertEquals("live history", scopedClientRevision.comment());
            assertEquals(true, get(conversation, member).get("mutedIndefinitely"));
            assertEquals(false, get(conversation, peer).get("mutedIndefinitely"));
            assertEquals(peerRevision, refresh.revision(id(peer)));
        }
    }

    @Test
    void authenticatedSocketSendsWatchesReadsAndRejectsOutsiders() throws Exception {
        String outsider = "socket_outsider";
        register(SENDER);
        register(RECIPIENT);
        register(outsider);
        send(HttpRequest.PUT(CHAT + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), RECIPIENT);
        var initial = post(CHAT, SENDER, Map.of("recipientId", id(RECIPIENT),
                "clientMessageId", UUID.randomUUID(), "text", "Initial"));
        var conversation = initial.get("conversationId");
        send(HttpRequest.POST("/api/v1/message-requests/" + conversation + "/accept", Map.of()), RECIPIENT);

        try (var client = HttpClient.newHttpClient()) {
            assertThrows(ExecutionException.class, () -> client.newWebSocketBuilder()
                    .buildAsync(socketUri(), new WebSocket.Listener() {}).get(6, TimeUnit.SECONDS));
            try (var sender = connectSocket(client, SENDER);
                 var recipient = connectSocket(client, RECIPIENT);
                 var excluded = connectSocket(client, outsider)) {
                var watch = UUID.randomUUID();
                recipient.send(Map.of("requestId", watch, "operation", "WATCH",
                        "conversationId", conversation, "afterSequence", 1));
                assertEquals(200, statusOf(recipient.ack(watch)));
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

    private static int statusOf(Map<String, Object> frame) {
        return ((Number) frame.get("status")).intValue();
    }

    private URI socketUri() {
        return URI.create(baseUrl().replace("http://", "ws://") + "/api/v1/messaging/socket");
    }

    private SocketFrames connectSocket(HttpClient client, String user) throws Exception {
        var frames = new SocketFrames();
        var headers = withDpop(HttpRequest.GET("/api/v1/messaging/socket"), user).getHeaders();
        frames.socket = client.newWebSocketBuilder().header("Authorization", headers.get("Authorization"))
                .header("DPoP", headers.get("DPoP")).buildAsync(socketUri(), frames).get(6, TimeUnit.SECONDS);
        frames.next(frame -> "ready".equals(frame.get("type")));
        return frames;
    }

    private static final class SocketFrames implements WebSocket.Listener, AutoCloseable {
        private final ObjectMapper mapper = ObjectMapper.getDefault();
        private final LinkedBlockingQueue<String> frames = new LinkedBlockingQueue<>();
        private final StringBuilder partial = new StringBuilder();
        private WebSocket socket;

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            partial.append(data);
            if (last) {
                frames.add(partial.toString());
                partial.setLength(0);
            }
            webSocket.request(1);
            return null;
        }

        void send(Map<String, Object> command) throws Exception {
            socket.sendText(mapper.writeValueAsString(command), true).get(6, TimeUnit.SECONDS);
        }

        Map<String, Object> ack(UUID id) throws Exception {
            return next(frame -> "ack".equals(frame.get("type")) && id.toString().equals(frame.get("requestId")));
        }

        Map<String, Object> next(Predicate<Map<String, Object>> matches) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (System.nanoTime() < deadline) {
                String raw = frames.poll(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (raw == null) break;
                var frame = mapper.readValue(raw, MAP);
                if (matches.test(frame)) return frame;
            }
            throw new AssertionError("Timed out waiting for WebSocket frame");
        }

        @Override
        public void close() {
            if (socket != null) socket.abort();
        }
    }

    private BufferedReader connect(HttpClient client, String asUser) throws IOException, InterruptedException {
        return connect(client, asUser, false);
    }

    private BufferedReader connect(HttpClient client, String asUser, boolean scoped) throws IOException, InterruptedException {
        String path = SSE + (scoped ? "?messagingScope=true" : "");
        var auth = withDpop(HttpRequest.GET(path), asUser).getHeaders();
        var request = java.net.http.HttpRequest.newBuilder(URI.create(baseUrl() + path))
                .header("Accept", "text/event-stream")
                .header("Authorization", auth.get("Authorization"))
                .header("DPoP", auth.get("DPoP"))
                .timeout(Duration.ofSeconds(6)).GET().build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
        assertEquals(200, response.statusCode());
        assertTrue(response.headers().firstValue("Content-Type").orElse("").startsWith("text/event-stream"));
        return new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8));
    }

    private static Revision nextRevision(BufferedReader reader, long minimum) throws IOException {
        boolean refresh = false;
        String data = null;
        String comment = null;
        for (String line; (line = reader.readLine()) != null;) {
            if (line.isEmpty()) {
                if (refresh && data != null) {
                    var revision = Long.parseLong(data);
                    if (revision > minimum) return new Revision(revision, System.nanoTime(), comment);
                }
                refresh = false;
                data = null;
                comment = null;
            } else if (line.startsWith(":")) {
                comment = line.substring(1).trim();
            } else if (line.startsWith("event:")) {
                refresh = line.substring(6).trim().equals("messaging.refresh");
            } else if (line.startsWith("data:")) {
                data = line.substring(5).trim();
            }
        }
        throw new IOException("SSE ended before the next messaging revision");
    }

    private record Revision(long number, long seenAt, String comment) {}
}
