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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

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
