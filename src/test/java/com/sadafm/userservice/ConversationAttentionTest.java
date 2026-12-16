package com.sadafm.userservice;

import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ConversationAttentionTest extends ApiTestBase {
    private static final String CONVERSATIONS = "/api/v1/conversations";
    @Inject ConversationService conversations;
    @Inject JdbcOperations jdbc;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        properties.put("sadafm.messaging.admission.window", "1m");
        properties.put("sadafm.messaging.admission.distinct-limit", "20");
        properties.put("sadafm.messaging.admission.inbound-limit", "30");
        properties.put("sadafm.messaging.admission.sender-limit", "50");
        properties.put("sadafm.messaging.admission.pair-limit", "30");
        return properties;
    }

    @Test
    void unreadSummaryCountsVisibleActiveMessagesAndOnlyUnexpiredIncomingRequests() {
        registerPeople();
        register("taylor");
        follow("alex", "sam");
        follow("sam", "alex");
        var active = start("alex");
        var pending = start("taylor");
        assertSummary("sam", 1, 1, 1);
        assertSummary("taylor", 0, 0, 0);

        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE user_service.message_request SET expires_at = CURRENT_TIMESTAMP - interval '1 minute'
                    WHERE conversation_id = ?
                    """)) {
                statement.setObject(1, pending);
                return statement.executeUpdate();
            }
        });
        assertSummary("sam", 1, 1, 0);

        send(HttpRequest.PUT(CONVERSATIONS + "/" + active + "/read", Map.of("throughSequence", 1)), "sam");
        assertSummary("sam", 0, 0, 0);
        conversations.send(id("alex"), active,
                new com.sadafm.userservice.messaging.dto.SendMessageRequest(UUID.randomUUID(), "Again"));
        assertSummary("sam", 1, 1, 0);
        block("sam", "alex");
        assertSummary("sam", 0, 0, 0);
    }

    @Test
    void inboxKeysetHasNoDuplicatesOrGapsWhenActivityTimesAreTied() {
        registerPeople();
        register("taylor");
        follow("alex", "sam");
        follow("sam", "alex");
        follow("taylor", "sam");
        follow("sam", "taylor");
        start("alex");
        start("taylor");
        var viewer = id("sam");
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE user_service.conversation_member
                    SET last_activity_at = TIMESTAMPTZ '2026-01-01 00:00:00+00'
                    WHERE user_id = ?
                    """)) {
                statement.setObject(1, viewer);
                assertEquals(2, statement.executeUpdate());
                return null;
            }
        });

        var all = conversations.inbox(viewer, 3, null, null);
        assertEquals(2, all.items().size());
        var first = conversations.inbox(viewer, 1, null, null);
        var second = conversations.inbox(viewer, 1, first.nextBeforeActivityAt(), first.nextBeforeConversationId());
        assertEquals(all.items().getFirst().conversationId(), first.items().getFirst().conversationId());
        assertEquals(all.items().getLast().conversationId(), second.items().getFirst().conversationId());
        assertNull(second.nextBeforeConversationId());
        assertEquals(1, conversations.inbox(id("alex"), 3, null, null).items().size());
    }

    @Test
    void muteBelongsToTheCurrentMemberAndKeepsUnreadCounts() {
        registerPeople();
        register("taylor");
        follow("alex", "sam");
        follow("sam", "alex");
        var conversation = CONVERSATIONS + "/" + start("alex");
        long oldSamRevision = revision("sam");
        long oldAlexRevision = revision("alex");
        long oldTaylorRevision = revision("taylor");
        long oldNotices = interruptionCount("sam");
        var samUnread = get(CONVERSATIONS + "/unread-summary", "sam");
        var alexUnread = get(CONVERSATIONS + "/unread-summary", "alex");

        assertEquals(HttpStatus.OK, send(HttpRequest.PUT(conversation + "/mute",
                Map.of("duration", "INDEFINITE")), "sam").getStatus());
        assertEquals(true, get(conversation, "sam").get("mutedIndefinitely"));
        assertNull(get(conversation, "sam").get("mutedUntil"));
        assertEquals(false, get(conversation, "alex").get("mutedIndefinitely"));
        assertEquals(true, inboxFirst("sam").get("mutedIndefinitely"));
        assertEquals(false, inboxFirst("alex").get("mutedIndefinitely"));
        assertEquals(oldSamRevision + 1, revision("sam"));
        assertEquals(oldAlexRevision, revision("alex"));
        assertEquals(samUnread, get(CONVERSATIONS + "/unread-summary", "sam"));

        assertEquals(HttpStatus.OK, send(HttpRequest.PUT(conversation + "/mute",
                Map.of("duration", "EIGHT_HOURS")), "sam").getStatus());
        var timed = get(conversation, "sam");
        assertEquals(false, timed.get("mutedIndefinitely"));
        assertTrue(Instant.parse((String) timed.get("mutedUntil")).isAfter(Instant.now()));
        assertEquals(timed.get("mutedUntil"), inboxFirst("sam").get("mutedUntil"));
        assertNull(inboxFirst("alex").get("mutedUntil"));
        assertEquals(oldSamRevision + 2, revision("sam"));

        assertEquals(HttpStatus.OK, send(HttpRequest.PUT(conversation + "/mute",
                Map.of("duration", "OFF")), "sam").getStatus());
        assertNull(get(conversation, "sam").get("mutedUntil"));

        var denied = assertThrows(HttpClientResponseException.class,
                () -> send(HttpRequest.PUT(conversation + "/mute", Map.of("duration", "INDEFINITE")), "taylor"));
        assertEquals(HttpStatus.NOT_FOUND, denied.getStatus());
        assertNull(inboxFirst("sam").get("mutedUntil"));
        assertEquals(false, inboxFirst("sam").get("mutedIndefinitely"));
        assertEquals(oldSamRevision + 3, revision("sam"));
        assertEquals(oldAlexRevision, revision("alex"));
        assertEquals(oldTaylorRevision, revision("taylor"));
        assertEquals(oldNotices, interruptionCount("sam"));
        assertEquals(samUnread, get(CONVERSATIONS + "/unread-summary", "sam"));
        assertEquals(alexUnread, get(CONVERSATIONS + "/unread-summary", "alex"));
    }

    @Test
    void detailRoutesReturnOnlyTheCallersReadCursorAndMuteState() {
        registerPeople();
        register("taylor");
        follow("alex", "sam");
        follow("sam", "alex");
        var path = CONVERSATIONS + "/" + start("alex");
        send(HttpRequest.PUT(path + "/read", Map.of("throughSequence", 1)), "sam");
        send(HttpRequest.PUT(path + "/mute", Map.of("duration", "INDEFINITE")), "sam");

        var sam = get(path, "sam");
        assertEquals(1L, ((Number) sam.get("lastReadSequence")).longValue());
        assertEquals(true, sam.get("mutedIndefinitely"));
        assertEquals(sam, get(CONVERSATIONS + "/with/" + id("alex"), "sam"));

        var alex = get(path, "alex");
        assertEquals(0L, ((Number) alex.get("lastReadSequence")).longValue());
        assertEquals(false, alex.get("mutedIndefinitely"));
        assertEquals(alex, get(CONVERSATIONS + "/with/" + id("sam"), "alex"));

        var denied = assertThrows(HttpClientResponseException.class, () -> get(path, "taylor"));
        assertEquals(HttpStatus.NOT_FOUND, denied.getStatus());
        block("sam", "alex");
        var blocked = assertThrows(HttpClientResponseException.class,
                () -> get(CONVERSATIONS + "/with/" + id("sam"), "alex"));
        assertEquals(HttpStatus.NOT_FOUND, blocked.getStatus());
    }

    @Test
    void sendReturnsOnlyFreshSenderInboxActivityAndRetriesDoNotReplayIt() {
        registerPeople();
        send(HttpRequest.PUT(CONVERSATIONS + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), "alex");
        follow("alex", "sam");
        follow("sam", "alex");
        var started = post(CONVERSATIONS, "alex", Map.of(
                "recipientId", id("sam"), "clientMessageId", UUID.randomUUID(), "text", "First"));
        assertEquals("ACTIVE", started.get("status"));
        assertEquals(0L, ((Number) ((Map<?, ?>) started.get("inboxUpdate")).get("unreadCount")).longValue());

        var path = CONVERSATIONS + "/" + started.get("conversationId") + "/messages";
        post(path, "sam", Map.of("clientMessageId", UUID.randomUUID(), "text", "Another message"));
        var payload = Map.of("clientMessageId", UUID.randomUUID(), "text", "Sender hasn’t read the other message");
        var fresh = post(path, "sam", payload);
        var activity = (Map<?, ?>) fresh.get("inboxUpdate");
        assertEquals(1L, ((Number) activity.get("unreadCount")).longValue());
        assertEquals(2L, ((Number) inboxFirst("alex").get("unreadCount")).longValue());
        assertEquals(inboxFirst("sam").get("lastActivityAt"), activity.get("lastActivityAt"));
        assertEquals(inboxFirst("sam").get("unreadCount"), activity.get("unreadCount"));

        send(HttpRequest.PUT(CONVERSATIONS + "/" + started.get("conversationId") + "/read",
                Map.of("throughSequence", 1)), "sam");
        assertEquals(0L, ((Number) inboxFirst("sam").get("unreadCount")).longValue());
        var retry = post(path, "sam", payload);
        assertEquals(fresh.get("message"), retry.get("message"));
        assertFalse(retry.containsKey("inboxUpdate"));
        assertEquals(2L, ((Number) inboxFirst("alex").get("unreadCount")).longValue());
    }

    @Test
    void pendingRequestResponseDoesNotClaimAnInboxUpdate() {
        registerPeople();
        var pending = post(CONVERSATIONS, "alex", Map.of(
                "recipientId", id("sam"), "clientMessageId", UUID.randomUUID(), "text", "Hello"));
        assertEquals("PENDING", pending.get("status"));
        assertFalse(pending.containsKey("inboxUpdate"));
    }

    private long interruptionCount(String viewer) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT count(*) FROM user_service.messaging_interruption_outbox WHERE user_id = ?
                    """)) {
                statement.setObject(1, id(viewer));
                try (var row = statement.executeQuery()) {
                    row.next();
                    return row.getLong(1);
                }
            }
        });
    }

    @Test
    void viewingRequestIsRecipientOwnedIdempotentAndDoesNotDecideOrReadIt() {
        registerPeople();
        var conversationId = start("alex");
        var seenPath = "/api/v1/message-requests/" + conversationId + "/seen";
        var before = get(CONVERSATIONS + "/unread-summary", "sam");
        assertEquals(1, ((Number) before.get("unseenRequests")).intValue());
        assertNull(getList("/api/v1/message-requests", "sam").getFirst().get("seenAt"));

        var denied = assertThrows(HttpClientResponseException.class,
                () -> send(HttpRequest.PUT(seenPath, ""), "alex"));
        assertEquals(HttpStatus.NOT_FOUND, denied.getStatus());

        long beforeSeen = revision("sam");
        long senderBeforeSeen = revision("alex");
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PUT(seenPath, ""), "sam").getStatus());
        var firstSeen = getList("/api/v1/message-requests", "sam").getFirst().get("seenAt");
        assertNotNull(firstSeen);
        assertEquals(beforeSeen + 1, revision("sam"));
        assertEquals(senderBeforeSeen, revision("alex"));

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PUT(seenPath, ""), "sam").getStatus());
        assertEquals(firstSeen, getList("/api/v1/message-requests", "sam").getFirst().get("seenAt"));
        assertEquals(beforeSeen + 1, revision("sam"));
        assertSummary("sam", 0, 0, 1);
        assertEquals(0, ((Number) get(CONVERSATIONS + "/unread-summary", "sam").get("unseenRequests")).intValue());
        var details = get(CONVERSATIONS + "/" + conversationId, "sam");
        assertEquals("PENDING", details.get("status"));
        assertEquals(0, ((Number) details.get("lastReadSequence")).intValue());
    }

    private long revision(String viewer) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT revision FROM user_service.messaging_sync_revision WHERE user_id = ?
                    """)) {
                statement.setObject(1, id(viewer));
                try (var row = statement.executeQuery()) {
                    return row.next() ? row.getLong(1) : 0L;
                }
            }
        });
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> inboxFirst(String who) {
        var items = (java.util.List<Map<String, Object>>) get(CONVERSATIONS, who).get("items");
        return items.getFirst();
    }

    private void registerPeople() {
        register("alex");
        register("sam");
        send(HttpRequest.PUT(CONVERSATIONS + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), "sam");
    }

    private UUID start(String sender) {
        return conversations.start(id(sender),
                new StartConversationRequest(id("sam"), UUID.randomUUID(), "Hello")).conversationId();
    }

    private void assertSummary(String who, int messages, int conversations, int requests) {
        var summary = get(CONVERSATIONS + "/unread-summary", who);
        assertEquals(messages, ((Number) summary.get("unreadMessages")).intValue());
        assertEquals(conversations, ((Number) summary.get("unreadConversations")).intValue());
        assertEquals(requests, ((Number) summary.get("pendingRequests")).intValue());
    }
}
