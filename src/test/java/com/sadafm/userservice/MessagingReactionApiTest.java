package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessageRepository;
import com.sadafm.userservice.messaging.MessagingService;
import com.sadafm.userservice.messaging.MessagingService.MessagingSync;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class MessagingReactionApiTest extends ApiTestBase {
    private static final String CHAT = "/api/v1/conversations";
    private static final String ALICE = "reaction_alice";
    private static final String BOB = "reaction_bob";
    private static final String OUTSIDER = "reaction_outsider";

    @Inject MessagingService conversations;
    @Inject MessageRepository repository;
    @Inject MessagingSync refresh;
    @Inject JdbcOperations jdbc;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        return properties;
    }

    @Test
    void retriesReplaceAndRemoveWithoutChangingUnreadActivityOrInterruptionState() {
        var target = conversation(true);
        var before = conversations.inbox(id(BOB), 10, null, null).items().getFirst();
        long initial = revision(ALICE);
        long notices = interruptionCount(target.messageId());

        assertEquals(HttpStatus.BAD_REQUEST, assertThrows(HttpClientResponseException.class,
                () -> putReaction(target, ALICE, "💣")).getStatus());
        assertEquals(1L, count(putReaction(target, ALICE, "👍"), "👍"));
        assertEquals(initial + 1, revision(ALICE));
        assertEquals(1L, count(putReaction(target, ALICE, "👍"), "👍"));
        assertEquals(initial + 1, revision(ALICE), "same PUT must not publish a second refresh");

        var bobAlsoLiked = putReaction(target, BOB, "👍");
        assertEquals(2L, count(bobAlsoLiked, "👍"));
        assertEquals(true, reaction(bobAlsoLiked, "👍").get("reactedByMe"));
        var changed = putReaction(target, ALICE, "❤️");
        assertEquals(1L, count(changed, "❤️"));
        assertEquals(1L, count(changed, "👍"));
        assertEquals(false, reaction(changed, "👍").get("reactedByMe"));
        assertFalse(changed.containsKey("text"));
        assertFalse(changed.containsKey("userId"));

        var cleared = removeReaction(target, ALICE);
        assertEquals(1L, count(cleared, "👍"));
        assertEquals(false, reaction(cleared, "👍").get("reactedByMe"));
        long afterRemoval = revision(ALICE);
        assertEquals(cleared, removeReaction(target, ALICE));
        assertEquals(afterRemoval, revision(ALICE), "same DELETE must not publish a second refresh");

        var after = conversations.inbox(id(BOB), 10, null, null).items().getFirst();
        assertEquals(before.unreadCount(), after.unreadCount());
        assertEquals(before.lastActivityAt(), after.lastActivityAt());
        assertEquals(notices, interruptionCount(target.messageId()));
        var response = messageMutation(target.path(), ALICE, "REACT", "reaction", Map.of("emoji", "🔥"));
        assertEquals(HttpStatus.OK, response.getStatus());
        assertEquals("private, no-store", send(HttpRequest.GET(CHAT + "/" + target.conversationId() + "/messages"), ALICE).getHeaders().get(HttpHeaders.CACHE_CONTROL));
    }

    @Test
    void rejectsPendingHiddenWrongConversationDeletedAndBlockedTargets() {
        var target = conversation(false);
        assertNotFound(() -> putReaction(target, ALICE, "👍"));
        assertTrue(conversations.acceptRequest(id(BOB), target.conversationId()));
        assertNotFound(() -> putReaction(target, OUTSIDER, "👍"));
        assertNotFound(() -> putReaction(new Target(UUID.randomUUID(), target.messageId()), ALICE, "👍"));

        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    INSERT INTO user_service.message_visibility (message_id, user_id) VALUES (?, ?)
                    """)) {
                stmt.setObject(1, target.messageId());
                stmt.setObject(2, id(BOB));
                return stmt.executeUpdate();
            }
        });
        assertNotFound(() -> putReaction(target, BOB, "👍"));
        long bobRevision = revision(BOB);
        assertEquals(1L, count(putReaction(target, ALICE, "👍"), "👍"));
        assertEquals(bobRevision, revision(BOB), "a hidden message reaction should not refresh its peer");

        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    UPDATE user_service.message SET deleted_at = NOW() WHERE id = ?
                    """)) {
                stmt.setObject(1, target.messageId());
                return stmt.executeUpdate();
            }
        });
        assertNotFound(() -> removeReaction(target, ALICE));
        var another = conversations.send(id(ALICE), target.conversationId(),
                new SendMessageRequest(UUID.randomUUID(), "Still active"));
        assertEquals(HttpStatus.NO_CONTENT, block(BOB, ALICE).getStatus());
        assertNotFound(() -> putReaction(new Target(target.conversationId(), another.message().id()), ALICE, "👍"));
    }

    @Test
    void concurrentSameUserReplacesOneReactionAndHistoryShowsViewerSpecificSummary() throws Exception {
        var target = conversation(true);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> putReaction(target, ALICE, "👍"));
            var second = executor.submit(() -> putReaction(target, ALICE, "🔥"));
            first.get(8, TimeUnit.SECONDS);
            second.get(8, TimeUnit.SECONDS);
        }
        var aliceMessage = conversations.history(id(ALICE), target.conversationId(), 1, null).messages().getFirst();
        var bobMessage = conversations.history(id(BOB), target.conversationId(), 1, null).messages().getFirst();
        assertEquals(1, aliceMessage.reactions().size());
        assertEquals(1, aliceMessage.reactions().getFirst().count());
        assertTrue(aliceMessage.reactions().getFirst().reactedByMe());
        assertEquals(aliceMessage.reactions().getFirst().emoji(), bobMessage.reactions().getFirst().emoji());
        assertFalse(bobMessage.reactions().getFirst().reactedByMe());
    }

    @Test
    void databaseRejectsUnsupportedReactionsAndNonMembers() {
        var target = conversation(true);
        assertSqlState("23514", () -> repository.upsertReaction(target.conversationId(), target.messageId(), id(ALICE), "💣"));
        assertSqlState("23503", () -> repository.upsertReaction(target.conversationId(), target.messageId(), id(OUTSIDER), "👍"));
    }

    private static void assertSqlState(String state, org.junit.jupiter.api.function.Executable action) {
        Throwable failure = assertThrows(RuntimeException.class, action);
        while (failure != null && !(failure instanceof java.sql.SQLException)) failure = failure.getCause();
        assertInstanceOf(java.sql.SQLException.class, failure);
        assertEquals(state, ((java.sql.SQLException) failure).getSQLState());
    }

    private Target conversation(boolean accepted) {
        register(ALICE);
        register(BOB);
        register(OUTSIDER);
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PUT(CHAT + "/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), BOB).getStatus());
        var created = conversations.start(id(ALICE),
                new StartConversationRequest(id(BOB), UUID.randomUUID(), "A private message"));
        if (accepted) assertTrue(conversations.acceptRequest(id(BOB), created.conversationId()));
        return new Target(created.conversationId(), created.message().id());
    }

    private Map<String, Object> putReaction(Target target, String actor, String emoji) {
        return messageMutation(target.path(), actor, "REACT", "reaction", Map.of("emoji", emoji)).getBody().orElseThrow();
    }

    private Map<String, Object> removeReaction(Target target, String actor) {
        return messageMutation(target.path(), actor, "UNREACT", null, null).getBody().orElseThrow();
    }

    private static Map<?, ?> reaction(Map<String, Object> response, String emoji) {
        return ((List<?>) response.get("reactions")).stream().map(Map.class::cast)
                .filter(row -> emoji.equals(row.get("emoji"))).findFirst().orElseThrow();
    }

    private static long count(Map<String, Object> response, String emoji) {
        return ((Number) reaction(response, emoji).get("count")).longValue();
    }

    private static void assertNotFound(org.junit.jupiter.api.function.Executable action) {
        assertEquals(HttpStatus.NOT_FOUND, assertThrows(HttpClientResponseException.class, action).getStatus());
    }

    private long revision(String actor) {
        return refresh.revision(id(actor));
    }

    private long interruptionCount(UUID messageId) {
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    SELECT COUNT(*) FROM user_service.messaging_interruption_outbox WHERE message_id = ?
                    """)) {
                stmt.setObject(1, messageId);
                try (var rows = stmt.executeQuery()) {
                    rows.next();
                    return rows.getLong(1);
                }
            }
        });
    }

    private record Target(UUID conversationId, UUID messageId) {
        String path() { return CHAT + "/" + conversationId + "/messages/" + messageId + "/reaction"; }
    }
}
