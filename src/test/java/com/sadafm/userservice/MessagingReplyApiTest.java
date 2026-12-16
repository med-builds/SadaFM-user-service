package com.sadafm.userservice;

import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class MessagingReplyApiTest extends ApiTestBase {
    private static final String CHAT = "/api/v1/conversations";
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
    void privateQuoteUsesCurrentViewerVisibilityAndHasStableRetryIdentity() {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("third");
        var alex = id("alex");
        var sam = id("sam");
        var first = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "First message"));
        var chat = first.conversationId();
        assertTrue(conversations.acceptRequest(sam, chat));
        var target = conversations.send(alex, chat, new SendMessageRequest(UUID.randomUUID(), "secret ".repeat(30))).message();
        var clientId = UUID.randomUUID();
        var sendBody = Map.of("clientMessageId", clientId, "text", "Thanks!", "replyToMessageId", target.id());
        var historyPath = CHAT + "/" + chat + "/messages";
        var committed = (Map<?, ?>) post(historyPath, "sam", sendBody).get("message");
        var reply = (Map<?, ?>) committed.get("reply");
        assertEquals(target.id().toString(), reply.get("messageId"));
        assertEquals(Boolean.TRUE, reply.get("available"));
        assertEquals(alex.toString(), reply.get("senderId"));
        assertEquals(160, ((String) reply.get("text")).length());
        assertEquals(committed, post(historyPath, "sam", sendBody).get("message"));
        assertStatus(HttpStatus.CONFLICT, () -> post(historyPath, "sam",
                Map.of("clientMessageId", clientId, "text", "Thanks!", "replyToMessageId", first.message().id())));
        assertStatus(HttpStatus.CONFLICT, () -> post(historyPath, "sam", Map.of("clientMessageId", clientId, "text", "Thanks!")));

        var outsider = conversations.start(alex, new StartConversationRequest(id("third"), UUID.randomUUID(), "Unrelated"));
        assertStatus(HttpStatus.NOT_FOUND, () -> post(historyPath, "sam",
                Map.of("clientMessageId", UUID.randomUUID(), "text", "Cross chat", "replyToMessageId", outsider.message().id())));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(historyPath + "/" + target.id() + "/context", "third"));

        hide(alex, target.id());
        var displayed = conversations.history(alex, chat, 20, null).messages().getLast().reply();
        assertFalse(displayed.available());
        assertNull(displayed.text());
        assertNull(displayed.kind());
        assertNull(displayed.senderId());
        assertTrue(conversations.history(sam, chat, 20, null).messages().getLast().reply().available());
        assertStatus(HttpStatus.NOT_FOUND, () -> get(historyPath + "/" + target.id() + "/context", "alex"));
        assertStatus(HttpStatus.NOT_FOUND, () -> post(historyPath, "alex",
                Map.of("clientMessageId", UUID.randomUUID(), "text", "Hidden target", "replyToMessageId", target.id())));

        deleteTarget(target.id());
        assertFalse(conversations.history(sam, chat, 20, null).messages().getLast().reply().available());
        // Retrying an already-committed reply still works after its referenced target is removed.
        assertEquals(committed.get("id"), ((Map<?, ?>) post(historyPath, "sam", sendBody).get("message")).get("id"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(historyPath + "/" + target.id() + "/context", "sam"));
    }

    @Test
    void contextReturnsOnlyTheBoundedWindowAroundTheExactVisibleAnchor() {
        registerEnabled("alex");
        registerEnabled("sam");
        var alex = id("alex");
        var sam = id("sam");
        var first = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "First message"));
        var chat = first.conversationId();
        assertTrue(conversations.acceptRequest(sam, chat));
        for (int i = 0; i < 10; i++) conversations.send(alex, chat, new SendMessageRequest(UUID.randomUUID(), "Older " + i));
        var anchor = conversations.send(sam, chat, new SendMessageRequest(UUID.randomUUID(), "Anchor")).message();
        for (int i = 0; i < 10; i++) conversations.send(alex, chat, new SendMessageRequest(UUID.randomUUID(), "Newer " + i));
        var context = get(CHAT + "/" + chat + "/messages/" + anchor.id() + "/context", "sam");
        assertEquals(anchor.id().toString(), context.get("anchorMessageId"));
        var window = (List<?>) context.get("messages");
        assertEquals(17, window.size());
        assertEquals(anchor.id().toString(), ((Map<?, ?>) window.get(8)).get("id"));
        assertEquals(anchor.sequence() - 8, ((Number) context.get("olderBeforeSequence")).longValue());
        assertEquals(anchor.sequence() + 8, ((Number) context.get("newerAfterSequence")).longValue());
    }

    @Test
    void gifReplyRetryReturnsCommittedQuoteWithoutReachingProvider() {
        registerEnabled("alex");
        registerEnabled("sam");
        var alex = id("alex");
        var sam = id("sam");
        var first = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Start"));
        var chat = first.conversationId();
        assertTrue(conversations.acceptRequest(sam, chat));
        var target = first.message().id();
        var clientId = UUID.randomUUID();
        var resolved = new com.sadafm.userservice.messaging.domain.MessagePayload(
                "GIF", null, "example", "https://static.klipy.com/example.gif", null, null, null, null)
                .replyingTo(target);
        var original = conversations.sendMedia(sam, chat, clientId, resolved, null).message();
        var gifPath = CHAT + "/" + chat + "/messages/gif";
        var retry = (Map<?, ?>) post(gifPath, "sam",
                Map.of("clientMessageId", clientId, "providerId", "example", "replyToMessageId", target)).get("message");
        assertEquals(original.id().toString(), retry.get("id"));
        assertEquals(target.toString(), ((Map<?, ?>) retry.get("reply")).get("messageId"));
        assertStatus(HttpStatus.CONFLICT, () -> post(gifPath, "sam",
                Map.of("clientMessageId", clientId, "providerId", "example")));
    }

    private void registerEnabled(String name) {
        register(name);
        assertEquals(HttpStatus.NO_CONTENT, sendWithDpop(HttpRequest.PUT(CHAT + "/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), name).getStatus());
    }

    private static void assertStatus(HttpStatus status, org.junit.jupiter.api.function.Executable action) {
        assertEquals(status, assertThrows(HttpClientResponseException.class, action).getStatus());
    }

    private void hide(UUID viewer, UUID message) {
        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    INSERT INTO user_service.message_visibility (message_id, user_id) VALUES (?, ?)
                    """)) {
                stmt.setObject(1, message);
                stmt.setObject(2, viewer);
                return stmt.executeUpdate();
            }
        });
    }

    private void deleteTarget(UUID message) {
        jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement("""
                    UPDATE user_service.message SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?
                    """)) {
                stmt.setObject(1, message);
                return stmt.executeUpdate();
            }
        });
    }
}
