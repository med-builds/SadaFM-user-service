package com.sadafm.userservice;

import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class MessagingRichActionsTest extends ApiTestBase {
    private static final String CHAT = "/api/v1/conversations";
    private static final String ALICE = "rich_alice";
    private static final String BOB = "rich_bob";
    private static final String OUTSIDER = "rich_outsider";
    @Inject ConversationService conversations;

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
    void editingReactionsAndPersonalDeletionKeepRepliesPrivateAndPreserveOrdering() {
        register(ALICE);
        register(BOB);
        register(OUTSIDER);
        send(HttpRequest.PUT(CHAT + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), BOB);
        send(HttpRequest.PUT(CHAT + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), ALICE);
        var started = post(CHAT, ALICE,
                Map.of("recipientId", id(BOB), "clientMessageId", UUID.randomUUID(), "text", "Hello"));
        var chat = (String) started.get("conversationId");
        conversations.acceptRequest(id(BOB), UUID.fromString(chat));
        var messages = CHAT + "/" + chat + "/messages";
        var originalDraft = Map.of("clientMessageId", UUID.randomUUID(), "text", "Original phrase");
        String original = messageId(post(messages, ALICE, originalDraft));
        var replyDraft = Map.of("clientMessageId", UUID.randomUUID(), "text", "My reply", "replyToMessageId", original);
        String reply = messageId(post(messages, BOB, replyDraft));
        assertEquals("Original phrase", quote(messages, BOB, reply).get("text"));
        assertEquals(original, get(messages + "/" + original + "/context", BOB).get("anchorMessageId"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(messages + "/" + original + "/context", OUTSIDER));

        var patch = new LinkedHashMap<String, Object>();
        patch.put("text", "Edited phrase");
        patch.put("expectedEditedAt", null);
        assertNotNull(patch(messages + "/" + original, ALICE, patch).get("editedAt"));
        assertEquals("Edited phrase", quote(messages, BOB, reply).get("text"));
        assertEquals(original, messageId(post(messages, ALICE, originalDraft)));
        assertEquals(reply, messageId(post(messages, BOB, replyDraft)));

        var unreadBefore = get(CHAT + "/unread-summary", BOB);
        var reaction = messages + "/" + original + "/reaction";
        assertEquals(HttpStatus.OK, send(HttpRequest.PUT(reaction, Map.of("emoji", "👍")), BOB).getStatus());
        assertEquals(unreadBefore, get(CHAT + "/unread-summary", BOB));
        assertEquals(HttpStatus.OK, send(HttpRequest.DELETE(reaction), BOB).getStatus());

        assertEquals(HttpStatus.NO_CONTENT,
                send(HttpRequest.DELETE(messages + "/" + original + "/for-me"), BOB).getStatus());
        var unavailable = quote(messages, BOB, reply);
        assertEquals(false, unavailable.get("available"));
        assertNull(unavailable.get("text"));
        assertNull(unavailable.get("senderId"));
        assertEquals("Edited phrase", quote(messages, ALICE, reply).get("text"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(messages + "/" + original + "/context", BOB));
        assertStatus(HttpStatus.NOT_FOUND, () -> send(HttpRequest.PUT(reaction, Map.of("emoji", "👏")), BOB));

        assertEquals(HttpStatus.NO_CONTENT,
                send(HttpRequest.DELETE(messages + "/" + original + "/for-everyone"), ALICE).getStatus());
        assertEquals(false, quote(messages, ALICE, reply).get("available"));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> quote(String messages, String account, String replyId) {
        var items = (List<Map<String, Object>>) get(messages, account).get("messages");
        var response = items.stream().filter(message -> replyId.equals(message.get("id"))).findFirst().orElseThrow();
        return (Map<String, Object>) response.get("reply");
    }

    private static String messageId(Map<String, Object> result) {
        return (String) ((Map<?, ?>) result.get("message")).get("id");
    }

    private static void assertStatus(HttpStatus status, org.junit.jupiter.api.function.Executable action) {
        assertEquals(status, assertThrows(HttpClientResponseException.class, action).getStatus());
    }
}
