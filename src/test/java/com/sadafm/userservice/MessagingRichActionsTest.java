package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingService;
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
    @Inject MessagingService conversations;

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
        var started = startChat(ALICE,
                Map.of("recipientId", id(BOB), "clientMessageId", UUID.randomUUID(), "text", "Hello"));
        var chat = (String) started.get("conversationId");
        conversations.acceptRequest(id(BOB), UUID.fromString(chat));
        var messages = CHAT + "/" + chat + "/messages";
        var originalDraft = Map.of("clientMessageId", UUID.randomUUID(), "text", "Original phrase");
        String original = messageId(sendChat(chat, ALICE, originalDraft));
        var replyDraft = Map.of("clientMessageId", UUID.randomUUID(), "text", "My reply", "replyToMessageId", original);
        String reply = messageId(sendChat(chat, BOB, replyDraft));
        assertEquals("Original phrase", quote(messages, BOB, reply).get("text"));
        assertEquals(original, get(messages + "/" + original + "/context", BOB).get("anchorMessageId"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(messages + "/" + original + "/context", OUTSIDER));

        var patch = new LinkedHashMap<String, Object>();
        patch.put("text", "Edited phrase");
        patch.put("expectedEditedAt", null);
        assertNotNull(editChat(messages + "/" + original, ALICE, patch).get("editedAt"));
        assertEquals("Edited phrase", quote(messages, BOB, reply).get("text"));
        assertEquals(original, messageId(sendChat(chat, ALICE, originalDraft)));
        assertEquals(reply, messageId(sendChat(chat, BOB, replyDraft)));

        var unreadBefore = get(CHAT + "/unread-summary", BOB);
        var reaction = messages + "/" + original + "/reaction";
        assertEquals(HttpStatus.OK, messageMutation(reaction, BOB, "REACT", "reaction", Map.of("emoji", "👍")).getStatus());
        assertEquals(unreadBefore, get(CHAT + "/unread-summary", BOB));
        var hydrated = conversations.history(id(BOB), UUID.fromString(chat), 10, null).messages();
        var originalMessage = hydrated.stream().filter(row -> row.id().toString().equals(original)).findFirst().orElseThrow();
        var replyMessage = hydrated.stream().filter(row -> row.id().toString().equals(reply)).findFirst().orElseThrow();
        assertEquals(1, originalMessage.reactions().size());
        assertEquals("👍", originalMessage.reactions().getFirst().emoji());
        assertTrue(originalMessage.reactions().getFirst().reactedByMe());
        assertEquals("Edited phrase", replyMessage.reply().text());
        assertEquals(HttpStatus.OK, messageMutation(reaction, BOB, "UNREACT", null, null).getStatus());

        assertEquals(HttpStatus.NO_CONTENT,
                messageMutation(messages + "/" + original, BOB, "DELETE_FOR_ME", null, null).getStatus());
        var unavailable = quote(messages, BOB, reply);
        assertEquals(false, unavailable.get("available"));
        assertNull(unavailable.get("text"));
        assertNull(unavailable.get("senderId"));
        assertEquals("Edited phrase", quote(messages, ALICE, reply).get("text"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(messages + "/" + original + "/context", BOB));
        assertStatus(HttpStatus.NOT_FOUND, () -> messageMutation(reaction, BOB, "REACT", "reaction", Map.of("emoji", "👏")));

        assertEquals(HttpStatus.NO_CONTENT,
                messageMutation(messages + "/" + original, ALICE, "DELETE_FOR_EVERYONE", null, null).getStatus());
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
