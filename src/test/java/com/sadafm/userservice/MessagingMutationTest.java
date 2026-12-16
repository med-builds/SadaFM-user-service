package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class MessagingMutationTest extends ApiTestBase {
    private static final String BASE = "/api/v1/conversations";
    @Inject ConversationService conversations;
    @Inject JdbcOperations jdbc;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        properties.put("sadafm.messaging.voice.enabled", "true");
        return properties;
    }

    @Test
    void editUsesSenderWindowAndExpectedVersionAndPreservesSendIdentity() {
        prepareUsers();
        var request = new StartConversationRequest(id("sam"), UUID.randomUUID(), "Original");
        var sent = conversations.start(id("alex"), request);
        var message = path(sent.conversationId(), sent.message().id());
        assertEquals(true, get(message + "/actions", "alex").get("canEdit"));
        assertEquals(false, get(message + "/actions", "sam").get("canEdit"));
        assertStatus(HttpStatus.NOT_FOUND, () -> patch(message, "sam", Map.of("text", "No")));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(message + "/actions", "outsider"));

        var edited = patch(message, "alex", Map.of("text", "Revised"));
        String firstVersion = (String) edited.get("editedAt");
        assertNotNull(firstVersion);
        assertEquals("Revised", conversations.history(id("sam"), sent.conversationId(), 20, null).messages().getFirst().text());
        assertEquals("Revised", conversations.start(id("alex"), request).message().text());
        assertStatus(HttpStatus.CONFLICT, () -> startChat("alex", Map.of(
                "recipientId", id("sam"), "clientMessageId", request.clientMessageId(), "text", "Revised")));
        assertStatus(HttpStatus.CONFLICT, () -> patch(message, "alex", Map.of("text", "Stale edit")));
        assertEquals(firstVersion, get(message + "/actions", "alex").get("editedAt"));

        var next = patch(message, "alex", Map.of("text", "Second revision", "expectedEditedAt", firstVersion));
        assertNotEquals(firstVersion, next.get("editedAt"));
        assertEquals(1, count("SELECT count(*) FROM user_service.messaging_event_outbox WHERE kind = 'MESSAGE_CREATED' AND user_id = ?", id("sam")));

        jdbc.execute(connection -> {
            try (var row = connection.prepareStatement("""
                    UPDATE user_service.message SET created_at = CURRENT_TIMESTAMP - interval '16 minutes' WHERE id = ?
                    """)) {
                row.setObject(1, sent.message().id());
                return row.executeUpdate();
            }
        });
        assertEquals(false, get(message + "/actions", "alex").get("canEdit"));
        assertStatus(HttpStatus.FORBIDDEN,
                () -> patch(message, "alex", Map.of("text", "Expired edit", "expectedEditedAt", next.get("editedAt"))));
    }

    @Test
    void memberDeletionKeepsPeerCopyAndSharedDeletionPurgesAudioAndUnread() {
        prepareUsers();
        var sent = conversations.start(id("alex"), new StartConversationRequest(id("sam"), UUID.randomUUID(), "Hello"));
        var conversation = sent.conversationId();
        var textPath = path(conversation, sent.message().id());
        assertEquals(1, unread("sam"));
        assertStatus(HttpStatus.NOT_FOUND, () -> send(HttpRequest.DELETE(textPath + "/for-everyone"), "sam"));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(textPath + "/for-me"), "sam").getStatus());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(textPath + "/for-me"), "sam").getStatus());
        assertEquals(0, unread("sam"));
        assertTrue(conversations.history(id("sam"), conversation, 20, null).messages().isEmpty());
        assertEquals("Hello", conversations.history(id("alex"), conversation, 20, null).messages().getFirst().text());

        var voice = conversations.sendMedia(id("alex"), conversation, UUID.randomUUID(),
                new MessagePayload("VOICE", null, "immutable-audio", null, null, null, 2_000, "audio/webm"),
                new byte[]{1, 2, 3}).message();
        var voicePath = path(conversation, voice.id());
        assertEquals(HttpStatus.OK, send(HttpRequest.GET(voicePath + "/voice"), "sam").getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(voicePath + "/for-everyone"), "alex").getStatus());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(voicePath + "/for-everyone"), "alex").getStatus());
        assertEquals(0, unread("sam"));
        var tombstone = conversations.history(id("sam"), conversation, 20, null).messages().getFirst();
        assertNotNull(tombstone.deletedAt());
        assertNull(tombstone.voice());
        assertStatus(HttpStatus.NOT_FOUND, () -> send(HttpRequest.GET(voicePath + "/voice"), "sam"));
        assertEquals(0, count("SELECT count(*) FROM user_service.message_voice WHERE message_id = ?", voice.id()));
    }

    @Test
    void deletingReadHiddenOrOwnMessagesNeverDecrementsAnUnrelatedUnreadMessage() {
        prepareUsers();
        var alex = id("alex");
        var sam = id("sam");
        var first = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Already read"));
        var thread = first.conversationId();
        conversations.advanceRead(sam, thread, new AdvanceConversationReadRequest(first.message().sequence()));
        var hidden = conversations.send(alex, thread, new SendMessageRequest(UUID.randomUUID(), "Hide me")).message();
        var remaining = conversations.send(alex, thread, new SendMessageRequest(UUID.randomUUID(), "Keep unread")).message();
        assertEquals(2, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(path(thread, hidden.id()) + "/for-me"), "sam").getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(path(thread, hidden.id()) + "/for-everyone"), "alex").getStatus());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(path(thread, first.message().id()) + "/for-everyone"), "alex").getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(path(thread, remaining.id()) + "/for-me"), "alex").getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(0, unread("alex"));
    }

    private void prepareUsers() {
        register("alex");
        register("sam");
        register("outsider");
        follow("alex", "sam");
        follow("sam", "alex");
        send(HttpRequest.PUT(BASE + "/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), "sam");
    }

    private static String path(UUID conversation, UUID message) {
        return BASE + "/" + conversation + "/messages/" + message;
    }

    private int unread(String who) {
        return ((Number) get(BASE + "/unread-summary", who).get("unreadMessages")).intValue();
    }

    private static void assertStatus(HttpStatus status, org.junit.jupiter.api.function.Executable action) {
        assertEquals(status, assertThrows(HttpClientResponseException.class, action).getStatus());
    }

    private long count(String sql, UUID message) {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement(sql)) {
                statement.setObject(1, message);
                try (var rows = statement.executeQuery()) {
                    rows.next();
                    return rows.getLong(1);
                }
            }
        });
    }
}
