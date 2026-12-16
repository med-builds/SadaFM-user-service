package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingModels.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MessagingNotificationPreviewTest extends ApiTestBase {
    @Inject ConversationService conversations;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        return properties;
    }

    @Test
    void previewsAreRecipientScopedOptInAndDoNotSurviveReadMuteOrQuietHours() {
        register("alice");
        register("bob");
        register("observer");
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PUT("/api/v1/conversations/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), "bob").getStatus());

        var first = conversations.start(id("alice"),
                new StartConversationRequest(id("bob"), UUID.randomUUID(), "First private message"));
        var chat = first.conversationId();
        var firstPath = preview(chat, first.message().id());
        String requestPath = "/api/v1/message-requests/" + chat;
        assertEquals(chat.toString(), get(requestPath, "bob").get("conversationId"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(requestPath, "alice"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(firstPath, "bob"));

        patch("/api/v1/users/me/preferences", "bob", Map.of(
                "notifications", Map.of("messagePreviews", true)));
        assertEquals("First private message", get(firstPath, "bob").get("text"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(firstPath, "alice"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(firstPath, "observer"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(preview(UUID.randomUUID(), first.message().id()), "bob"));

        conversations.acceptRequest(id("bob"), chat);
        assertStatus(HttpStatus.NOT_FOUND, () -> get(requestPath, "bob"));
        assertEquals("ACTIVE", get("/api/v1/conversations/" + chat, "bob").get("status"));
        var second = conversations.send(id("alice"), chat, new SendMessageRequest(UUID.randomUUID(), "Second message"));
        var secondPath = preview(chat, second.message().id());
        assertEquals("Second message", get(secondPath, "bob").get("text"));
        assertEquals(HttpStatus.OK, send(HttpRequest.PUT("/api/v1/conversations/" + chat + "/mute",
                Map.of("duration", "INDEFINITE")), "bob").getStatus());
        assertStatus(HttpStatus.NOT_FOUND, () -> get(secondPath, "bob"));
        assertEquals(HttpStatus.OK, send(HttpRequest.PUT("/api/v1/conversations/" + chat + "/mute",
                Map.of("duration", "OFF")), "bob").getStatus());

        var now = LocalTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.MINUTES);
        patch("/api/v1/users/me/preferences", "bob", Map.of(
                "notifications", Map.of("quietHours", Map.of(
                        "start", now.minusMinutes(2).toString(), "end", now.plusMinutes(2).toString(),
                        "timezone", "UTC"))));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(secondPath, "bob"));
        assertEquals(second.message().sequence(), conversations.advanceRead(
                id("bob"), chat, new AdvanceConversationReadRequest(second.message().sequence())).lastReadSequence());
    }

    private static void assertStatus(HttpStatus status, org.junit.jupiter.api.function.Executable action) {
        assertEquals(status, assertThrows(HttpClientResponseException.class, action).getStatus());
    }

    private static String preview(UUID conversationId, UUID messageId) {
        return "/api/v1/conversations/" + conversationId + "/notification-preview/" + messageId;
    }
}
