package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.MessagingModels.ConversationStatus;
import com.sadafm.userservice.messaging.MessagingModels.MessageRequestStatus;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.ConversationRepository;
import com.sadafm.userservice.messaging.MessagingService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class MessagingExpiryTest extends ApiTestBase {
    @Inject MessagingService conversations;
    @Inject ConversationRepository store;
    @Inject MessageRequestExpiry expiry;
    @Inject JdbcOperations jdbc;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        return properties;
    }

    @Test
    void expiryClosesPendingRequestAndMutualConsentReopensTheSamePair() {
        register("alex");
        register("sam");
        var sender = id("alex");
        var recipient = id("sam");
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    INSERT INTO user_service.messaging_account_policy (user_id, contact_policy)
                    SELECT id, 'ALLOW_REQUESTS' FROM user_service.users
                    """)) {
                return statement.executeUpdate();
            }
        });
        var initial = conversations.start(sender, new StartConversationRequest(recipient, UUID.randomUUID(), "Hello"));
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE user_service.message_request SET expires_at = CURRENT_TIMESTAMP - INTERVAL '1 minute'
                    WHERE conversation_id = ?
                    """)) {
                statement.setObject(1, initial.conversationId());
                return statement.executeUpdate();
            }
        });
        assertTrue(conversations.pendingRequests(recipient).isEmpty());
        long senderRevision = store.revision(sender);
        long recipientRevision = store.revision(recipient);
        expiry.reconcile();
        assertEquals(senderRevision + 1, store.revision(sender));
        assertEquals(recipientRevision + 1, store.revision(recipient));
        expiry.reconcile();
        assertEquals(senderRevision + 1, store.revision(sender));
        assertEquals(recipientRevision + 1, store.revision(recipient));
        assertEquals(ConversationStatus.CLOSED, store.findForMember(initial.conversationId(), sender).orElseThrow().status());
        assertEquals(MessageRequestStatus.EXPIRED, store.findRequest(initial.conversationId(), recipient).orElseThrow().status());
        send(HttpRequest.POST("/api/v1/users/" + recipient + "/follow", Map.of()), "alex");
        send(HttpRequest.POST("/api/v1/users/" + sender + "/follow", Map.of()), "sam");
        var reopened = conversations.start(sender, new StartConversationRequest(recipient, UUID.randomUUID(), "Hello again"));
        assertEquals(initial.conversationId(), reopened.conversationId());
        assertEquals(ConversationStatus.ACTIVE, reopened.status());
        assertEquals(2L, reopened.message().sequence());
    }
}
