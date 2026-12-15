package com.sadafm.userservice;

import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.transaction.SynchronousTransactionManager;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessagingWriteStoreTest extends ApiTestBase {
    @Inject
    ConversationStore conversations;

    @Inject
    SynchronousTransactionManager<Connection> transactions;

    @Inject
    JdbcOperations jdbc;

    @Test
    void returnsAllocatedSequencesAndInsertedRowsAndUpdatesBothMembers() {
        register("alex");
        register("sam");
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    INSERT INTO user_service.user_preferences (user_id, preferences)
                    SELECT id, jsonb_build_object('privacy', jsonb_build_object('messagingContactPolicy', 'ALLOW_REQUESTS'))
                    FROM user_service.users
                    """)) {
                return statement.executeUpdate();
            }
        });
        var sender = id("alex");
        var recipient = id("sam");
        var low = sender.toString().compareTo(recipient.toString()) < 0 ? sender : recipient;
        var high = low.equals(sender) ? recipient : sender;
        var conversationId = UUID.randomUUID();
        var clientMessageId = UUID.randomUUID();
        var at = Instant.parse("2026-01-01T00:00:00Z");

        transactions.executeWrite(status -> {
            assertEquals(1, conversations.createConversation(conversationId, low, high, ConversationStatus.ACTIVE, at));
            assertEquals(1, conversations.addMember(conversationId, sender, at));
            assertEquals(1, conversations.addMember(conversationId, recipient, at));
            return null;
        });

        assertThrows(IllegalStateException.class, () -> transactions.executeWrite(status -> {
            var sequence = conversations.allocateSequence(conversationId, at).orElseThrow();
            assertEquals(1L, sequence);
            conversations.insertMessageReturning(UUID.randomUUID(), conversationId, sequence, sender,
                    clientMessageId, "Rolled back", at).orElseThrow();
            assertEquals(2, conversations.updateMemberActivity(conversationId, sender, recipient, at, true));
            throw new IllegalStateException("Simulated failure after writes");
        }));
        assertTrue(conversations.findMessage(sender, clientMessageId).isEmpty());

        transactions.executeWrite(status -> {
            var sequence = conversations.allocateSequence(conversationId, at).orElseThrow();
            assertEquals(1L, sequence, "rollback also restores sequence allocation");
            var messageId = UUID.randomUUID();
            var inserted = conversations.insertMessageReturning(messageId, conversationId, sequence, sender,
                    clientMessageId, "Hello", at).orElseThrow();
            assertEquals(messageId, inserted.id());
            assertEquals("Hello", inserted.text());
            assertEquals(2, conversations.updateMemberActivity(conversationId, sender, recipient, at, true));
            var nextSequence = conversations.allocateSequence(conversationId, at).orElseThrow();
            assertEquals(2L, nextSequence);
            assertTrue(conversations.insertMessageReturning(UUID.randomUUID(), conversationId, nextSequence, sender,
                    clientMessageId, "Different", at).isEmpty());
            return null;
        });
        assertEquals(1, conversations.inbox(recipient, null, null, 10).getFirst().unreadCount());
        assertEquals(0, conversations.inbox(sender, null, null, 10).getFirst().unreadCount());
    }
}
