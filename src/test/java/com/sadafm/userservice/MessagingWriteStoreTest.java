package com.sadafm.userservice;

import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.domain.MessagePayload;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.transaction.SynchronousTransactionManager;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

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
                    INSERT INTO user_service.messaging_account_policy (user_id, contact_policy)
                    SELECT id, 'ALLOW_REQUESTS' FROM user_service.users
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
            var rolledBack = conversations.appendMessageReturning(UUID.randomUUID(), conversationId, sender,
                    clientMessageId, MessagePayload.text("Rolled back"), at).orElseThrow();
            assertEquals(1L, rolledBack.sequence());
            assertEquals(2, conversations.updateMemberActivity(conversationId, sender, recipient, at, true));
            throw new IllegalStateException("Simulated failure after writes");
        }));
        assertTrue(conversations.findMessage(sender, clientMessageId).isEmpty());

        transactions.executeWrite(status -> {
            var messageId = UUID.randomUUID();
            var inserted = conversations.appendMessageReturning(messageId, conversationId, sender,
                    clientMessageId, MessagePayload.text("Hello"), at).orElseThrow();
            assertEquals(1L, inserted.sequence(), "rollback also restores sequence allocation");
            assertEquals(messageId, inserted.id());
            assertEquals("Hello", inserted.text());
            assertEquals(2, conversations.updateMemberActivity(conversationId, sender, recipient, at, true));
            assertTrue(conversations.appendMessageReturning(UUID.randomUUID(), conversationId, sender,
                    clientMessageId, MessagePayload.text("Different"), at).isEmpty());
            var following = conversations.appendMessageReturning(UUID.randomUUID(), conversationId, sender,
                    UUID.randomUUID(), MessagePayload.text("Following"), at).orElseThrow();
            assertEquals(2L, following.sequence(), "a client ID collision does not consume a sequence");
            return null;
        });
        assertEquals(1, conversations.inbox(recipient, null, null, 10).getFirst().unreadCount());
        assertEquals(0, conversations.inbox(sender, null, null, 10).getFirst().unreadCount());
    }

    @Test
    void concurrentCounterWritersAllocateOneSequencePerCommittedMessage() throws Exception {
        register("alex");
        register("sam");
        UUID sender = id("alex"), recipient = id("sam"), thread = UUID.randomUUID();
        var pair = com.sadafm.userservice.shared.model.UserPair.of(sender, recipient);
        Instant at = Instant.parse("2026-01-01T00:00:00Z");
        transactions.executeWrite(status -> {
            conversations.createConversation(thread, pair.low(), pair.high(), ConversationStatus.ACTIVE, at);
            conversations.addMember(thread, sender, at);
            conversations.addMember(thread, recipient, at);
            return null;
        });
        int unique = 12;
        var ready = new CountDownLatch(1);
        var duplicate = UUID.randomUUID();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var sends = new java.util.ArrayList<java.util.concurrent.Future<java.util.Optional<Long>>>();
            for (int i = 0; i <= unique; i++) {
                UUID clientId = i < 2 ? duplicate : UUID.randomUUID();
                sends.add(executor.submit(() -> {
                    assertTrue(ready.await(5, TimeUnit.SECONDS));
                    return transactions.executeWrite(status -> conversations.appendMessageReturning(
                            UUID.randomUUID(), thread, sender, clientId, MessagePayload.text("Concurrent"), at)
                            .map(com.sadafm.userservice.messaging.domain.ChatMessageRow::sequence));
                }));
            }
            ready.countDown();
            var allocated = new java.util.ArrayList<Long>();
            for (var sent : sends) sent.get(10, TimeUnit.SECONDS).ifPresent(allocated::add);
            assertEquals(java.util.stream.LongStream.rangeClosed(1, unique).boxed().toList(),
                    allocated.stream().sorted().toList());
        }
    }
}
