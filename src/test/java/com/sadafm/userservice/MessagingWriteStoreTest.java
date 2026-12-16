package com.sadafm.userservice;

import com.sadafm.userservice.messaging.ConversationRepository;
import com.sadafm.userservice.messaging.MessageRepository.Writes;
import com.sadafm.userservice.messaging.MessageRepository;
import com.sadafm.userservice.messaging.MessagingModels.ConversationStatus;
import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.shared.model.UserPair;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.transaction.SynchronousTransactionManager;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessagingWriteStoreTest extends ApiTestBase {
    @Inject
    ConversationRepository conversations;

    @Inject Writes writes;
    @Inject MessageRepository messages;

    @Inject
    SynchronousTransactionManager<Connection> transactions;

    @Inject
    JdbcOperations jdbc;

    @Test
    void returnsAllocatedSequencesAndInsertedRowsAndUpdatesBothMembers() {
        register("alex");
        register("sam");
        var sender = id("alex");
        var recipient = id("sam");
        var low = sender.toString().compareTo(recipient.toString()) < 0 ? sender : recipient;
        var high = low.equals(sender) ? recipient : sender;
        var conversationId = UUID.randomUUID();
        var clientMessageId = UUID.randomUUID();
        var at = Instant.parse("2026-01-01T00:00:00Z");

        transactions.executeWrite(status -> {
            assertEquals(1, conversations.createConversation(conversationId, low, high, ConversationStatus.ACTIVE, at));
            conversations.addMembers(conversationId, low, high, at);
            return null;
        });

        assertThrows(IllegalStateException.class, () -> transactions.executeWrite(status -> {
            var rolledBack = writes.appendMessage(conversationId, sender, recipient,
                    clientMessageId, MessagePayload.text("Rolled back"), at, true).orElseThrow();
            assertEquals(1L, rolledBack.message().sequence());
            assertEquals(0L, rolledBack.senderUnread());
            throw new IllegalStateException("Simulated failure after writes");
        }));
        assertTrue(messages.findMessage(sender, clientMessageId).isEmpty());

        transactions.executeWrite(status -> {
            var inserted = writes.appendMessage(conversationId, sender, recipient,
                    clientMessageId, MessagePayload.text("Hello"), at, true).orElseThrow();
            assertEquals(1L, inserted.message().sequence(), "rollback also restores sequence allocation");
            assertEquals(expectedIdVersion(), inserted.message().id().version());
            assertEquals("Hello", inserted.message().text());
            assertEquals(conversationId, inserted.message().conversationId());
            assertEquals(sender, inserted.message().senderId());
            assertEquals(clientMessageId, inserted.message().clientMessageId());
            assertEquals(at, inserted.message().createdAt());
            assertEquals("TEXT", inserted.message().kind());
            assertNull(inserted.message().editedAt());
            assertNull(inserted.message().deletedAt());
            assertNull(inserted.message().durationMs());
            assertNull(inserted.message().replyToMessageId());
            assertEquals(inserted.message(), messages.findMessage(sender, clientMessageId).orElseThrow());
            assertEquals(0L, inserted.senderUnread());
            assertTrue(writes.appendMessage(conversationId, sender, recipient,
                    clientMessageId, MessagePayload.text("Different"), at, true).isEmpty());
            var following = writes.appendMessage(conversationId, sender, recipient,
                    UUID.randomUUID(), MessagePayload.text("Following"), at, true).orElseThrow();
            assertEquals(2L, following.message().sequence(), "a client ID collision does not consume a sequence");
            return null;
        });
        assertEquals(2, conversations.inbox(recipient, null, null, 10).getFirst().unreadCount());
        assertEquals(0, conversations.inbox(sender, null, null, 10).getFirst().unreadCount());
    }

    @Test
    void concurrentCounterWritersAllocateOneSequencePerCommittedMessage() throws Exception {
        register("alex");
        register("sam");
        UUID sender = id("alex"), recipient = id("sam"), thread = UUID.randomUUID();
        var pair = UserPair.of(sender, recipient);
        Instant at = Instant.parse("2026-01-01T00:00:00Z");
        transactions.executeWrite(status -> {
            conversations.createConversation(thread, pair.low(), pair.high(), ConversationStatus.ACTIVE, at);
            conversations.addMembers(thread, pair.low(), pair.high(), at);
            return null;
        });
        int unique = 12;
        var ready = new CountDownLatch(1);
        var duplicate = UUID.randomUUID();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var sends = new ArrayList<Future<Optional<Long>>>();
            for (int i = 0; i <= unique; i++) {
                UUID clientId = i < 2 ? duplicate : UUID.randomUUID();
                sends.add(executor.submit(() -> {
                    assertTrue(ready.await(5, TimeUnit.SECONDS));
                    return transactions.executeWrite(status -> writes.appendMessage(
                            thread, sender, recipient, clientId, MessagePayload.text("Concurrent"), at, true)
                            .map(result -> result.message().sequence()));
                }));
            }
            ready.countDown();
            var allocated = new ArrayList<Long>();
            for (var sent : sends) sent.get(10, TimeUnit.SECONDS).ifPresent(allocated::add);
            assertEquals(LongStream.rangeClosed(1, unique).boxed().toList(),
                    allocated.stream().sorted().toList());
        }
        assertEquals(unique, conversations.inbox(recipient, null, null, 10).getFirst().unreadCount());
    }

    private int expectedIdVersion() {
        return jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("SELECT current_setting('server_version_num')::integer");
                 var rows = statement.executeQuery()) {
                rows.next();
                return rows.getInt(1) >= 180000 ? 7 : 4;
            }
        });
    }
}
