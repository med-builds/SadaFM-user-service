package com.sadafm.userservice;

import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ReadCursorReturningTest extends ApiTestBase {
    @Inject ConversationService conversations;
    @Inject ConversationStore store;
    @Inject JdbcOperations jdbc;
    @Inject List<UserStreamRefresh> streams;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        properties.put("sadafm.messaging.admission.sender-limit", "50");
        properties.put("sadafm.messaging.admission.pair-limit", "30");
        return properties;
    }

    @Test
    void readUpdatesPrivateCursorAndUnreadAndOnlySyncsWithTheReader() throws Exception {
        register("alice");
        register("bob");
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PUT("/api/v1/conversations/privacy",
                Map.of("contactPolicy", "ALLOW_REQUESTS")), "alice").getStatus());
        UUID alice = id("alice");
        UUID bob = id("bob");
        var first = conversations.start(bob, new StartConversationRequest(alice, UUID.randomUUID(), "Oldest"));
        UUID conversation = first.conversationId();
        assertTrue(conversations.acceptRequest(alice, conversation));
        conversations.send(bob, conversation, new SendMessageRequest(UUID.randomUUID(), "Hidden"));
        conversations.send(bob, conversation, new SendMessageRequest(UUID.randomUUID(), "Deleted"));
        conversations.send(bob, conversation, new SendMessageRequest(UUID.randomUUID(), "Visible"));
        jdbc.execute(connection -> {
            try (var hide = connection.prepareStatement("""
                    INSERT INTO user_service.message_visibility (message_id, user_id)
                    SELECT id, ? FROM user_service.message WHERE conversation_id = ? AND sequence = 2
                    """);
                 var delete = connection.prepareStatement("""
                    UPDATE user_service.message SET deleted_at = NOW() WHERE conversation_id = ? AND sequence = 3
                    """)) {
                hide.setObject(1, alice);
                hide.setObject(2, conversation);
                assertEquals(1, hide.executeUpdate());
                delete.setObject(1, conversation);
                return delete.executeUpdate();
            }
        });
        var sync = streams.stream().filter(stream -> "messaging.refresh".equals(stream.eventName()))
                .findFirst().orElseThrow();
        long revision = sync.revision(alice);
        long peerRevision = sync.revision(bob);
        String detailsPath = "/api/v1/conversations/" + conversation;
        var peerCursor = get(detailsPath, "bob").get("lastReadSequence");
        assertNotNull(peerCursor);
        var result = http.retrieve(withDpop(HttpRequest.PUT(detailsPath + "/read", Map.of("throughSequence", 3)), "alice"), MAP);
        assertEquals(1L, ((Number) result.get("lastReadSequence")).longValue());
        assertEquals(1L, ((Number) result.get("unreadCount")).longValue());
        assertEquals(1L, conversations.inbox(alice, 10, null, null).items().getFirst().unreadCount());
        assertEquals(revision + 1, sync.revision(alice));
        assertEquals(peerRevision, sync.revision(bob));
        var repeated = conversations.advanceRead(alice, conversation, new AdvanceConversationReadRequest(0L));
        assertEquals(1L, repeated.lastReadSequence());
        assertEquals(1L, repeated.unreadCount());
        assertEquals(revision + 1, sync.revision(alice));

        var go = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var low = pool.submit(() -> {
                assertTrue(go.await(3, TimeUnit.SECONDS));
                return conversations.advanceRead(alice, conversation, new AdvanceConversationReadRequest(1L)).lastReadSequence();
            });
            var high = pool.submit(() -> {
                assertTrue(go.await(3, TimeUnit.SECONDS));
                return conversations.advanceRead(alice, conversation, new AdvanceConversationReadRequest(100L));
            });
            go.countDown();
            var latest = high.get(5, TimeUnit.SECONDS);
            assertEquals(4L, latest.lastReadSequence());
            assertEquals(0L, latest.unreadCount());
            long observedLow = low.get(5, TimeUnit.SECONDS);
            assertTrue(observedLow == 1 || observedLow == 4);
        }
        assertEquals(4L, store.findMemberState(conversation, alice).orElseThrow().lastReadSequence());
        assertEquals(0L, conversations.inbox(alice, 10, null, null).items().getFirst().unreadCount());
        assertEquals(revision + 2, sync.revision(alice));
        assertEquals(4L, ((Number) get(detailsPath, "alice").get("lastReadSequence")).longValue());
        assertEquals(peerCursor, get(detailsPath, "bob").get("lastReadSequence"));
        assertEquals(peerRevision, sync.revision(bob));

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST("/api/v1/users/" + bob + "/block", Map.of()), "alice").getStatus());
        long restrictedRevision = sync.revision(alice);
        assertThrows(RuntimeException.class, () -> conversations.advanceRead(alice, conversation, new AdvanceConversationReadRequest(100L)));
        assertEquals(restrictedRevision, sync.revision(alice));
    }
}
