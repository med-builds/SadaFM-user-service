package com.sadafm.userservice;

import com.sadafm.userservice.dm.dto.DmStreamEvent;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import io.micronaut.transaction.TransactionOperations;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DmApiTest extends ApiTestBase {
    private static final String DM = "/api/v1/dm";
    private static final String ALICE = "dm_alice";
    private static final String BOB = "dm_bobby";
    private static final String CAROL = "dm_carol";

    @Inject TransactionOperations<Connection> transactions;
    @Inject NotificationStreamRegistry streams;

    @Override
    public Map<String, String> getProperties() {
        var props = new LinkedHashMap<>(super.getProperties());
        props.put("jtalk.dm.max-burst-per-five-seconds", "100");
        props.put("jtalk.dm.max-messages-per-minute", "100");
        props.put("notifications.internal-secret", "dm-test-internal-only");
        return props;
    }

    @Test
    void existingBlockRoutesAndAccountPolicyControlNewMessages() throws Exception {
        reset(false);
        assertEquals(HttpStatus.NO_CONTENT, block(BOB, ALICE).getStatus());
        assertStatus(HttpStatus.FORBIDDEN, () -> open(ALICE, BOB));
        assertStatus(HttpStatus.FORBIDDEN, () -> open(BOB, ALICE));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(userPath(ALICE, "/block")), BOB).getStatus());

        setContactPolicy("OFF");
        assertStatus(HttpStatus.FORBIDDEN, () -> open(ALICE, BOB));
        setContactPolicy("ALLOW_REQUESTS");
        String conversation = open(ALICE, BOB);
        assertEquals(HttpStatus.NO_CONTENT, block(BOB, ALICE).getStatus());
        assertStatus(HttpStatus.FORBIDDEN, () -> message(conversation, UUID.randomUUID(), "Blocked"));
    }

    @Test
    void concurrentRetriesCreateOneMessageAndCountOneUnreadConversation() throws Exception {
        reset(true);
        String conversation = open(ALICE, BOB);
        UUID clientId = UUID.randomUUID();
        var events = new LinkedBlockingQueue<DmStreamEvent>();
        var sink = streams.register(id(BOB));
        var subscription = sink.asFlux().subscribe(event -> {
            if (event.getData() instanceof DmStreamEvent dm && "DM_MESSAGE_CREATED".equals(dm.type())) events.add(dm);
        });
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> message(conversation, clientId, "Hello"));
            var second = executor.submit(() -> message(conversation, clientId, "Hello"));
            String messageId = (String) first.get().get("id");
            assertEquals(messageId, second.get().get("id"));
            var event = events.poll(1, TimeUnit.SECONDS);
            assertNotNull(event);
            assertEquals(messageId, event.message().id().toString());
            assertTrue(events.isEmpty(), "An idempotent replay must not emit another creation event");
        } finally {
            subscription.dispose();
            streams.unregister(id(BOB), sink);
        }
        assertEquals(1, items(get(messages(conversation), BOB)).size());
        assertStatus(HttpStatus.CONFLICT, () -> message(conversation, clientId, "Changed payload"));
        accept(conversation);
        message(conversation, UUID.randomUUID(), "Second hello");
        assertEquals(1, unread(BOB));
        String other = open(ALICE, CAROL);
        assertStatus(HttpStatus.CONFLICT, () -> message(other, clientId, "Hello"));
    }

    @Test
    void messageCursorKeepsMicrosecondsAndReadCursorCannotMoveBackwardOrAcrossThreads() throws Exception {
        reset(true);
        String conversation = open(ALICE, BOB);
        String first = (String) message(conversation, UUID.randomUUID(), "one").get("id");
        accept(conversation);
        String second = (String) message(conversation, UUID.randomUUID(), "two").get("id");
        String other = open(ALICE, CAROL);
        String foreign = (String) message(other, UUID.randomUUID(), "other thread").get("id");
        transactions.executeWrite(tx -> {
            try (var sql = tx.getConnection().prepareStatement(
            "UPDATE dm_schema.dm_messages SET created_at = TIMESTAMPTZ '2026-12-01 00:00:00' + ? * INTERVAL '1 microsecond' WHERE id = ?")) {
                sql.setInt(1, 101);
                sql.setObject(2, UUID.fromString(first));
                sql.executeUpdate();
                sql.setInt(1, 102);
                sql.setObject(2, UUID.fromString(second));
                sql.executeUpdate();
                return null;
            } catch (SQLException ex) {
                throw new IllegalStateException(ex);
            }
        });
        var page = get(messages(conversation) + "?size=1", BOB);
        assertEquals(second, items(page).getFirst().get("id"));
        assertEquals(first, items(get(messages(conversation) + "?size=1&cursor=" + page.get("nextCursor"), BOB)).getFirst().get("id"));
        read(conversation, foreign);
        assertEquals(1, unread(BOB));
        read(conversation, second);
        read(conversation, first);
        assertEquals(0, unread(BOB));
        assertEquals(second, items(get(DM + "/conversations", BOB)).getFirst().get("lastReadMessageId"));
    }

    @Test
    void repliesAndContextRespectMembershipAndSelfDeletion() throws Exception {
        reset(true);
        String conversation = open(ALICE, BOB);
        String first = (String) message(conversation, UUID.randomUUID(), "original").get("id");
        accept(conversation);
        String second = (String) message(conversation, UUID.randomUUID(), "middle").get("id");
        var reply = post(messages(conversation), ALICE, Map.of("clientMsgId", UUID.randomUUID(), "kind", "TEXT",
            "body", "a reply", "replyToMessageId", first));
        assertEquals(first, ((Map<?, ?>) reply.get("reply")).get("messageId"));
        assertEquals("original", ((Map<?, ?>) reply.get("reply")).get("snippet"));
        var context = get(messages(conversation) + "/" + second + "/context?limitPerSide=1", BOB);
        assertEquals(second, context.get("anchorMessageId"));
        assertEquals(List.of(first, second, reply.get("id")), items(context).stream().map(item -> item.get("id")).toList());
        assertEquals("private, no-store", send(HttpRequest.GET(messages(conversation)), BOB).header("Cache-Control"));
        assertStatus(HttpStatus.FORBIDDEN, () -> get(messages(conversation) + "/" + second + "/context", CAROL));

        String other = open(ALICE, CAROL);
        message(other, UUID.randomUUID(), "request");
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(DM + "/conversations/" + other + "/accept", ""), CAROL).getStatus());
        assertStatus(HttpStatus.BAD_REQUEST, () -> post(messages(other), ALICE, Map.of("clientMsgId", UUID.randomUUID(),
            "kind", "TEXT", "body", "cross-thread", "replyToMessageId", first)));

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(DM + "/messages/" + first + "?scope=SELF"), BOB).getStatus());
        assertStatus(HttpStatus.NOT_FOUND, () -> get(messages(conversation) + "/" + first + "/context", BOB));
        var masked = (Map<?, ?>) items(get(messages(conversation), BOB)).getFirst().get("reply");
        assertEquals(true, masked.get("deleted"));
        assertNull(masked.get("snippet"));
        assertStatus(HttpStatus.BAD_REQUEST, () -> post(messages(conversation), BOB,
            Map.of("clientMsgId", UUID.randomUUID(), "kind", "TEXT", "body", "hidden quote", "replyToMessageId", first)));
        assertNotNull(items(get(messages(conversation), ALICE)).getFirst().get("reply"));
        send(HttpRequest.DELETE(DM + "/messages/" + first + "?scope=EVERYONE"), ALICE);
        var deleted = (Map<?, ?>) items(get(messages(conversation), ALICE)).getFirst().get("reply");
        assertEquals(true, deleted.get("deleted"));
        assertNull(deleted.get("snippet"));
    }

    @Test
    void linkedCorrectionDoesNotDiscloseTheOriginalAfterItIsHidden() throws Exception {
        reset(true);
        String thread = open(ALICE, BOB);
        String original = "Private original wording";
        String parent = (String) message(thread, UUID.randomUUID(), original).get("id");
        accept(thread);
        send(HttpRequest.DELETE(DM + "/messages/" + parent + "?scope=SELF"), BOB);

        var bobEvents = new LinkedBlockingQueue<DmStreamEvent>();
        var bob = streams.register(id(BOB));
        var subscription = bob.asFlux().subscribe(frame -> {
            if (frame.getData() instanceof DmStreamEvent event) bobEvents.add(event);
        });
        try {
            var sent = post(messages(thread), ALICE, Map.of("kind", "CORRECTION", "clientMsgId", UUID.randomUUID(),
                "body", original, "correctedBody", "Suggested wording", "replyToMessageId", parent));
            String messageId = (String) sent.get("id");
            assertNull(sent.get("body"));
            assertEquals(original, ((Map<?, ?>) sent.get("reply")).get("snippet"));

            var received = bobEvents.poll(1, TimeUnit.SECONDS);
            assertNotNull(received);
            assertNull(received.message().body());
            assertEquals("Suggested wording", received.message().correctedBody());
            assertTrue(received.message().reply().deleted());
            assertNull(received.message().reply().snippet());

            // Simulate a historic linked correction containing the removed duplicate.
            transactions.executeWrite(tx -> {
                try (var body = tx.getConnection().prepareStatement(
                         "UPDATE dm_schema.dm_messages SET body = ? WHERE id = ?");
                     var preview = tx.getConnection().prepareStatement(
                         "UPDATE dm_schema.dm_conversations SET last_message_preview = ? WHERE id = ?")) {
                    body.setString(1, original);
                    body.setObject(2, UUID.fromString(messageId));
                    body.executeUpdate();
                    preview.setString(1, "Correction: " + original);
                    preview.setObject(2, UUID.fromString(thread));
                    preview.executeUpdate();
                    return null;
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            });
            var stored = items(get(messages(thread), BOB)).getFirst();
            assertNull(stored.get("body"));
            assertNull(((Map<?, ?>) stored.get("reply")).get("snippet"));
            assertEquals("Correction", items(get(DM + "/conversations", BOB)).getFirst().get("lastMessagePreview"));

            patch(DM + "/messages/" + messageId, ALICE, Map.of("correctedBody", "Edited wording"));
            var edited = bobEvents.poll(1, TimeUnit.SECONDS);
            assertNotNull(edited);
            assertNull(edited.message().body());
            assertEquals("Edited wording", edited.message().correctedBody());

            var nested = post(messages(thread), BOB, Map.of("kind", "TEXT", "clientMsgId", UUID.randomUUID(),
                "body", "Reply to suggestion", "replyToMessageId", messageId));
            assertEquals("Correction", ((Map<?, ?>) nested.get("reply")).get("snippet"));
        } finally {
            subscription.dispose();
            streams.unregister(id(BOB), bob);
        }
    }

    @Test
    void liveChangesShareTheDurableSequenceAndProtectViewerSpecificReplyQuotes() throws Exception {
        reset(true);
        String thread = open(ALICE, BOB);
        String parent = (String) message(thread, UUID.randomUUID(), "Never leak this hidden original").get("id");
        accept(thread);
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(DM + "/messages/" + parent + "?scope=SELF"), BOB).getStatus());
        long baseline = ((Number) get(messages(thread), ALICE).get("sequence")).longValue();
        var aliceEvents = new LinkedBlockingQueue<DmStreamEvent>();
        var bobEvents = new LinkedBlockingQueue<DmStreamEvent>();
        var carolEvents = new LinkedBlockingQueue<DmStreamEvent>();
        var alice = streams.register(id(ALICE));
        var bob = streams.register(id(BOB));
        var carol = streams.register(id(CAROL));
        var aliceSub = alice.asFlux().subscribe(frame -> {
            if (frame.getData() instanceof DmStreamEvent event) aliceEvents.add(event);
        });
        var bobSub = bob.asFlux().subscribe(frame -> {
            if (frame.getData() instanceof DmStreamEvent event) bobEvents.add(event);
        });
        var carolSub = carol.asFlux().subscribe(frame -> {
            if (frame.getData() instanceof DmStreamEvent event) carolEvents.add(event);
        });
        try {
            var reply = post(messages(thread), ALICE, Map.of("kind", "TEXT", "clientMsgId", UUID.randomUUID(),
                "body", "Fresh reply", "replyToMessageId", parent));
            UUID replyId = UUID.fromString((String) reply.get("id"));
            var sent = aliceEvents.poll(1, TimeUnit.SECONDS);
            var received = bobEvents.poll(1, TimeUnit.SECONDS);
            assertNotNull(sent);
            assertNotNull(received);
            assertEquals("DM_MESSAGE_CREATED", received.type());
            assertEquals(baseline + 1, sent.sequence());
            assertEquals(sent.sequence(), received.sequence());
            assertEquals(replyId, sent.message().id());
            assertEquals(replyId, received.message().id());
            assertEquals("Never leak this hidden original", sent.message().reply().snippet());
            assertTrue(received.message().reply().deleted());
            assertNull(received.message().reply().snippet());
            assertEquals(UUID.fromString(parent), received.message().reply().messageId());

            patch(DM + "/messages/" + replyId, ALICE, Map.of("body", "Updated reply"));
            var ownEdit = aliceEvents.poll(1, TimeUnit.SECONDS);
            var peerEdit = bobEvents.poll(1, TimeUnit.SECONDS);
            assertNotNull(ownEdit);
            assertNotNull(peerEdit);
            assertEquals("DM_MESSAGE_UPDATED", ownEdit.type());
            assertEquals(baseline + 2, ownEdit.sequence());
            assertEquals(ownEdit.sequence(), peerEdit.sequence());
            assertEquals("Updated reply", ownEdit.message().body());
            assertNull(peerEdit.message().reply().snippet());

            assertEquals(HttpStatus.NO_CONTENT,
                send(HttpRequest.DELETE(DM + "/messages/" + replyId + "?scope=EVERYONE"), ALICE).getStatus());
            var ownDelete = aliceEvents.poll(1, TimeUnit.SECONDS);
            var peerDelete = bobEvents.poll(1, TimeUnit.SECONDS);
            assertNotNull(ownDelete);
            assertNotNull(peerDelete);
            assertEquals("DM_MESSAGE_DELETED", ownDelete.type());
            assertEquals(baseline + 3, ownDelete.sequence());
            assertEquals(ownDelete.sequence(), peerDelete.sequence());
            assertEquals(replyId, ownDelete.targetMessageId());
            String feed = DM + "/conversations/" + thread + "/changes?afterSequence=" + baseline;
            var changes = get(feed, BOB);
            assertEquals(ownDelete.sequence().longValue(), ((Number) changes.get("nextSequence")).longValue());
            assertEquals(List.of("DM_MESSAGE_CREATED", "DM_MESSAGE_UPDATED", "DM_MESSAGE_DELETED"),
                items(changes).stream().map(row -> row.get("kind")).toList());
            assertTrue(carolEvents.isEmpty(), "Unrelated accounts must not receive any private frame");
        } finally {
            aliceSub.dispose();
            bobSub.dispose();
            carolSub.dispose();
            streams.unregister(id(ALICE), alice);
            streams.unregister(id(BOB), bob);
            streams.unregister(id(CAROL), carol);
        }
    }

    @Test
    void directLinkLoadsOnlyAVisibleConversationAndUsesRealPickerGif() {
        reset(true);
        String conversation = open(ALICE, BOB);
        String summary = DM + "/conversations/" + conversation;
        assertEquals(id(BOB).toString(), get(summary, ALICE).get("peerId"));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(summary, CAROL));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(summary, BOB));

        var gif = post(messages(conversation), ALICE, Map.of("kind", "GIF", "clientMsgId", UUID.randomUUID(),
            "mediaUrl", "https://static.klipy.com/example.gif"));
        assertEquals(true, get(summary, BOB).get("incomingRequest"));
        assertEquals(1, ((Number) get(summary, BOB).get("unreadCount")).intValue());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(DM + "/messages/" + gif.get("id") + "?scope=SELF"), BOB).getStatus());
        assertNull(get(summary, BOB).get("lastMessagePreview"));
        assertNotNull(get(summary, ALICE).get("lastMessagePreview"));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(summary + "/decline", ""), BOB).getStatus());
        assertStatus(HttpStatus.NOT_FOUND, () -> get(summary, BOB));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(summary, ALICE));
    }

    @Test
    void contextPagesInBothDirectionsWithoutGaps() {
        reset(false);
        String thread = open(ALICE, BOB);
        var ids = new java.util.ArrayList<String>();
        ids.add((String) message(thread, UUID.randomUUID(), "message 0").get("id"));
        accept(thread);
        for (int i = 1; i < 7; i++) {
            ids.add((String) message(thread, UUID.randomUUID(), "message " + i).get("id"));
        }
        var context = get(messages(thread) + "/" + ids.get(3) + "/context?limitPerSide=1", BOB);
        assertEquals(ids.subList(2, 5), items(context).stream().map(item -> item.get("id")).toList());
        assertEquals(true, context.get("hasOlder"));
        assertEquals(true, context.get("hasNewer"));
        var older = get(messages(thread) + "?size=2&cursor=" + context.get("olderCursor"), BOB);
        assertEquals(List.of(ids.get(1), ids.get(0)), items(older).stream().map(item -> item.get("id")).toList());
        var newer = get(messages(thread) + "?direction=NEWER&size=2&cursor=" + context.get("newerCursor"), BOB);
        assertEquals(ids.subList(5, 7), items(newer).stream().map(item -> item.get("id")).toList());
        assertStatus(HttpStatus.BAD_REQUEST, () -> get(messages(thread) + "?direction=NEWER", BOB));
    }

    @Test
    void reactionsReplaceRemoveAndAreViewerSpecific() throws Exception {
        reset(true);
        String conversation = open(ALICE, BOB);
        String target = (String) message(conversation, UUID.randomUUID(), "react to this").get("id");
        accept(conversation);
        String reactionPath = messages(conversation) + "/" + target + "/reaction";
        assertStatus(HttpStatus.BAD_REQUEST, () -> send(HttpRequest.PUT(reactionPath, Map.of("emoji", "not allowed")), BOB));
        assertStatus(HttpStatus.FORBIDDEN, () -> send(HttpRequest.PUT(reactionPath, Map.of("emoji", "👍")), CAROL));
        send(HttpRequest.PUT(reactionPath, Map.of("emoji", "👍")), BOB);
        send(HttpRequest.PUT(reactionPath, Map.of("emoji", "👍")), BOB);
        assertEquals(List.of(Map.of("emoji", "👍", "userId", id(BOB).toString())),
            items(get(messages(conversation), BOB)).getFirst().get("reactions"));
        assertEquals(List.of(Map.of("emoji", "👍", "userId", id(BOB).toString())),
            items(get(messages(conversation), ALICE)).getFirst().get("reactions"));
        send(HttpRequest.PUT(reactionPath, Map.of("emoji", "👏")), BOB);
        assertEquals(List.of(Map.of("emoji", "👏", "userId", id(BOB).toString())),
            items(get(messages(conversation), BOB)).getFirst().get("reactions"));
        String toggle = DM + "/messages/" + target + "/reaction";
        send(HttpRequest.PUT(toggle, Map.of("emoji", "👏")), BOB);
        assertEquals(List.of(), items(get(messages(conversation), ALICE)).getFirst().get("reactions"));
        send(HttpRequest.PUT(toggle, Map.of("emoji", "😮")), ALICE);
        send(HttpRequest.PUT(toggle, Map.of("emoji", "🔥")), BOB);
        assertEquals(2, ((List<?>) items(get(messages(conversation), BOB)).getFirst().get("reactions")).size());
        send(HttpRequest.PUT(toggle, Map.of()), ALICE);
        send(HttpRequest.DELETE(reactionPath), BOB);
        assertEquals(List.of(), items(get(messages(conversation), BOB)).getFirst().get("reactions"));
        send(HttpRequest.DELETE(DM + "/messages/" + target + "?scope=EVERYONE"), ALICE);
        assertStatus(HttpStatus.CONFLICT, () -> send(HttpRequest.PUT(toggle, Map.of("emoji", "🔥")), BOB));
    }

    @Test
    void onlyRecipientCanResolveRequestsAndClosedRequestsAreNotUnread() throws Exception {
        reset(true);
        String declined = open(ALICE, BOB);
        assertEquals(List.of(), items(get(DM + "/conversations?tab=REQUESTS", BOB)));
        message(declined, UUID.randomUUID(), "first");
        assertEquals(1, unread(BOB));
        assertStatus(HttpStatus.FORBIDDEN, () -> post(DM + "/conversations/" + declined + "/voice-notes/upload-url", ALICE,
            Map.of("contentType", "audio/ogg", "sizeBytes", 200, "durationMs", 300)));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = new java.util.ArrayList<java.util.concurrent.Future<Boolean>>();
            for (int i = 0; i < 5; i++) results.add(executor.submit(() -> {
                try {
                    message(declined, UUID.randomUUID(), "another request message");
                    return true;
                } catch (HttpClientResponseException ex) {
                    assertEquals(HttpStatus.FORBIDDEN, ex.getStatus());
                    return false;
                }
            }));
            int accepted = 0;
            for (var result : results) if (result.get()) accepted++;
            assertEquals(2, accepted);
        }
        assertEquals(3, items(get(messages(declined), BOB)).size());
        assertStatus(HttpStatus.FORBIDDEN, () -> send(HttpRequest.POST(DM + "/conversations/" + declined + "/decline", ""), ALICE));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(DM + "/conversations/" + declined + "/decline", ""), BOB).getStatus());
        assertEquals(0, unread(BOB));
        assertStatus(HttpStatus.CONFLICT, () -> accept(declined));
        assertStatus(HttpStatus.FORBIDDEN, () -> open(ALICE, BOB));
        assertStatus(HttpStatus.FORBIDDEN, () -> message(declined, UUID.randomUUID(), "after decline"));
        String changes = DM + "/conversations/" + declined + "/changes";
        assertFalse(items(get(changes, ALICE)).stream().anyMatch(row -> row.get("kind").equals("DM_REQUEST_DECLINED")));
        assertTrue(items(get(changes, BOB)).stream().anyMatch(row -> row.get("kind").equals("DM_REQUEST_DECLINED")));

        transactions.executeWrite(tx -> {
            try (var stmt = tx.getConnection().prepareStatement(
                "UPDATE dm_schema.dm_conversations SET declined_until = NOW() - INTERVAL '1 second' WHERE id = ?")) {
                stmt.setObject(1, UUID.fromString(declined));
                stmt.executeUpdate();
                return null;
            } catch (SQLException ex) {
                throw new IllegalStateException(ex);
            }
        });
        assertEquals(declined, open(ALICE, BOB));
        assertEquals(List.of(), items(get(DM + "/conversations?tab=REQUESTS", BOB)));
        message(declined, UUID.randomUUID(), "new request after cooldown");
        assertEquals(1, unread(BOB));

        String expired = open(ALICE, CAROL);
        message(expired, UUID.randomUUID(), "expires");
        transactions.executeWrite(tx -> {
            try (var stmt = tx.getConnection().prepareStatement(
                "UPDATE dm_schema.dm_conversations SET request_expires_at = NOW() - INTERVAL '1 second' WHERE id = ?")) {
                stmt.setObject(1, UUID.fromString(expired));
                stmt.executeUpdate();
                return null;
            } catch (SQLException ex) {
                throw new IllegalStateException(ex);
            }
        });
        assertEquals(0, unread(CAROL));
        assertEquals(List.of(), items(get(DM + "/conversations?tab=REQUESTS", CAROL)));
        assertStatus(HttpStatus.CONFLICT, () -> send(HttpRequest.POST(DM + "/conversations/" + expired + "/accept", ""), CAROL));
    }

    @Test
    void onlyTrustedRoomServiceCanSendInvitesAndTheSharedClaimDeduplicates() throws Exception {
        reset(true);
        String conversation = open(ALICE, BOB);
        message(conversation, UUID.randomUUID(), "hello");
        accept(conversation);
        String path = "/api/v1/notifications/internal/chat-invitations";
        var room = Map.of("roomId", UUID.randomUUID(), "title", "Practice English", "targetLanguage", "en");
        var request = Map.of("senderId", id(ALICE), "targetUserId", id(BOB), "conversationId", conversation,
            "clientMessageId", UUID.randomUUID(), "invitation", room);
        assertStatus(HttpStatus.UNAUTHORIZED, () -> http.exchange(HttpRequest.POST(path, request)));
        assertStatus(HttpStatus.BAD_REQUEST, () -> post(messages(conversation), ALICE,
            Map.of("clientMsgId", UUID.randomUUID(), "kind", "ROOM_INVITE", "body", "forged")));

        patch("/api/v1/users/me/preferences", BOB, Map.of("privacy", Map.of("allowRoomInvites", "NOBODY")));
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(HttpRequest.POST(path, request)
            .header("X-Internal-Service-Secret", "dm-test-internal-only")).getStatus());
        assertEquals(1, items(get(messages(conversation), BOB)).size());

        patch("/api/v1/users/me/preferences", BOB, Map.of("privacy", Map.of("allowRoomInvites", "EVERYONE")));
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(HttpRequest.POST(path, request)
            .header("X-Internal-Service-Secret", "dm-test-internal-only")).getStatus());
        var duplicateRoom = new LinkedHashMap<String, Object>(request);
        duplicateRoom.put("clientMessageId", UUID.randomUUID());
        assertDuplicateInvitation(duplicateRoom);
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(HttpRequest.POST(path, request)
            .header("X-Internal-Service-Secret", "dm-test-internal-only")).getStatus());
        var conflictingReplay = new LinkedHashMap<String, Object>(request);
        conflictingReplay.put("invitation", Map.of("roomId", room.get("roomId"), "title", "Different title", "targetLanguage", "en"));
        assertStatus(HttpStatus.CONFLICT, () -> http.exchange(HttpRequest.POST(path, conflictingReplay)
            .header("X-Internal-Service-Secret", "dm-test-internal-only")));
        var messages = items(get(messages(conversation), BOB));
        assertEquals(2, messages.size());
        assertEquals("ROOM_INVITE", messages.getFirst().get("kind"));
        assertEquals("Practice English", ((Map<?, ?>) messages.getFirst().get("invitation")).get("title"));
    }

    @Test
    void anAlertAndChatShareOneClaimInEitherOrder() throws Exception {
        reset(true);
        String conversation = open(ALICE, BOB);
        message(conversation, UUID.randomUUID(), "hello");
        accept(conversation);
        patch("/api/v1/users/me/preferences", BOB, Map.of("privacy", Map.of("allowRoomInvites", "EVERYONE")));

        UUID alertFirst = UUID.randomUUID();
        assertEquals(1, dispatchRoomAlert(alertFirst).get("delivered"));
        assertDuplicateInvitation(chatInvitation(conversation, alertFirst));

        UUID chatFirst = UUID.randomUUID();
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(
                trustedInvitation("/api/v1/notifications/internal/chat-invitations",
                        chatInvitation(conversation, chatFirst))).getStatus());
        assertEquals(Map.of("delivered", 0, "deduplicated", true), dispatchRoomAlert(chatFirst));

        var thread = items(get(messages(conversation), BOB));
        assertEquals(2, thread.size());
        assertEquals(chatFirst.toString(), ((Map<?, ?>) thread.getFirst().get("invitation")).get("roomId"));
    }

    private void assertDuplicateInvitation(Map<String, ?> body) {
        var failure = assertThrows(HttpClientResponseException.class, () ->
                http.exchange(trustedInvitation("/api/v1/notifications/internal/chat-invitations", body), MAP, MAP));
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, failure.getStatus());
        assertEquals("urn:SadaFM:user:problem:room-invitation-already-sent",
                failure.getResponse().getBody(MAP).orElseThrow().get("type"));
    }

    private Map<String, Object> dispatchRoomAlert(UUID roomId) {
        var body = Map.of("type", "ROOM_DIRECT_INVITE", "actorId", id(ALICE),
                "referenceId", roomId, "title", "Room invitation", "recipientIds", List.of(id(BOB)));
        return http.retrieve(trustedInvitation("/api/v1/notifications/internal/dispatch", body), MAP);
    }

    private Map<String, Object> chatInvitation(String conversation, UUID roomId) {
        return Map.of("senderId", id(ALICE), "targetUserId", id(BOB), "conversationId", conversation,
                "clientMessageId", UUID.randomUUID(),
                "invitation", Map.of("roomId", roomId, "title", "Practice English", "targetLanguage", "en"));
    }

    private static HttpRequest<?> trustedInvitation(String path, Map<String, ?> body) {
        return HttpRequest.POST(path, body).header("X-Internal-Service-Secret", "dm-test-internal-only");
    }

    @Test
    void reconnectReplaysCommittedChangesAndKeepsSelfDeletionPrivate() throws Exception {
        reset(true);
        String thread = open(ALICE, BOB);
        String target = (String) message(thread, UUID.randomUUID(), "start").get("id");
        accept(thread);
        String feed = DM + "/conversations/" + thread + "/changes";
        var first = get(feed + "?size=1", BOB);
        assertEquals(List.of("DM_MESSAGE_CREATED"), items(first).stream().map(row -> row.get("kind")).toList());
        assertEquals(true, first.get("hasMore"));
        var second = get(feed + "?afterSequence=" + first.get("nextSequence"), BOB);
        assertEquals(List.of("DM_REQUEST_ACCEPTED"), items(second).stream().map(row -> row.get("kind")).toList());
        var base = second.get("nextSequence");
        assertStatus(HttpStatus.FORBIDDEN, () -> get(feed, CAROL));

        String messagePath = DM + "/messages/" + target;
        patch(messagePath, ALICE, Map.of("body", "edited offline"));
        send(HttpRequest.PUT(messages(thread) + "/" + target + "/reaction", Map.of("emoji", "👍")), BOB);
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(messagePath + "?scope=SELF"), BOB).getStatus());
        var bob = get(feed + "?afterSequence=" + base, BOB);
        assertEquals(List.of("DM_MESSAGE_HIDDEN"), items(bob).stream().map(row -> row.get("kind")).toList());
        var alice = get(feed + "?afterSequence=" + base, ALICE);
        assertEquals(List.of("DM_MESSAGE_UPDATED", "DM_REACTION_UPDATED"),
            items(alice).stream().map(row -> row.get("kind")).toList());
        assertEquals(bob.get("nextSequence"), alice.get("nextSequence"));
        assertEquals(List.of(), bob.get("updates"));
        var updated = (Map<?, ?>) ((List<?>) alice.get("updates")).getFirst();
        assertEquals(target, updated.get("id"));
        assertEquals("edited offline", updated.get("body"));

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(messagePath + "?scope=EVERYONE"), ALICE).getStatus());
        var afterDelete = get(feed + "?afterSequence=" + alice.get("nextSequence"), ALICE);
        assertEquals(List.of("DM_MESSAGE_DELETED"), items(afterDelete).stream().map(row -> row.get("kind")).toList());
        transactions.executeWrite(tx -> {
            try (var stmt = tx.getConnection().prepareStatement(
                "DELETE FROM dm_schema.dm_thread_changes WHERE conversation_id = ?")) {
                stmt.setObject(1, UUID.fromString(thread));
                stmt.executeUpdate();
                return null;
            } catch (SQLException ex) {
                throw new IllegalStateException(ex);
            }
        });
        assertEquals(true, get(feed, ALICE).get("resetRequired"));
    }

    private void accept(String conversation) {
        assertEquals(HttpStatus.NO_CONTENT,
            send(HttpRequest.POST(DM + "/conversations/" + conversation + "/accept", ""), BOB).getStatus());
    }

    private void reset(boolean thirdParticipant) {
        transactions.executeWrite(tx -> {
            try (var sql = tx.getConnection().createStatement()) {
                sql.execute("TRUNCATE dm_schema.dm_conversations CASCADE");
                return null;
            } catch (SQLException ex) {
                throw new IllegalStateException(ex);
            }
        });
        register(ALICE);
        register(BOB);
        if (thirdParticipant) register(CAROL);
    }

    private void setContactPolicy(String value) {
        patch("/api/v1/users/me/preferences", BOB, Map.of("privacy", Map.of("messagingContactPolicy", value)));
    }

    private String open(String sender, String peer) {
        return (String) http.retrieve(withDpop(HttpRequest.POST(DM + "/conversations/" + id(peer), ""), sender), MAP).get("id");
    }

    private Map<String, Object> message(String conversation, UUID clientId, String body) {
        return post(messages(conversation), ALICE, Map.of("clientMsgId", clientId, "kind", "TEXT", "body", body));
    }

    private String messages(String conversation) {
        return DM + "/conversations/" + conversation + "/messages";
    }

    private int unread(String asUser) {
        return ((Number) get(DM + "/unread-count", asUser).get("unreadConversations")).intValue();
    }

    private void read(String conversation, String messageId) {
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(DM + "/conversations/" + conversation + "/read",
            Map.of("lastReadMessageId", messageId)), BOB).getStatus());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> items(Map<String, Object> result) {
        return (List<Map<String, Object>>) result.get("items");
    }

    private void assertStatus(HttpStatus status, Runnable request) {
        assertEquals(status, assertThrows(HttpClientResponseException.class, request::run).getStatus());
    }

}

