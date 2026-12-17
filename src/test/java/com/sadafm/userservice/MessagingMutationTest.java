package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingModels.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.MessagingModels.MessageKind;
import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessagingService;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MessagingMutationTest extends ApiTestBase {
    @Inject
    com.sadafm.userservice.messaging.MessagingService.MessagingNoticeEligibility invitationNotices;

    private static final String BASE = "/api/v1/conversations";
    @Inject MessagingService conversations;
    @Inject JdbcOperations jdbc;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        properties.put("notifications.internal-secret", "test-current");
        properties.put("notifications.previous-internal-secret", "test-previous");
        properties.put("sadafm.messaging.voice.enabled", "true");
        properties.put("sadafm.messaging.admission.window", "60s");
        properties.put("sadafm.messaging.admission.sender-limit", "100");
        properties.put("sadafm.messaging.admission.pair-limit", "100");
        properties.put("sadafm.messaging.admission.distinct-limit", "100");
        properties.put("sadafm.messaging.admission.inbound-limit", "100");
        return properties;
    }

    @Test
    void textRecoveryReusesTheSameMessageAcrossTransports() {
        prepareUsers();
        var alex = id("alex");
        var thread = conversations.start(alex,
                new StartConversationRequest(id("sam"), UUID.randomUUID(), "Initial")).conversationId();
        var clientId = UUID.randomUUID();
        var payload = Map.of("clientMessageId", clientId, "text", "Recovery");
        var socket = sendChat(thread, "alex", payload);
        var recovered = post(BASE + "/" + thread + "/messages", "alex", payload);
        assertEquals(socket.get("message"), recovered.get("message"));
        assertEquals(1, count("SELECT count(*) FROM user_service.message WHERE client_message_id = ?", clientId));
        assertEquals(2, unread("sam"));
        assertStatus(HttpStatus.CONFLICT, () -> post(BASE + "/" + thread + "/messages", "alex",
                Map.of("clientMessageId", clientId, "text", "Different payload")));
        assertStatus(HttpStatus.NOT_FOUND, () -> post(BASE + "/" + thread + "/messages", "outsider", payload));
    }

    @Test
    void roomInvitationIsTrustedIdempotentAndUsesThePrivateConversation() {
        prepareUsers();
        follow("sam", "outsider");
        var alex = id("alex");
        var sam = id("sam");
        var conversation = conversations.start(alex,
                new StartConversationRequest(sam, UUID.randomUUID(), "Initial")).conversationId();
        var roomId = UUID.randomUUID();
        var clientId = UUID.randomUUID();
        var invitation = Map.of("roomId", roomId, "title", "Language café", "targetLanguage", "en");
        var payload = new java.util.HashMap<String, Object>(Map.of("senderId", alex, "targetUserId", sam,
                "conversationId", conversation, "clientMessageId", clientId, "invitation", invitation));
        var endpoint = "/api/v1/notifications/internal/chat-invitations";
        var header = "X-Internal-Service-Secret";

        assertStatus(HttpStatus.UNAUTHORIZED, () -> http.exchange(HttpRequest.POST(endpoint, payload)));
        assertStatus(HttpStatus.UNAUTHORIZED, () -> http.exchange(HttpRequest.POST(endpoint, payload).header(header, "wrong")));
        // An ordinary authenticated client cannot use the internal route without the service credential.
        assertStatus(HttpStatus.UNAUTHORIZED, () -> send(HttpRequest.POST(endpoint, payload), "alex"));

        payload.put("targetUserId", id("outsider"));
        assertStatus(HttpStatus.NOT_FOUND, () -> http.exchange(HttpRequest.POST(endpoint, payload).header(header, "test-current")));
        payload.put("targetUserId", sam);
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(HttpRequest.POST(endpoint, payload).header(header, "test-current")).status());

        // A room rename is not a change of client intent. Rotating secrets can recover the same commit.
        payload.put("invitation", Map.of("roomId", roomId, "title", "Renamed room", "targetLanguage", "en"));
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(HttpRequest.POST(endpoint, payload).header(header, "test-previous")).status());
        var duplicate = new java.util.HashMap<>(payload);
        var duplicateClientId = UUID.randomUUID();
        duplicate.put("clientMessageId", duplicateClientId);
        assertEquals(HttpStatus.NO_CONTENT,
                http.exchange(HttpRequest.POST(endpoint, duplicate).header(header, "test-current")).status());
        assertEquals(0, count("SELECT count(*) FROM user_service.message WHERE client_message_id = ?", duplicateClientId));

        var notification = Map.of("type", "ROOM_DIRECT_INVITE", "actorId", id("outsider"),
                "recipientIds", java.util.List.of(sam), "referenceId", roomId);
        var dispatch = "/api/v1/notifications/internal/dispatch";
        http.exchange(HttpRequest.POST(dispatch, notification).header(header, "test-current"));
        assertEquals(0, count("SELECT count(*) FROM notifications_schema.notifications WHERE reference_id = ?", roomId));

        // An alert sent first also blocks a chat duplicate, even when the inviter differs.
        var otherRoomId = UUID.randomUUID();
        http.exchange(HttpRequest.POST(dispatch, Map.of("type", "ROOM_DIRECT_INVITE", "actorId", id("outsider"),
                "recipientIds", java.util.List.of(sam), "referenceId", otherRoomId)).header(header, "test-current"));
        var alertDuplicateId = UUID.randomUUID();
        duplicate.put("clientMessageId", alertDuplicateId);
        duplicate.put("invitation", Map.of("roomId", otherRoomId, "title", "Another room", "targetLanguage", "en"));
        assertEquals(HttpStatus.NO_CONTENT,
                http.exchange(HttpRequest.POST(endpoint, duplicate).header(header, "test-current")).status());
        assertEquals(1, count("SELECT count(*) FROM notifications_schema.notifications WHERE reference_id = ?", otherRoomId));
        assertEquals(0, count("SELECT count(*) FROM user_service.message WHERE client_message_id = ?", alertDuplicateId));

        assertEquals(1, count("SELECT count(*) FROM user_service.message WHERE client_message_id = ?", clientId));
        assertEquals(2, unread("sam"));
        var sent = conversations.history(sam, conversation, 20, null).messages().stream()
                .filter(message -> clientId.equals(message.clientMessageId())).findFirst().orElseThrow();
        assertEquals("TEXT", sent.kind());
        assertEquals(roomId, sent.invitation().roomId());
        assertEquals("Language café", sent.invitation().title());
        assertEquals("en", sent.invitation().targetLanguage());
        assertEquals("Room invitation: Language café", sent.text());
        assertEquals(false, get(path(conversation, sent.id()) + "/actions", "alex").get("canEdit"));
        assertStatus(HttpStatus.FORBIDDEN, () -> editChat(path(conversation, sent.id()), "alex", Map.of("text", "Fake invite")));
        assertStatus(HttpStatus.CONFLICT, () -> post(BASE + "/" + conversation + "/messages", "alex",
                Map.of("clientMessageId", clientId, "text", sent.text())));
        payload.put("invitation", Map.of("roomId", UUID.randomUUID(), "title", "Other room", "targetLanguage", "en"));
        assertStatus(HttpStatus.CONFLICT, () -> http.exchange(HttpRequest.POST(endpoint, payload).header(header, "test-current")));

        conversations.deleteForEveryone(alex, conversation, sent.id());
        var tombstone = conversations.history(sam, conversation, 20, null).messages().stream()
                .filter(message -> sent.id().equals(message.id())).findFirst().orElseThrow();
        assertNull(tombstone.invitation());
        assertNull(tombstone.text());
        block("sam", "alex");
        payload.put("clientMessageId", UUID.randomUUID());
        assertStatus(HttpStatus.FORBIDDEN, () -> http.exchange(HttpRequest.POST(endpoint, payload).header(header, "test-current")));
    }

    @Test
    void invitePrivacyIsIndependentOfDeliveryPreferencesAndPickerNeverShowsIneligiblePeople() {
        prepareUsers();
        var alex = id("alex");
        var sam = id("sam");
        var outsider = id("outsider");
        var thread = conversations.start(alex,
                new StartConversationRequest(sam, UUID.randomUUID(), "Initial")).conversationId();
        var room = UUID.randomUUID();
        var endpoint = "/api/v1/notifications/internal/chat-invitations";
        var picker = "/api/v1/notifications/internal/room-invite-candidates";
        var prefs = "/api/v1/users/me/preferences";
        var header = "X-Internal-Service-Secret";
        var payload = Map.of("senderId", alex, "targetUserId", sam, "conversationId", thread,
                "clientMessageId", UUID.randomUUID(), "invitation",
                Map.of("roomId", room, "title", "Café", "targetLanguage", "en"));
        var lookup = Map.of("actorId", alex, "roomId", room, "recipientIds", java.util.List.of(sam));
        var ids = io.micronaut.core.type.Argument.listOf(UUID.class);
        assertEquals(java.util.List.of(sam),
                http.retrieve(HttpRequest.POST(picker, lookup).header(header, "test-current"), ids));

        patch(prefs, "sam", Map.of("privacy", Map.of("allowRoomInvites", "NOBODY")));
        assertStatus(HttpStatus.FORBIDDEN, () -> http.exchange(HttpRequest.POST(endpoint, payload).header(header, "test-current")));
        assertEquals(java.util.List.of(), http.retrieve(HttpRequest.POST(picker, lookup).header(header, "test-current"), ids));

        patch(prefs, "sam", Map.of("privacy", Map.of("allowRoomInvites", "FOLLOWING"),
                "notifications", Map.of("roomDirectInvite", false)));
        assertEquals(java.util.List.of(), http.retrieve(HttpRequest.POST(picker, lookup).header(header, "test-current"), ids));
        var directDispatch = http.retrieve(HttpRequest.POST("/api/v1/notifications/internal/dispatch",
                Map.of("type", "ROOM_DIRECT_INVITE", "actorId", alex, "referenceId", room,
                        "recipientIds", java.util.List.of(sam))).header(header, "test-current"), MAP);
        assertEquals(0, ((Number) directDispatch.get("delivered")).intValue());
        assertEquals(false, directDispatch.get("deduplicated"));
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(HttpRequest.POST(endpoint, payload).header(header, "test-current")).status());
        var committed = conversations.history(sam, thread, 20, null).messages().stream()
                .filter(m -> m.invitation() != null && room.equals(m.invitation().roomId())).findFirst().orElseThrow();
        assertTrue(invitationNotices.eligible(sam, committed.id()).isEmpty(),
                "turning off room alerts must not erase the card or send a private-message alert instead");

        patch(prefs, "sam", Map.of("notifications", Map.of("roomDirectInvite", true)));
        assertEquals(java.util.List.of(), http.retrieve(HttpRequest.POST(picker, lookup).header(header, "test-current"), ids));
        assertEquals(java.util.List.of(), http.retrieve(HttpRequest.POST(picker,
                Map.of("actorId", outsider, "roomId", UUID.randomUUID(), "recipientIds", java.util.List.of(sam)))
                .header(header, "test-current"), ids));
    }

    @Test
    void structuredCorrectionPersistsAcrossTransportsAndRespectsReplyVisibility() {
        prepareUsers();
        var alex = id("alex");
        var sam = id("sam");
        var original = conversations.start(alex,
                new StartConversationRequest(sam, UUID.randomUUID(), "I has an apple."));
        var thread = original.conversationId();
        var sourceId = original.message().id();
        var clientId = UUID.randomUUID();
        var text = "Suggested correction:\nI have an apple.\n\nUse have with I.";
        var correction = Map.of("wording", "I have an apple.", "explanation", "Use have with I.");
        var payload = Map.of("clientMessageId", clientId, "text", text,
                "replyToMessageId", sourceId, "correction", correction);
        var endpoint = BASE + "/" + thread + "/messages";

        assertStatus(HttpStatus.BAD_REQUEST, () -> post(endpoint, "alex", payload));
        assertStatus(HttpStatus.BAD_REQUEST, () -> post(endpoint, "sam",
                Map.of("clientMessageId", clientId, "text", text, "correction", correction)));
        assertStatus(HttpStatus.BAD_REQUEST, () -> post(endpoint, "sam",
                Map.of("clientMessageId", clientId, "text", "Forged fallback",
                        "replyToMessageId", sourceId, "correction", correction)));
        assertStatus(HttpStatus.NOT_FOUND, () -> post(endpoint, "outsider", payload));

        var socket = sendChat(thread, "sam", payload);
        var recovered = post(endpoint, "sam", payload);
        assertEquals(socket.get("message"), recovered.get("message"));
        assertEquals(1, count("SELECT count(*) FROM user_service.message WHERE client_message_id = ?", clientId));
        assertStatus(HttpStatus.CONFLICT, () -> post(endpoint, "sam",
                Map.of("clientMessageId", clientId, "text", text, "replyToMessageId", sourceId)));

        var sent = conversations.history(alex, thread, 20, null).messages().stream()
                .filter(message -> clientId.equals(message.clientMessageId())).findFirst().orElseThrow();
        assertEquals("TEXT", sent.kind());
        assertEquals(text, sent.text());
        assertEquals("I have an apple.", sent.correction().wording());
        assertEquals("Use have with I.", sent.correction().explanation());
        assertTrue(sent.reply().available());
        assertEquals(false, get(path(thread, sent.id()) + "/actions", "sam").get("canEdit"));
        assertStatus(HttpStatus.FORBIDDEN, () -> editChat(path(thread, sent.id()), "sam", Map.of("text", "Edited")));

        conversations.deleteForMe(alex, thread, sourceId);
        var privateView = conversations.history(alex, thread, 20, null).messages().stream()
                .filter(message -> sent.id().equals(message.id())).findFirst().orElseThrow();
        assertEquals(false, privateView.reply().available());
        assertNull(privateView.reply().text());
        assertEquals(sent.correction(), privateView.correction());

        conversations.deleteForEveryone(sam, thread, sent.id());
        var tombstone = conversations.history(alex, thread, 20, null).messages().stream()
                .filter(message -> sent.id().equals(message.id())).findFirst().orElseThrow();
        assertNotNull(tombstone.deletedAt());
        assertNull(tombstone.correction());
        assertNull(tombstone.text());
    }

    @Test
    void editUsesSenderWindowAndExpectedVersionAndPreservesSendIdentity() {
        prepareUsers();
        var request = new StartConversationRequest(id("sam"), UUID.randomUUID(), "Original");
        var sent = conversations.start(id("alex"), request);
        var message = path(sent.conversationId(), sent.message().id());
        assertEquals(true, get(message + "/actions", "alex").get("canEdit"));
        assertEquals(false, get(message + "/actions", "sam").get("canEdit"));
        assertStatus(HttpStatus.NOT_FOUND, () -> editChat(message, "sam", Map.of("text", "No")));
        assertStatus(HttpStatus.NOT_FOUND, () -> get(message + "/actions", "outsider"));

        var edited = editChat(message, "alex", Map.of("text", "Revised"));
        String firstVersion = (String) edited.get("editedAt");
        assertNotNull(firstVersion);
        assertEquals("Revised", conversations.history(id("sam"), sent.conversationId(), 20, null).messages().getFirst().text());
        assertEquals("Revised", conversations.start(id("alex"), request).message().text());
        assertStatus(HttpStatus.CONFLICT, () -> startChat("alex", Map.of(
                "recipientId", id("sam"), "clientMessageId", request.clientMessageId(), "text", "Revised")));
        assertStatus(HttpStatus.CONFLICT, () -> editChat(message, "alex", Map.of("text", "Stale edit")));
        assertEquals(firstVersion, get(message + "/actions", "alex").get("editedAt"));

        var next = editChat(message, "alex", Map.of("text", "Second revision", "expectedEditedAt", firstVersion));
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
                () -> editChat(message, "alex", Map.of("text", "Expired edit", "expectedEditedAt", next.get("editedAt"))));
    }

    @Test
    void initialSocketUnreadSnapshotMatchesViewerBootstrap() {
        prepareUsers();
        var alex = id("alex");
        var sam = id("sam");
        conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Hello"));

        var snapshot = conversations.readyInboxState(sam);
        var bootstrap = conversations.bootstrap(sam, 20, false, "");
        assertEquals(bootstrap.revision(), snapshot.revision());
        assertEquals(bootstrap.unreadSummary(), snapshot.unreadSummary());
        assertNull(snapshot.item());
        assertEquals(1, snapshot.unreadSummary().unreadMessages());
    }

    @Test
    void mutationSnapshotIsRevisionConsistentAndViewerSpecific() {
        prepareUsers();
        var alex = id("alex");
        var sam = id("sam");
        var outsider = id("outsider");
        var sent = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Original"));
        var conversation = sent.conversationId();
        var messageId = sent.message().id();
        var prior = conversations.bootstrap(sam, 20, false, "").revision();
        editChat(path(conversation, messageId), "alex", Map.of("text", "Edited"));

        var snapshot = conversations.bootstrap(sam, 20, false, "");
        assertNull(conversations.liveMutation(sam, prior, messageId));
        var update = conversations.liveMutation(sam, snapshot.revision(), messageId);
        assertNotNull(update);
        assertEquals("Edited", update.message().text());
        assertEquals(snapshot.unreadSummary(), update.inboxState().unreadSummary());
        assertNull(conversations.liveMutation(outsider,
                conversations.bootstrap(outsider, 20, false, "").revision(), messageId));

        conversations.putReaction(sam, conversation, messageId, "👍");
        var reacted = conversations.liveMutation(sam,
                conversations.bootstrap(sam, 20, false, "").revision(), messageId);
        assertNotNull(reacted);
        assertEquals(1, reacted.message().reactions().size());

        conversations.deleteForMe(sam, conversation, messageId);
        var hidden = conversations.liveMutation(sam,
                conversations.bootstrap(sam, 20, false, "").revision(), messageId);
        assertNotNull(hidden);
        assertNull(hidden.message());
        var peer = conversations.liveMutation(alex,
                conversations.bootstrap(alex, 20, false, "").revision(), messageId);
        assertNotNull(peer);
        assertEquals("Edited", peer.message().text());

        conversations.deleteForEveryone(alex, conversation, messageId);
        var deleted = conversations.liveMutation(alex,
                conversations.bootstrap(alex, 20, false, "").revision(), messageId);
        assertNotNull(deleted);
        assertNotNull(deleted.message().deletedAt());
        assertNull(deleted.message().text());
    }

    @Test
    void memberDeletionKeepsPeerCopyAndSharedDeletionPurgesAudioAndUnread() {
        prepareUsers();
        var sent = conversations.start(id("alex"), new StartConversationRequest(id("sam"), UUID.randomUUID(), "Hello"));
        var conversation = sent.conversationId();
        var textPath = path(conversation, sent.message().id());
        assertEquals(1, unread("sam"));
        assertStatus(HttpStatus.NOT_FOUND, () -> messageMutation(textPath, "sam", "DELETE_FOR_EVERYONE", null, null));
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(textPath, "sam", "DELETE_FOR_ME", null, null).getStatus());
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(textPath, "sam", "DELETE_FOR_ME", null, null).getStatus());
        assertEquals(0, unread("sam"));
        assertTrue(conversations.history(id("sam"), conversation, 20, null).messages().isEmpty());
        assertEquals("Hello", conversations.history(id("alex"), conversation, 20, null).messages().getFirst().text());

        var voice = conversations.sendMedia(id("alex"), conversation, UUID.randomUUID(),
                new MessagePayload(MessageKind.VOICE, null, "immutable-audio", null, null, null, 2_000, "audio/webm"),
                new byte[]{1, 2, 3}).message();
        var voicePath = path(conversation, voice.id());
        assertEquals(HttpStatus.OK, send(HttpRequest.GET(voicePath + "/voice"), "sam").getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(voicePath, "alex", "DELETE_FOR_EVERYONE", null, null).getStatus());
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(voicePath, "alex", "DELETE_FOR_EVERYONE", null, null).getStatus());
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
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(path(thread, hidden.id()), "sam", "DELETE_FOR_ME", null, null).getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(path(thread, hidden.id()), "alex", "DELETE_FOR_EVERYONE", null, null).getStatus());
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(path(thread, first.message().id()), "alex", "DELETE_FOR_EVERYONE", null, null).getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, messageMutation(path(thread, remaining.id()), "alex", "DELETE_FOR_ME", null, null).getStatus());
        assertEquals(1, unread("sam"));
        assertEquals(0, unread("alex"));
    }

    @Test
    void deleteConversationClearsOnlyTheCallerAndNewMessagesBringItBack() {
        prepareUsers();
        var alex = id("alex");
        var sam = id("sam");
        var sent = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Original"));
        var id = sent.conversationId();
        var url = BASE + "/" + id;
        var voice = conversations.sendMedia(alex, id, UUID.randomUUID(),
                new MessagePayload(MessageKind.VOICE, null, "test-audio", null, null, null, 2_000, "audio/webm"),
                new byte[]{1, 2, 3}).message();
        assertStatus(HttpStatus.NOT_FOUND, () -> send(HttpRequest.DELETE(url), "outsider"));
        assertEquals(2, unread("sam"));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(url), "sam").getStatus());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(url), "sam").getStatus());
        assertEquals(0, unread("sam"));
        assertTrue(conversations.inbox(sam, 20, null, null).items().isEmpty());
        assertTrue(conversations.history(sam, id, 20, null).messages().isEmpty());
        assertStatus(HttpStatus.NOT_FOUND, () -> send(HttpRequest.GET(path(id, voice.id()) + "/voice"), "sam"));
        assertEquals(2, conversations.history(alex, id, 20, null).messages().size());
        assertEquals(HttpStatus.OK, send(HttpRequest.GET(path(id, voice.id()) + "/voice"), "alex").getStatus());

        conversations.send(alex, id, new SendMessageRequest(UUID.randomUUID(), "New message"));
        assertEquals(1, unread("sam"));
        assertEquals("New message", conversations.inbox(sam, 20, null, null).items().getFirst().lastMessagePreview());
        assertEquals("New message", conversations.history(sam, id, 20, null).messages().getFirst().text());
        assertEquals(1, conversations.history(sam, id, 20, null).messages().size());
    }

    private void prepareUsers() {
        register("alex");
        register("sam");
        register("outsider");
        follow("alex", "sam");
        follow("sam", "alex");
    }

    private static String path(UUID conversation, UUID message) {
        return BASE + "/" + conversation + "/messages/" + message;
    }

    private int unread(String who) {
        return ((Number) get(BASE + "/unread-summary", who).get("unreadMessages")).intValue();
    }

    private static void assertStatus(HttpStatus status, Executable action) {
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
