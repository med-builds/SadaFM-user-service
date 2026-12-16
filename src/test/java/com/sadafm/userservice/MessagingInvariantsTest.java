package com.sadafm.userservice;

import com.sadafm.userservice.messaging.MessagingModels.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.ConversationRepository;
import com.sadafm.userservice.messaging.MessageRepository;
import com.sadafm.userservice.messaging.MessageRepository.Writes;
import com.sadafm.userservice.messaging.MessagingService;
import com.sadafm.userservice.messaging.MessagingService.MessagingAdmissionLimiter;
import com.sadafm.userservice.messaging.MessagingService.MessagingSync;
import com.sadafm.userservice.profile.domain.User;
import com.sadafm.userservice.profile.domain.UserStatus;
import io.micronaut.transaction.SynchronousTransactionManager;
import java.sql.Connection;
import com.sadafm.userservice.shared.model.UserPair;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.*;

class MessagingInvariantsTest extends ApiTestBase {
    @Inject MessagingService conversations;
    @Inject ConversationRepository store;
    @Inject MessageRepository messages;
    @Inject Writes writes;
    @Inject MessagingAdmissionLimiter admission;
    @Inject MessagingSync sync;
    @Inject SynchronousTransactionManager<Connection> transactions;
    @Inject JdbcOperations jdbc;
    @Inject MessagingSync refresh;

    @Override
    public Map<String, String> getProperties() {
        var properties = super.getProperties();
        properties.put("sadafm.messaging.enabled", "true");
        properties.put("sadafm.messaging.voice.enabled", "true");
        properties.put("sadafm.messaging.voice.ffprobe", "/usr/bin/ffprobe");
        properties.put("sadafm.messaging.voice.ffmpeg", "/usr/bin/ffmpeg");
        properties.put("micronaut.server.multipart.enabled", "true");
        properties.put("sadafm.messaging.admission.window", "1m");
        properties.put("sadafm.messaging.admission.sender-limit", "50");
        properties.put("sadafm.messaging.admission.pair-limit", "30");
        properties.put("sadafm.messaging.admission.distinct-limit", "20");
        properties.put("sadafm.messaging.admission.inbound-limit", "30");
        return properties;
    }

    private void registerEnabled(String name) {
        register(name);
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    INSERT INTO user_service.messaging_account_policy (user_id, contact_policy)
                    VALUES (?, 'ALLOW_REQUESTS')
                    """)) {
                statement.setObject(1, id(name));
                return statement.executeUpdate();
            }
        });
    }

    @Test
    void mediaRequiresAcceptanceAndVoiceIsPrivateAndIdempotent() {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("observer");
        UUID alex = id("alex"), sam = id("sam"), clientId = UUID.randomUUID();
        var pending = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Hello"));
        UUID conversation = pending.conversationId();
        byte[] audio = {1, 2, 3};
        var voice = new com.sadafm.userservice.messaging.MessagingModels.MessagePayload(
                com.sadafm.userservice.messaging.MessagingModels.MessageKind.VOICE, null, "immutable-payload-hash", null, null, null, 2_000, "audio/webm", List.of(0.1, 0.9));
        assertThrows(RuntimeException.class, () -> conversations.sendMedia(alex, conversation, clientId, voice, audio));
        assertTrue(conversations.acceptRequest(sam, conversation));
        conversations.sendMedia(alex, conversation, clientId, voice, audio);
        conversations.sendMedia(alex, conversation, clientId, voice, audio);
        var voices = conversations.history(sam, conversation, 10, null).messages().stream()
                .filter(row -> "VOICE".equals(row.kind())).toList();
        assertEquals(1, voices.size());
        var message = voices.getFirst();
        assertEquals(2_000, message.voice().durationMs());
        assertEquals(List.of(0.1, 0.9), message.voice().waveform());
        var violation = assertThrows(RuntimeException.class, () -> jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE user_service.message
                    SET content = jsonb_set(content, '{waveform}', '[[0]]'::jsonb)
                    WHERE id = ?
                    """)) {
                statement.setObject(1, message.id());
                return statement.executeUpdate();
            }
        }));
        Throwable cause = violation;
        while (cause != null && !(cause instanceof java.sql.SQLException)) cause = cause.getCause();
        assertInstanceOf(java.sql.SQLException.class, cause);
        assertEquals("23514", ((java.sql.SQLException) cause).getSQLState());
        var preview = conversations.inbox(sam, 1, null, null).items().getFirst();
        assertEquals("VOICE", preview.lastMessageKind());
        assertEquals(2_000, preview.lastMessageDurationMs());
        assertArrayEquals(audio, conversations.readVoice(sam, conversation, message.id()).bytes());
        assertThrows(RuntimeException.class, () -> conversations.readVoice(id("observer"), conversation, message.id()));
        var changedWaveform = new com.sadafm.userservice.messaging.MessagingModels.MessagePayload(
                com.sadafm.userservice.messaging.MessagingModels.MessageKind.VOICE, null, "immutable-payload-hash", null, null, null, 2_000, "audio/webm", List.of(0.2));
        assertThrows(RuntimeException.class, () -> conversations.sendMedia(alex, conversation, clientId, changedWaveform, audio));
        var changed = new com.sadafm.userservice.messaging.MessagingModels.MessagePayload(
                com.sadafm.userservice.messaging.MessagingModels.MessageKind.VOICE, null, "different-payload-hash", null, null, null, 2_000, "audio/webm");
        assertThrows(RuntimeException.class, () -> conversations.sendMedia(alex, conversation, clientId, changed, audio));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST("/api/v1/users/" + alex + "/block", Map.of()), "sam").getStatus());
        assertThrows(RuntimeException.class, () -> conversations.readVoice(sam, conversation, message.id()));
    }

    @Test
    void acceptsAuthenticatedVoiceMultipartAndReturnsPrivateAudio() throws java.io.IOException {
        org.junit.jupiter.api.Assumptions.assumeTrue(java.nio.file.Files.isExecutable(java.nio.file.Path.of("/usr/bin/ffprobe"))
                && java.nio.file.Files.isExecutable(java.nio.file.Path.of("/usr/bin/ffmpeg")));
        registerEnabled("alex");
        registerEnabled("sam");
        UUID alex = id("alex"), sam = id("sam");
        var pending = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Hello"));
        UUID conversation = pending.conversationId();
        assertTrue(conversations.acceptRequest(sam, conversation));
        byte[] audio;
        try (var input = java.util.Objects.requireNonNull(getClass().getResourceAsStream("/fixtures/voice-opus.webm.b64"))) {
            audio = java.util.Base64.getMimeDecoder().decode(input.readAllBytes());
        }
        var mediaType = io.micronaut.http.MediaType.of("audio/webm");
        var body = io.micronaut.http.client.multipart.MultipartBody.builder()
                .addPart("clientMessageId", UUID.randomUUID().toString()).addPart("durationMs", "2000")
                .addPart("waveform", "[0, 0.25, 1]").addPart("file", "voice.webm", mediaType, audio).build();
        String path = "/api/v1/conversations/" + conversation + "/messages";
        var badAudio = io.micronaut.http.client.multipart.MultipartBody.builder()
                .addPart("clientMessageId", UUID.randomUUID().toString()).addPart("durationMs", "2000")
                .addPart("file", "voice.webm", mediaType, java.util.Arrays.copyOf(audio, 12)).build();
        var rejected = assertThrows(HttpClientResponseException.class, () -> send(HttpRequest.POST(path + "/voice", badAudio)
                .contentType(io.micronaut.http.MediaType.MULTIPART_FORM_DATA_TYPE), "alex"));
        assertEquals(HttpStatus.UNSUPPORTED_MEDIA_TYPE, rejected.getStatus());
        assertEquals(HttpStatus.CREATED, send(HttpRequest.POST(path + "/voice", body)
                .contentType(io.micronaut.http.MediaType.MULTIPART_FORM_DATA_TYPE), "alex").getStatus());
        var message = conversations.history(sam, conversation, 10, null).messages().stream()
                .filter(row -> "VOICE".equals(row.kind())).findFirst().orElseThrow();
        assertEquals(List.of(0d, 0.25d, 1d), message.voice().waveform());
        var playback = send(HttpRequest.GET(path + "/" + message.id() + "/voice"), "sam");
        assertEquals(HttpStatus.OK, playback.getStatus());
        assertEquals("private, no-store", playback.getHeaders().get("Cache-Control"));
        assertEquals(mediaType, playback.getContentType().orElseThrow());
        jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("DELETE FROM user_service.message WHERE id = ?")) {
                statement.setObject(1, message.id());
                return statement.executeUpdate();
            }
        });
        assertTrue(messages.findVisibleVoice(conversation, sam, message.id()).isEmpty());
        UUID fallbackId = UUID.randomUUID();
        var oldClient = io.micronaut.http.client.multipart.MultipartBody.builder()
                .addPart("clientMessageId", fallbackId.toString()).addPart("durationMs", "2000")
                .addPart("file", "voice.webm", mediaType, audio).build();
        assertEquals(HttpStatus.CREATED, send(HttpRequest.POST(path + "/voice", oldClient)
                .contentType(io.micronaut.http.MediaType.MULTIPART_FORM_DATA_TYPE), "alex").getStatus());
        var oldMessage = conversations.history(sam, conversation, 10, null).messages().stream()
                .filter(row -> "VOICE".equals(row.kind())).findFirst().orElseThrow();
        assertTrue(oldMessage.voice().waveform().isEmpty());
        for (int attempt = 0; attempt < 30 && admission.reserve(alex, sam).isZero(); attempt++) {
            // Fill the pair budget to distinguish a committed retry from a new send.
        }
        assertFalse(admission.reserve(alex, sam).isZero());
        var exact = io.micronaut.http.client.multipart.MultipartBody.builder()
                .addPart("clientMessageId", fallbackId.toString()).addPart("durationMs", "2000")
                .addPart("file", "voice.webm", mediaType, audio).build();
        assertEquals(HttpStatus.CREATED, send(HttpRequest.POST(path + "/voice", exact)
                .contentType(io.micronaut.http.MediaType.MULTIPART_FORM_DATA_TYPE), "alex").getStatus());
        var different = io.micronaut.http.client.multipart.MultipartBody.builder()
                .addPart("clientMessageId", fallbackId.toString()).addPart("durationMs", "2000")
                .addPart("waveform", "[0,1]").addPart("file", "voice.webm", mediaType, audio).build();
        assertEquals(HttpStatus.CONFLICT, assertThrows(HttpClientResponseException.class,
                () -> send(HttpRequest.POST(path + "/voice", different)
                        .contentType(io.micronaut.http.MediaType.MULTIPART_FORM_DATA_TYPE), "alex")).getStatus());
        assertThrows(RuntimeException.class, () -> conversations.readVoice(sam, conversation, message.id()));
    }

    @Test
    void textAuthorizationPrecedesAdmissionAndCommittedRetriesDoNotUseAnExhaustedBudget() {
        registerEnabled("alex");
        registerEnabled("sam");
        UUID alex = id("alex"), sam = id("sam"), first = UUID.randomUUID();
        String root = "/api/v1/conversations";
        var startBody = Map.of("recipientId", sam, "clientMessageId", first, "text", "Hello");
        assertEquals(HttpStatus.CREATED, socketResponse("alex", "START", null, "start", startBody).getStatus());
        UUID conversation = conversations.withRecipient(alex, sam).conversationId();
        String messages = root + "/" + conversation + "/messages";

        assertEquals(HttpStatus.CONFLICT, assertThrows(HttpClientResponseException.class,
                () -> socketResponse("alex", "SEND", conversation, "send", Map.of("clientMessageId", UUID.randomUUID(), "text", "More"))).getStatus());
        // Exactly 29 of 30 pair reservations should still be available after the denied pending send.
        for (int attempt = 0; attempt < 29; attempt++) assertTrue(admission.reserve(alex, sam).isZero());
        assertFalse(admission.reserve(alex, sam).isZero());
        assertEquals(HttpStatus.CREATED, socketResponse("alex", "START", null, "start", startBody).getStatus());

        assertTrue(conversations.acceptRequest(sam, conversation));
        UUID delivered = UUID.randomUUID();
        conversations.send(alex, conversation, new SendMessageRequest(delivered, "Delivered"));
        assertEquals(HttpStatus.CREATED, socketResponse("alex", "SEND", conversation, "send", Map.of("clientMessageId", delivered, "text", "Delivered")).getStatus());
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, assertThrows(HttpClientResponseException.class,
                () -> socketResponse("alex", "SEND", conversation, "send", Map.of("clientMessageId", UUID.randomUUID(), "text", "New"))).getStatus());
        assertEquals(HttpStatus.CONFLICT, assertThrows(HttpClientResponseException.class,
                () -> socketResponse("alex", "SEND", conversation, "send", Map.of("clientMessageId", delivered, "text", "Changed"))).getStatus());

        UUID staleId = UUID.randomUUID();
        var staleSend = new SendMessageRequest(staleId, "Prepare before privacy changes");
        assertTrue(conversations.prepareSend(alex, conversation, staleId,
                com.sadafm.userservice.messaging.MessagingModels.MessagePayload.text(staleSend.text())).committed().isEmpty());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PUT(root + "/privacy",
                Map.of("contactPolicy", "OFF")), "sam").getStatus());
        assertThrows(RuntimeException.class, () -> conversations.send(alex, conversation, staleSend));
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpClientResponseException.class,
                () -> socketResponse("alex", "SEND", conversation, "send", Map.of("clientMessageId", delivered, "text", "Delivered"))).getStatus());
    }

    @Test
    void existingConversationPreflightRejectsNonMembersAndRechecksABlockBeforeWriting() {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("observer");
        UUID alex = id("alex"), sam = id("sam"), clientId = UUID.randomUUID();
        var first = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Hello"));
        UUID conversation = first.conversationId();
        assertTrue(conversations.acceptRequest(sam, conversation));
        var body = com.sadafm.userservice.messaging.MessagingModels.MessagePayload.text("After admission");
        var preflight = conversations.prepareSend(alex, conversation, clientId, body);
        assertEquals(sam, preflight.recipientId());
        assertTrue(preflight.committed().isEmpty());
        var path = "/api/v1/conversations/" + conversation + "/messages";
        assertEquals(HttpStatus.NOT_FOUND, assertThrows(HttpClientResponseException.class,
                () -> sendChat(conversation, "observer", Map.of("clientMessageId", clientId, "text", body.text()))).getStatus());

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST("/api/v1/users/" + alex + "/block", Map.of()),
                "sam").getStatus());
        assertThrows(RuntimeException.class, () -> conversations.send(alex, conversation,
                new SendMessageRequest(clientId, body.text())));
        assertTrue(messages.findMessage(alex, clientId).isEmpty());
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpClientResponseException.class,
                () -> sendChat(conversation, "alex", Map.of("clientMessageId", clientId, "text", body.text()))).getStatus());
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpClientResponseException.class,
                () -> sendChat(conversation, "sam", Map.of("clientMessageId", clientId, "text", body.text()))).getStatus());
    }

    @Test
    void exactGifRetryNeedsNoProviderAndStillChecksAuthorization() {
        registerEnabled("alex");
        registerEnabled("sam");
        UUID alex = id("alex"), sam = id("sam"), clientId = UUID.randomUUID();
        UUID conversation = conversations.start(alex,
                new StartConversationRequest(sam, UUID.randomUUID(), "Hello")).conversationId();
        assertTrue(conversations.acceptRequest(sam, conversation));
        var payload = new com.sadafm.userservice.messaging.MessagingModels.MessagePayload(
                com.sadafm.userservice.messaging.MessagingModels.MessageKind.GIF, null, "example", "https://static.klipy.com/example.gif",
                "https://static.klipy.com/example.jpg", null, null, null, List.of(),
                new com.sadafm.userservice.messaging.MessagingModels.MessagePayload.GifSize(480, 301),
                new com.sadafm.userservice.messaging.MessagingModels.MessagePayload.GifSize(96, 80));
        var original = conversations.sendMedia(alex, conversation, clientId, payload, null);
        String url = "/api/v1/conversations/" + conversation + "/messages/gif";
        assertEquals(HttpStatus.CREATED, send(HttpRequest.POST(url,
                Map.of("clientMessageId", clientId, "providerId", "example")), "alex").getStatus());
        var candidate = new com.sadafm.userservice.messaging.MessagingModels.MessagePayload(
                com.sadafm.userservice.messaging.MessagingModels.MessageKind.GIF, null, "example", null, null, null, null, null);
        var retry = conversations.prepareSend(alex, conversation, clientId, candidate).committed().orElseThrow();
        assertEquals(original.conversationId(), retry.conversationId());
        assertEquals(original.status(), retry.status());
        assertEquals(original.message(), retry.message());
        assertNotNull(original.inboxUpdate());
        assertNull(retry.inboxUpdate());
        var historyGifs = conversations.history(sam, conversation, 10, null).messages().stream()
                .filter(row -> "GIF".equals(row.kind())).toList();
        assertEquals(1, historyGifs.size());
        var gif = historyGifs.getFirst().gif();
        assertEquals(480, gif.width());
        assertEquals(301, gif.height());
        assertEquals(96, gif.previewWidth());
        assertEquals(80, gif.previewHeight());
        assertEquals(original.message().gif(), gif);
        assertEquals(HttpStatus.CONFLICT, assertThrows(HttpClientResponseException.class,
                () -> send(HttpRequest.POST(url, Map.of("clientMessageId", clientId, "providerId", "different")),
                        "alex")).getStatus());
        assertEquals(HttpStatus.NO_CONTENT,
                send(HttpRequest.POST("/api/v1/users/" + alex + "/block", Map.of()), "sam").getStatus());
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpClientResponseException.class,
                () -> send(HttpRequest.POST(url, Map.of("clientMessageId", clientId, "providerId", "example")),
                        "alex")).getStatus());
    }

    @Test
    void detailsResolveOutsideInboxAndRecheckVisibilityAndConsent() {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("lina");
        UUID alex = id("alex"), sam = id("sam"), lina = id("lina");
        var old = conversations.start(alex, new StartConversationRequest(sam, UUID.randomUUID(), "Hello"));
        UUID conversation = old.conversationId();
        assertFalse(conversations.withRecipient(alex, sam).canSend());
        assertTrue(conversations.acceptRequest(sam, conversation));
        var newer = conversations.start(alex, new StartConversationRequest(lina, UUID.randomUUID(), "Hello Lina"));
        assertTrue(conversations.acceptRequest(lina, newer.conversationId()));
        assertEquals(newer.conversationId(), conversations.inbox(alex, 1, null, null).items().getFirst().conversationId());
        var details = conversations.withRecipient(alex, sam);
        assertEquals(conversation, details.conversationId());
        assertEquals(sam, details.participant().id());
        assertTrue(details.canSend());
        assertEquals(details, conversations.details(alex, conversation));
        long beforeRead = conversations.details(sam, conversation).lastReadSequence();
        long latestSequence = conversations.history(sam, conversation, 10, null).messages().getFirst().sequence();
        conversations.advanceRead(sam, conversation, new AdvanceConversationReadRequest(latestSequence));
        assertTrue(conversations.details(sam, conversation).lastReadSequence() >= beforeRead);
        assertEquals(latestSequence, conversations.details(sam, conversation).lastReadSequence());
        var viaHttp = send(HttpRequest.GET("/api/v1/conversations/with/" + sam), "alex");
        assertEquals(HttpStatus.OK, viaHttp.getStatus());
        assertEquals("private, no-store", viaHttp.getHeaders().get("Cache-Control"));
        assertEquals(HttpStatus.NOT_FOUND, assertThrows(HttpClientResponseException.class,
                () -> send(HttpRequest.GET("/api/v1/conversations/" + conversation), "lina")).getStatus());

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PUT("/api/v1/conversations/privacy",
                Map.of("contactPolicy", "OFF")), "sam").getStatus());
        assertFalse(conversations.details(alex, conversation).canSend());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST("/api/v1/users/" + alex + "/block",
                Map.of()), "sam").getStatus());
        assertEquals(HttpStatus.NOT_FOUND, assertThrows(HttpClientResponseException.class,
                () -> send(HttpRequest.GET("/api/v1/conversations/with/" + sam), "alex")).getStatus());
    }

    @Test
    void inboxFiltersBeforePaginationAndExcludesBlockedPeers() {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("lina");
        UUID alex = id("alex"), sam = id("sam"), lina = id("lina");
        var older = conversations.start(sam, new StartConversationRequest(alex, UUID.randomUUID(), "Hello"));
        assertTrue(conversations.acceptRequest(alex, older.conversationId()));
        conversations.send(sam, older.conversationId(), new SendMessageRequest(UUID.randomUUID(), "Unread"));
        var latest = conversations.start(alex, new StartConversationRequest(lina, UUID.randomUUID(), "Hello"));
        assertTrue(conversations.acceptRequest(lina, latest.conversationId()));

        assertEquals(older.conversationId(), conversations.inbox(alex, 1, null, null, true, "AM")
                .items().getFirst().conversationId());
        assertTrue(conversations.inbox(alex, 1, null, null, false, "%").items().isEmpty());
        assertTrue(conversations.inbox(alex, 1, null, null, true, "lina").items().isEmpty());
        assertEquals(HttpStatus.OK, send(HttpRequest.GET("/api/v1/conversations?unreadOnly=true&query=AM"), "alex").getStatus());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST("/api/v1/users/" + sam + "/block",
                Map.of()), "alex").getStatus());
        assertTrue(conversations.inbox(alex, 1, null, null, true, "sam").items().isEmpty());
    }

    @Test
    void activeAccountsCanSetPrivacyAndOffOnlyAffectsIncomingMessages() {
        register("alex");
        register("sam");
        assertTrue(conversations.privacy(id("sam")).eligible());
        assertEquals("OFF", conversations.privacy(id("sam")).contactPolicy().name());

        var denied = assertThrows(HttpClientResponseException.class, () -> startChat("alex",
                Map.of("recipientId", id("sam"), "clientMessageId", UUID.randomUUID(), "text", "Hello")));
        assertEquals(HttpStatus.FORBIDDEN, denied.getStatus());

        assertEquals(HttpStatus.NO_CONTENT, send(
                HttpRequest.PUT("/api/v1/conversations/privacy", Map.of("contactPolicy", "ALLOW_REQUESTS")), "sam").getStatus());
        assertEquals("ALLOW_REQUESTS", conversations.privacy(id("sam")).contactPolicy().name());

        var request = conversations.start(id("alex"), new StartConversationRequest(id("sam"), UUID.randomUUID(), "Hello"));
        assertEquals("PENDING", request.status().name());
        assertEquals(1, conversations.pendingRequests(id("sam")).size());
        assertTrue(conversations.acceptRequest(id("sam"), request.conversationId()));

        var reply = assertThrows(HttpClientResponseException.class, () -> sendChat(request.conversationId(), "sam",
                Map.of("clientMessageId", UUID.randomUUID(), "text", "Hello back")));
        assertEquals(HttpStatus.FORBIDDEN, reply.getStatus());
        assertEquals(1, conversations.history(id("sam"), request.conversationId(), 10, null).messages().size());
    }

    @Test
    void mutualsPreferenceRequiresBothFollowDirections() {
        register("alex");
        register("sam");
        assertEquals(HttpStatus.NO_CONTENT, send(
                HttpRequest.PUT("/api/v1/conversations/privacy", Map.of("contactPolicy", "MUTUALS")), "sam").getStatus());
        follow("alex", "sam");
        var denied = assertThrows(HttpClientResponseException.class, () -> startChat("alex",
                Map.of("recipientId", id("sam"), "clientMessageId", UUID.randomUUID(), "text", "Hello")));
        assertEquals(HttpStatus.FORBIDDEN, denied.getStatus());

        follow("sam", "alex");
        var started = conversations.start(id("alex"), new StartConversationRequest(id("sam"), UUID.randomUUID(), "Hello"));
        assertEquals("ACTIVE", started.status().name());
        var access = store.findSendPreflight(started.conversationId(), id("alex"), null).orElseThrow();
        assertTrue(access.mutual());
        assertTrue(access.canReceive(access.contactPolicy()));
        assertFalse(access.retryCandidate());
        assertEquals(id("sam"), conversations.typingRecipient(id("alex"), started.conversationId()));
        assertEquals(HttpStatus.CREATED, socketResponse("alex", "SEND", started.conversationId(), "send", Map.of("clientMessageId", UUID.randomUUID(), "text", "Mutual follow allows sending")).getStatus());
        unfollow("sam", "alex");
        var after = store.findSendPreflight(started.conversationId(), id("alex"), null).orElseThrow();
        assertFalse(after.mutual());
        assertFalse(after.canReceive(after.contactPolicy()));
        assertThrows(RuntimeException.class, () -> conversations.typingRecipient(id("alex"), started.conversationId()));
        // Losing send permission does not hide established history.
        assertEquals(2, conversations.history(id("alex"), started.conversationId(), 10, null).messages().size());
        var deniedReply = assertThrows(HttpClientResponseException.class, () -> sendChat(started.conversationId(), "alex",
                Map.of("clientMessageId", UUID.randomUUID(), "text", "Checking in")));
        assertEquals(HttpStatus.FORBIDDEN, deniedReply.getStatus());
    }

    @Test
    void suspendedAccountsCannotUseMessagingEvenWhenTheirPreferenceAllowsRequests() {
        registerEnabled("alex");
        registerEnabled("sam");
        UUID conversation = conversations.start(id("alex"),
                new StartConversationRequest(id("sam"), UUID.randomUUID(), "Hello before suspension")).conversationId();
        assertTrue(conversations.acceptRequest(id("sam"), conversation));
        User sam = userRepository.findById(id("sam")).orElseThrow();
        userRepository.update(new User(sam.id(), sam.username(), sam.displayName(), sam.bio(), sam.avatarUrl(),
                sam.countryCode(), sam.nativeLanguage(), UserStatus.SUSPENDED, sam.createdAt(), sam.updatedAt()));

        var viewer = assertThrows(HttpClientResponseException.class,
                () -> get("/api/v1/conversations/privacy", "sam"));
        assertEquals(HttpStatus.FORBIDDEN, viewer.getStatus());

        var sender = assertThrows(HttpClientResponseException.class, () -> startChat("alex",
                Map.of("recipientId", sam.id(), "clientMessageId", UUID.randomUUID(), "text", "Hello")));
        assertEquals(HttpStatus.FORBIDDEN, sender.getStatus());
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpClientResponseException.class,
                () -> sendChat(conversation, "alex",
                        Map.of("clientMessageId", UUID.randomUUID(), "text", "Denied after suspension"))).getStatus());
    }

    @Test
    void canonicalPairMatchesPostgresAcrossBothSignedWordBoundaries() {
        for (var values : List.of(
                List.of("f0000000-0000-4000-8000-000000000002", "10000000-0000-4000-8000-000000000001"),
                List.of("10000000-0000-4000-ffff-000000000001", "10000000-0000-4000-1000-000000000002"))) {
            var first = UUID.fromString(values.get(0));
            var second = UUID.fromString(values.get(1));
            var pair = UserPair.of(first, second);
            assertEquals(pair, UserPair.of(second, first));
            boolean ordered = jdbc.execute(connection -> {
                try (var statement = connection.prepareStatement("SELECT ?::uuid < ?::uuid")) {
                    statement.setObject(1, pair.low());
                    statement.setObject(2, pair.high());
                    try (var rows = statement.executeQuery()) {
                        assertTrue(rows.next());
                        return rows.getBoolean(1);
                    }
                }
            });
            assertTrue(ordered);
        }
    }

    @Test
    void duplicateStartSerializesAndExactRetryDoesNotChangeUnreadOrAnotherUsersRevision() throws Exception {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("observer");
        var sender = id("alex");
        var recipient = id("sam");
        var sync = refresh;
        var message = new StartConversationRequest(recipient, UUID.randomUUID(), "Hello");
        UUID conversation;
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = threads.submit(() -> conversations.start(sender, message));
            var second = threads.submit(() -> conversations.start(sender, message));
            var result = first.get();
            conversation = result.conversationId();
            assertEquals(result, second.get());
        }
        assertEquals(1L, sync.revision(sender));
        assertEquals(1L, sync.revision(recipient));
        assertEquals(0L, sync.revision(id("observer")));
        assertEquals(1, messages.history(conversation, sender, Long.MAX_VALUE, 10).size());
        var conflict = assertThrows(HttpClientResponseException.class, () -> startChat("alex",
                Map.of("recipientId", recipient, "clientMessageId", message.clientMessageId(), "text", "Different text")));
        assertEquals(HttpStatus.CONFLICT, conflict.getStatus());

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST("/api/v1/users/" + sender + "/block", Map.of()), "sam").getStatus());
        var forbidden = assertThrows(HttpClientResponseException.class, () -> startChat("alex",
                Map.of("recipientId", recipient, "clientMessageId", message.clientMessageId(), "text", message.text())));
        assertEquals(HttpStatus.FORBIDDEN, forbidden.getStatus());
        assertTrue(conversations.pendingRequests(recipient).isEmpty());
    }

    @Test
    void parallelReadAndSendKeepCursorMonotonicAndUnreadExact() throws Exception {
        registerEnabled("alex");
        registerEnabled("sam");
        var sender = id("alex");
        var recipient = id("sam");
        var first = conversations.start(sender, new StartConversationRequest(recipient, UUID.randomUUID(), "First"));
        var conversation = first.conversationId();
        assertTrue(conversations.acceptRequest(recipient, conversation));
        for (int i = 2; i <= 20; i++) {
            conversations.send(sender, conversation, new SendMessageRequest(UUID.randomUUID(), "Message " + i));
        }
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var later = threads.submit(() -> conversations.advanceRead(recipient, conversation, new AdvanceConversationReadRequest(20L)).lastReadSequence());
            var earlier = threads.submit(() -> conversations.advanceRead(recipient, conversation, new AdvanceConversationReadRequest(15L)).lastReadSequence());
            var send = threads.submit(() -> conversations.send(sender, conversation, new SendMessageRequest(UUID.randomUUID(), "Last")));
            assertEquals(20L, later.get());
            assertTrue(earlier.get() >= 15L);
            assertEquals(21L, send.get().message().sequence());
        }
        assertEquals(20L, store.findMemberState(conversation, recipient).orElseThrow().lastReadSequence());
        assertEquals(1L, store.inbox(recipient, null, null, 10, false, "").getFirst().unreadCount());
    }

    @Test
    void recipientCanReportOnceAndDurableOutboxPublishes() {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("observer");
        var result = conversations.start(id("alex"),
                new StartConversationRequest(id("sam"), UUID.randomUUID(), "Hello"));
        var endpoint = "/api/v1/conversations/" + result.conversationId() + "/messages/" +
                result.message().id() + "/report";
        var reason = Map.of("reason", "SPAM");
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(endpoint, reason), "sam").getStatus());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(endpoint, reason), "sam").getStatus());
        var denied = assertThrows(HttpClientResponseException.class, () ->
                send(HttpRequest.POST(endpoint, reason), "observer"));
        assertEquals(HttpStatus.NOT_FOUND, denied.getStatus());
        long reports = jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT COUNT(*) FROM user_service.messaging_report WHERE message_id = ?")) {
                statement.setObject(1, result.message().id());
                try (var rows = statement.executeQuery()) {
                    rows.next();
                    return rows.getLong(1);
                }
            }
        });
        assertEquals(1L, reports);
        await("recipient outbox publication", 6000, () -> jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement("""
                    SELECT COUNT(*) = 2 FROM user_service.messaging_event_outbox
                    WHERE user_id IN (?, ?) AND kind = 'REQUEST_CREATED' AND published_at IS NOT NULL
                    """)) {
                statement.setObject(1, id("alex"));
                statement.setObject(2, id("sam"));
                try (var rows = statement.executeQuery()) {
                    rows.next();
                    return rows.getBoolean(1);
                }
            }
        }));
    }

    @Test
    void distributedAdmissionCapsDistinctRecipientsAndAggregateInbound() {
        UUID manyTargets = UUID.randomUUID();
        for (int count = 0; count < 20; count++) {
            assertTrue(admission.reserve(manyTargets, UUID.randomUUID()).isZero());
        }
        assertFalse(admission.reserve(manyTargets, UUID.randomUUID()).isZero());

        UUID targeted = UUID.randomUUID();
        for (int count = 0; count < 30; count++) {
            assertTrue(admission.reserve(UUID.randomUUID(), targeted).isZero());
        }
        assertFalse(admission.reserve(UUID.randomUUID(), targeted).isZero());
    }

    @Test
    void rollbackDoesNotProduceAnOutboxEventOrAdvanceTheUserRevision() {
        registerEnabled("alex");
        UUID user = id("alex");
        var observer = refresh;
        assertThrows(IllegalStateException.class, () -> transactions.executeWrite(status -> {
            sync.changed(MessagingSync.Kind.READ_CHANGED, user);
            throw new IllegalStateException("rollback");
        }));
        assertEquals(0L, observer.revision(user));
        boolean hasEvent = jdbc.execute(connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT EXISTS (SELECT 1 FROM user_service.messaging_event_outbox WHERE user_id = ?)")) {
                statement.setObject(1, user);
                try (var rows = statement.executeQuery()) {
                    rows.next();
                    return rows.getBoolean(1);
                }
            }
        });
        assertFalse(hasEvent);
    }

    @Test
    void pendingKeysetPaginationReturnsEveryVisibleRequestOnce() {
        registerEnabled("alex");
        registerEnabled("sam");
        registerEnabled("ren");
        var recipient = id("sam");
        conversations.start(id("alex"), new StartConversationRequest(recipient, UUID.randomUUID(), "Hello from Alex"));
        conversations.start(id("ren"), new StartConversationRequest(recipient, UUID.randomUUID(), "Hello from Ren"));
        var first = conversations.pendingRequestsPage(recipient, 1, null, null);
        var second = conversations.pendingRequestsPage(recipient, 1, first.nextExpiresAt(), first.nextConversationId());
        assertEquals(1, first.items().size());
        assertEquals(1, second.items().size());
        assertNotEquals(first.items().getFirst().conversationId(), second.items().getFirst().conversationId());
        assertNull(second.nextConversationId());
        assertTrue(conversations.pendingRequests(id("alex")).isEmpty());
    }
}


