package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.notification.config.NotificationProperties;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.domain.PushDeviceToken;
import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.repository.TestNotificationStore;
import io.micronaut.serde.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FcmPushServiceTest {

    @Test
    void sendsFcmMessagesCapsConcurrencyAt16AndRemovesUnregisteredTokens() throws Exception {
        List<PushDeviceToken> stored = new ArrayList<>();
        Map<UUID, NotificationResponse> batch = new LinkedHashMap<>();
        UUID roomId = UUID.randomUUID();
        for (int i = 0; i < 40; i++) {
            UUID uid = UUID.randomUUID();
            stored.add(new PushDeviceToken(
                    UUID.randomUUID(),
                    uid,
                    "dQw4_test_token_" + i + ":APA91bHk-abcDEF123_456",
                    "web",
                    Instant.now(),
                    Instant.now()));
            batch.put(uid, new NotificationResponse(
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    "Alice",
                    null,
                    NotificationType.HOST_WENT_LIVE,
                    roomId,
                    "Alice is live",
                    "Join now",
                    false,
                    Instant.now()));
        }

        List<String> deletedTokens = new CopyOnWriteArrayList<>();
        TestNotificationStore repo = new TestNotificationStore() {
            @Override
            public List<PushDeviceToken> findDeviceTokens(Collection<UUID> userIds) {
                return stored;
            }

            @Override
            public int deleteTokens(Collection<String> tokens) {
                deletedTokens.addAll(tokens);
                return tokens.size();
            }
        };

        NotificationProperties props = new NotificationProperties(
                "sec", null,
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24),
                Duration.ofSeconds(25), 14, 30);

        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger delivered = new AtomicInteger();

        FcmPushServiceImpl.FcmHttpTransport fakeTransport =
                (projectId, accessToken, token, body) -> {
                    int current = inFlight.incrementAndGet();
                    maxConcurrent.accumulateAndGet(current, Math::max);
                    try {
                        assertEquals("sadafm-push", projectId);
                        assertEquals("test-access-token", accessToken);
                        // Body is the FCM HTTP v1 message for this token.
                        var message = ObjectMapper.getDefault().readTree(body).path("message");
                        assertEquals(token, message.path("token").asText());
                        assertEquals("Alice is live", message.path("notification").path("title").asText());
                        assertEquals("/room/" + roomId, message.path("data").path("url").asText());
                        Thread.sleep(15);
                        delivered.incrementAndGet();
                        return token.endsWith("_0:APA91bHk-abcDEF123_456")
                                || token.endsWith("_1:APA91bHk-abcDEF123_456")
                                ? new FcmPushServiceImpl.SendResult(404, "NOT_FOUND")
                                : new FcmPushServiceImpl.SendResult(200, null);
                    } finally {
                        inFlight.decrementAndGet();
                    }
                };

        try (ExecutorService virtualPool = Executors.newVirtualThreadPerTaskExecutor()) {
            FcmPushServiceImpl service = new FcmPushServiceImpl(
                    repo, props, ObjectMapper.getDefault(), virtualPool, fakeTransport,
                    "sadafm-push", () -> "test-access-token");
            service.sendBatch(batch);

            long deadline = System.currentTimeMillis() + 5000;
            while ((delivered.get() < 40 || deletedTokens.size() < 2) && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }

            assertEquals(40, delivered.get());
            assertTrue(maxConcurrent.get() <= 16, "Expected max concurrent <= 16, got " + maxConcurrent.get());
            assertTrue(maxConcurrent.get() >= 2, "Expected concurrent execution on virtual threads");
            assertEquals(2, deletedTokens.size());
            assertTrue(deletedTokens.contains("dQw4_test_token_0:APA91bHk-abcDEF123_456"));
            assertTrue(deletedTokens.contains("dQw4_test_token_1:APA91bHk-abcDEF123_456"));
        }
    }

    @Test
    void sendBatchDoesNothingWithoutFirebaseCredentials() throws Exception {
        AtomicInteger transportCalls = new AtomicInteger();
        FcmPushServiceImpl.FcmHttpTransport fakeTransport =
                (projectId, accessToken, token, body) -> {
                    transportCalls.incrementAndGet();
                    return new FcmPushServiceImpl.SendResult(200, null);
                };

        NotificationProperties props = new NotificationProperties(
                "sec", null,
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24),
                Duration.ofSeconds(25), 14, 30);

        try (ExecutorService virtualPool = Executors.newVirtualThreadPerTaskExecutor()) {
            FcmPushServiceImpl service = new FcmPushServiceImpl(
                    new TestNotificationStore() {
                    }, props, ObjectMapper.getDefault(), virtualPool, fakeTransport, null, null);
            service.sendBatch(Map.of(UUID.randomUUID(), new NotificationResponse(
                    UUID.randomUUID(), UUID.randomUUID(), "Alice", null,
                    NotificationType.HOST_WENT_LIVE, UUID.randomUUID(),
                    "Alice is live", "Join now", false, Instant.now())));
            Thread.sleep(100);
            assertEquals(0, transportCalls.get());
        }
    }

    @Test
    void buildFcmMessageDeepLinksFollowAppRoutes() throws Exception {
        NotificationProperties props = new NotificationProperties(
                "sec", null,
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24),
                Duration.ofSeconds(25), 14, 30);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            FcmPushServiceImpl service = new FcmPushServiceImpl(
                    new TestNotificationStore() {
                    }, props, ObjectMapper.getDefault(), pool,
                    (projectId, accessToken, token, body) -> new FcmPushServiceImpl.SendResult(200, null),
                    "sadafm-push", () -> "test-access-token");

            var follower = new NotificationResponse(UUID.randomUUID(), UUID.randomUUID(), "Nadia", null,
                    NotificationType.NEW_FOLLOWER, null, "Nadia followed you", null, false, Instant.now());
            var followerJson = ObjectMapper.getDefault().readTree(service.buildFcmMessage("tok", follower));
            assertEquals("/people?q=Nadia", followerJson.path("message").path("data").path("url").asText());

            UUID roomId = UUID.randomUUID();
            var live = new NotificationResponse(UUID.randomUUID(), UUID.randomUUID(), "Alice", null,
                    NotificationType.HOST_WENT_LIVE, roomId, "Alice is live", "Join now", false, Instant.now());
            var liveJson = ObjectMapper.getDefault().readTree(service.buildFcmMessage("tok", live));
            assertEquals("/room/" + roomId, liveJson.path("message").path("data").path("url").asText());
            assertEquals("/room/" + roomId,
                    liveJson.path("message").path("webpush").path("fcm_options").path("link").asText());
        }
    }

    @Test
    void parseErrorStatusExtractsFcmErrorStatus() {
        assertEquals("NOT_FOUND", FcmPushServiceImpl.parseErrorStatus(
                "{\"error\":{\"code\":404,\"message\":\"Requested entity was not found.\",\"status\":\"NOT_FOUND\"}}"));
        assertEquals("UNREGISTERED", FcmPushServiceImpl.parseErrorStatus(
                "{\"error\":{\"code\":404,\"message\":\"Unregistered.\",\"status\":\"UNREGISTERED\"}}"));
        assertNull(FcmPushServiceImpl.parseErrorStatus(null));
        assertNull(FcmPushServiceImpl.parseErrorStatus(""));
        assertNull(FcmPushServiceImpl.parseErrorStatus("not json"));
        assertNull(FcmPushServiceImpl.parseErrorStatus("{}"));
    }
}
