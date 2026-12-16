package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.notification.config.NotificationProperties;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.domain.PushDeviceToken;
import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.repository.TestNotificationStore;
import com.sadafm.userservice.shared.observability.BusinessMetrics;
import com.sadafm.userservice.shared.realtime.MessagingPushNotice;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micronaut.serde.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.IOException;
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

    /**
     * Decode a JSON object body with Micronaut Serde's ObjectMapper
     * (it has no readTree(); Map decoding is the equivalent).
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> readJson(byte[] body) throws IOException {
        return (Map<String, Object>) ObjectMapper.getDefault().readValue(body, Map.class);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> child(Map<String, Object> map, String key) {
        Object value = map.get(key);
        return value instanceof Map<?, ?> child ? (Map<String, Object>) child : Map.of();
    }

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
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24), Duration.ofMinutes(10),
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
                        var message = child(readJson(body), "message");
                        assertEquals(token, message.get("token"));
                        assertEquals("Alice is live", child(message, "notification").get("title"));
                        assertEquals("/room/" + roomId, child(message, "data").get("url"));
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
                    new BusinessMetrics(new SimpleMeterRegistry()), "sadafm-push", () -> "test-access-token");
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
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24), Duration.ofMinutes(10),
                Duration.ofSeconds(25), 14, 30);

        try (ExecutorService virtualPool = Executors.newVirtualThreadPerTaskExecutor()) {
            FcmPushServiceImpl service = new FcmPushServiceImpl(
                    new TestNotificationStore() {
                    }, props, ObjectMapper.getDefault(), virtualPool, fakeTransport,
                    new BusinessMetrics(new SimpleMeterRegistry()), null, null);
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
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24), Duration.ofMinutes(10),
                Duration.ofSeconds(25), 14, 30);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            FcmPushServiceImpl service = new FcmPushServiceImpl(
                    new TestNotificationStore() {
                    }, props, ObjectMapper.getDefault(), pool,
                    (projectId, accessToken, token, body) -> new FcmPushServiceImpl.SendResult(200, null),
                    new BusinessMetrics(new SimpleMeterRegistry()), "sadafm-push", () -> "test-access-token");

            var follower = new NotificationResponse(UUID.randomUUID(), UUID.randomUUID(), "Nadia", null,
                    NotificationType.NEW_FOLLOWER, null, "Nadia followed you", null, false, Instant.now());
            var followerJson = readJson(service.buildFcmMessage("tok", follower));
            assertEquals("/people?q=Nadia", child(child(followerJson, "message"), "data").get("url"));

            UUID roomId = UUID.randomUUID();
            var live = new NotificationResponse(UUID.randomUUID(), UUID.randomUUID(), "Alice", null,
                    NotificationType.HOST_WENT_LIVE, roomId, "Alice is live", "Join now", false, Instant.now());
            var liveJson = readJson(service.buildFcmMessage("tok", live));
            assertEquals("/room/" + roomId, child(child(liveJson, "message"), "data").get("url"));
            assertEquals("/room/" + roomId,
                    child(child(child(liveJson, "message"), "webpush"), "fcm_options").get("link"));
        }
    }

    @Test
    void privatePushIsDataOnlyScopedAndRecheckedBeforeTransport() {
        var account = UUID.randomUUID();
        var other = UUID.randomUUID();
        var notice = new MessagingPushNotice(UUID.randomUUID(), account, UUID.randomUUID(),
                MessagingPushNotice.Kind.REQUEST);
        var now = Instant.now();
        var repo = new TestNotificationStore() {
            @Override
            public List<PushDeviceToken> findDeviceTokens(Collection<UUID> userIds) {
                assertEquals(List.of(account), List.copyOf(userIds));
                return List.of(new PushDeviceToken(UUID.randomUUID(), account, "owner-token", "web", now, now),
                        new PushDeviceToken(UUID.randomUUID(), other, "other-token", "web", now, now));
            }
        };
        var deliveries = new CopyOnWriteArrayList<String>();
        var decisions = new AtomicInteger();
        var suppressed = new java.util.concurrent.CountDownLatch(1);
        var delivered = new java.util.concurrent.CountDownLatch(1);
        var props = new NotificationProperties("sec", null,
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24), Duration.ofMinutes(10),
                Duration.ofSeconds(25), 14, 30);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var service = new FcmPushServiceImpl(repo, props, ObjectMapper.getDefault(), pool,
                    (project, access, token, body) -> {
                        var message = child(readJson(body), "message");
                        assertNull(message.get("notification"));
                        assertEquals(Map.of("type", "MESSAGING_NOTICE", "eventId", notice.eventId().toString(),
                                "accountId", account.toString(), "conversationId", notice.conversationId().toString(),
                                "kind", "REQUEST"), child(message, "data"));
                        deliveries.add(token);
                        delivered.countDown();
                        return new FcmPushServiceImpl.SendResult(200, null);
                    }, new BusinessMetrics(new SimpleMeterRegistry()), "sadafm-push", () -> "test-access-token");
            service.sendMessagingNotice(notice, () -> {
                decisions.incrementAndGet();
                suppressed.countDown();
                return false;
            });
            assertTrue(await(suppressed), "Eligibility must be rechecked at the transport");
            assertEquals(1, decisions.get());
            assertTrue(deliveries.isEmpty());
            service.sendMessagingNotice(notice, () -> true);
            assertTrue(await(delivered));
        }
        assertEquals(List.of("owner-token"), deliveries);
    }

    private static boolean await(java.util.concurrent.CountDownLatch latch) {
        try {
            return latch.await(3, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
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
