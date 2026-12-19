package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.dm.service.DmService.DmPush;
import com.sadafm.userservice.dm.service.DmService.DmPushKind;
import com.sadafm.userservice.dm.service.DmService.DmPushPreview;
import com.sadafm.userservice.notification.config.NotificationProperties;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.domain.PushDeviceToken;
import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.repository.TestNotificationStore;
import com.sadafm.userservice.shared.observability.BusinessMetrics;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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
    void directMessagePushIsDataOnlyAndBoundToTheIntendedAccount() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID conversationId = UUID.randomUUID();
        var payload = new java.util.concurrent.CompletableFuture<Map<String, Object>>();
        TestNotificationStore repo = new TestNotificationStore() {
            @Override
            public List<PushDeviceToken> findDeviceTokens(Collection<UUID> userIds) {
                assertEquals(Set.of(userId), Set.copyOf(userIds));
                return List.of(new PushDeviceToken(UUID.randomUUID(), userId, "token",
                    "web", Instant.now(), Instant.now()));
            }
        };
        var props = new NotificationProperties("sec", null, 16, Duration.ofMinutes(30),
            Duration.ofMinutes(5), Duration.ofHours(24), Duration.ofMinutes(10),
            Duration.ofSeconds(25), 14, 30);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var service = new FcmPushServiceImpl(repo, props, ObjectMapper.getDefault(), executor,
                (project, accessToken, token, bytes) -> {
                    payload.complete(child(readJson(bytes), "message"));
                    return new FcmPushServiceImpl.SendResult(200, null);
                },
                new BusinessMetrics(new SimpleMeterRegistry()), "sadafm-push", () -> "token");
            service.sendDirectMessage(new DmPush(userId, conversationId, DmPushKind.REQUEST));
            var message = payload.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertFalse(message.containsKey("notification"));
            assertFalse(message.containsKey("android"));
            assertFalse(message.containsKey("apns"));
            var data = child(message, "data");
            assertEquals("MESSAGING_NOTICE", data.get("type"));
            assertEquals(userId.toString(), data.get("accountId"));
            assertEquals(conversationId.toString(), data.get("conversationId"));
            assertEquals("REQUEST", data.get("kind"));
            assertEquals(Set.of("accountId", "conversationId", "eventId", "kind", "type"), data.keySet());
            var headers = child(child(message, "webpush"), "headers");
            assertEquals("86400", headers.get("TTL"));
            assertEquals("low", headers.get("Urgency"));
            assertTrue(headers.get("Topic").toString().matches("dm_[A-Za-z0-9_-]{22}"));
        }
    }

    @Test
    void nativeDmAlertsKeepPrivateContentOffTheLockScreenAndPreserveWebDelivery() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID conversationId = UUID.randomUUID();
        var platforms = List.of("web", "android", "ios");
        TestNotificationStore repo = new TestNotificationStore() {
            @Override
            public List<PushDeviceToken> findDeviceTokens(Collection<UUID> userIds) {
                assertEquals(Set.of(userId), Set.copyOf(userIds));
                return platforms.stream().map(platform -> new PushDeviceToken(
                        UUID.randomUUID(), userId, platform, platform, Instant.now(), Instant.now())).toList();
            }
        };
        var props = new NotificationProperties("sec", null, 16, Duration.ofMinutes(30),
                Duration.ofMinutes(5), Duration.ofHours(24), Duration.ofMinutes(10),
                Duration.ofSeconds(25), 14, 30);
        for (var kind : DmPushKind.values()) {
            var payloads = new java.util.concurrent.ConcurrentHashMap<String, Map<String, Object>>();
            var done = new java.util.concurrent.CountDownLatch(platforms.size());
            long before = Instant.now().getEpochSecond();
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var service = new FcmPushServiceImpl(repo, props, ObjectMapper.getDefault(), executor,
                        (project, accessToken, token, bytes) -> {
                            payloads.put(token, child(readJson(bytes), "message"));
                            done.countDown();
                            return new FcmPushServiceImpl.SendResult(200, null);
                        }, new BusinessMetrics(new SimpleMeterRegistry()), "sadafm-push", () -> "token");
                service.sendDirectMessage(new DmPush(userId, conversationId, kind,
                        new DmPushPreview("Private sender", "Private text")));
                assertTrue(done.await(5, java.util.concurrent.TimeUnit.SECONDS));
            }
            var web = payloads.get("web");
            assertFalse(web.containsKey("notification"));
            assertFalse(web.containsKey("android"));
            assertFalse(web.containsKey("apns"));
            var webData = child(web, "data");
            if (kind == DmPushKind.REQUEST) {
                assertFalse(webData.containsKey("preview"));
            } else {
                assertEquals("Private sender", webData.get("senderName"));
                assertEquals("Private text", webData.get("preview"));
            }
            int ttl = kind == DmPushKind.ROOM_INVITE ? 1800 : 86400;
            assertEquals(Integer.toString(ttl), child(child(web, "webpush"), "headers").get("TTL"));
            for (String platform : List.of("android", "ios")) {
                var nativeMessage = payloads.get(platform);
                var data = child(nativeMessage, "data");
                assertEquals(Set.of("type", "accountId", "eventId", "conversationId", "kind"), data.keySet());
                assertEquals(userId.toString(), data.get("accountId"));
                assertEquals(conversationId.toString(), data.get("conversationId"));
                assertEquals(webData.get("eventId"), data.get("eventId"));
                assertEquals(webData.get("kind"), data.get("kind"));
                assertEquals("SadaFM", child(nativeMessage, "notification").get("title"));
                assertEquals(kind == DmPushKind.REQUEST ? "New message request" : "New private message",
                        child(nativeMessage, "notification").get("body"));
                assertFalse(nativeMessage.containsKey("webpush"));
                assertFalse(nativeMessage.containsKey(platform.equals("android") ? "apns" : "android"));
            }
            var android = child(payloads.get("android"), "android");
            assertEquals("high", android.get("priority"));
            assertEquals(ttl + "s", android.get("ttl"));
            var apns = child(child(payloads.get("ios"), "apns"), "headers");
            assertEquals("alert", apns.get("apns-push-type"));
            assertEquals("10", apns.get("apns-priority"));
            long expiration = Long.parseLong(apns.get("apns-expiration").toString());
            assertTrue(expiration >= before + ttl && expiration <= Instant.now().getEpochSecond() + ttl);
        }
    }

    @Test
    void activeAndInvitePushesUseTheSamePerThreadTopicButDifferentLifetimes() {
        UUID thread = UUID.randomUUID();
        var normal = FcmPushServiceImpl.dmWebPushHeaders(thread, DmPushKind.MESSAGE);
        var invite = FcmPushServiceImpl.dmWebPushHeaders(thread, DmPushKind.ROOM_INVITE);
        assertEquals("86400", normal.get("TTL"));
        assertEquals("normal", normal.get("Urgency"));
        assertEquals("1800", invite.get("TTL"));
        assertEquals("high", invite.get("Urgency"));
        assertEquals(normal.get("Topic"), invite.get("Topic"));
        assertNotEquals(normal.get("Topic"),
                FcmPushServiceImpl.dmWebPushHeaders(UUID.randomUUID(), DmPushKind.MESSAGE).get("Topic"));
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
            assertFalse(child(followerJson, "message").containsKey("android"));
            assertFalse(child(followerJson, "message").containsKey("apns"));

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
