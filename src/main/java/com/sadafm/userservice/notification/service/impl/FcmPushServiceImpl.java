package com.sadafm.userservice.notification.service.impl;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.sadafm.userservice.dm.service.DmService.DmPush;
import com.sadafm.userservice.dm.service.DmService.DmPushKind;
import com.sadafm.userservice.notification.config.FcmProperties;
import com.sadafm.userservice.notification.config.NotificationProperties;
import com.sadafm.userservice.notification.domain.PushDeviceToken;
import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.repository.NotificationStore;
import com.sadafm.userservice.notification.service.PushService;
import com.sadafm.userservice.shared.observability.BusinessMetrics;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.serde.ObjectMapper;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;

/**
 * Firebase Cloud Messaging (HTTP v1) push sender running on Micronaut's Virtual Thread
 * executor, bounded by a {@link Semaphore} (default 16) so 500-follower bursts never exhaust memory on 512MB RAM.
 *
 * <p>Credentials come from the {@code FIREBASE_SERVICE_ACCOUNT_JSON} environment variable (bound via
 * {@link FcmProperties}). The project id is read from the same JSON. Without it, push is silently disabled:
 * notifications still persist and stream over SSE.
 */
@Singleton
@Slf4j
class FcmPushServiceImpl implements PushService {

    interface FcmHttpTransport {
        SendResult send(String projectId, String accessToken, String token, byte[] body)
                throws IOException, InterruptedException;
    }

    record SendResult(int status, @Nullable String errorStatus) {
    }

    interface AccessTokenProvider {
        @Nullable String accessToken() throws IOException;
    }

    private static final String FCM_SCOPE = "https://www.googleapis.com/auth/firebase.messaging";
    private static final String FCM_SEND_URL = "https://fcm.googleapis.com/v1/projects/%s/messages:send";
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(8);

    private final NotificationStore store;
    private final BusinessMetrics metrics;
    private final NotificationProperties properties;
    private final ObjectMapper objectMapper;
    private final ExecutorService blockingExecutor;
    private final Semaphore concurrencyLimiter;
    private final FcmHttpTransport transport;
    @Nullable
    private final String projectId;
    @Nullable
    private final AccessTokenProvider tokenProvider;

    @Inject
    FcmPushServiceImpl(
            NotificationStore store,
            NotificationProperties properties,
            ObjectMapper objectMapper,
            @Named(TaskExecutors.BLOCKING) ExecutorService blockingExecutor,
            FcmProperties fcmProperties,
            BusinessMetrics metrics) {
        this(store, properties, objectMapper, blockingExecutor, defaultTransport(objectMapper), metrics,
                parseProjectId(fcmProperties.serviceAccountJson(), objectMapper),
                tokenProviderFor(fcmProperties.serviceAccountJson()));
    }

    FcmPushServiceImpl(
            NotificationStore store,
            NotificationProperties properties,
            ObjectMapper objectMapper,
            ExecutorService blockingExecutor,
            FcmHttpTransport transport,
            BusinessMetrics metrics,
            @Nullable String projectId,
            @Nullable AccessTokenProvider tokenProvider) {
        this.store = store;
        this.metrics = metrics;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.blockingExecutor = blockingExecutor;
        this.concurrencyLimiter = new Semaphore(Math.max(1, properties.maxPushConcurrency()));
        this.transport = transport;
        this.projectId = projectId;
        this.tokenProvider = tokenProvider;
        if (projectId == null || tokenProvider == null) {
            log.warn("FCM push disabled: FIREBASE_SERVICE_ACCOUNT_JSON is missing or invalid");
        }
    }

    boolean liveActivityAvailable() {
        return projectId != null && tokenProvider != null;
    }

    /** Only terminal dismissal, sent over the existing authenticated transport. */
    boolean retryLiveActivityEnd(String fcmToken, String pushToken) {
        if (!liveActivityAvailable()) return true;
        boolean acquired = false;
        try {
            acquired = concurrencyLimiter.tryAcquire(1, java.util.concurrent.TimeUnit.SECONDS);
            if (!acquired) return true;
            String access = tokenProvider.accessToken();
            if (access == null || access.isBlank()) return true;
            byte[] body = objectMapper.writeValueAsBytes(
                    com.sadafm.userservice.notification.liveactivity.LiveActivityEndPayload.message(
                            fcmToken, pushToken, Instant.now()));
            SendResult result = transport.send(projectId, access, fcmToken, body);
            // Invalid activity tokens are not evidence that the general FCM device
            // token is invalid. Never delete or notify the whole device here.
            return result.status() == 429 || result.status() >= 500
                    || result.status() == 401 || result.status() == 403;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return true;
        } catch (Exception e) {
            // Some SDK/transport exceptions contain request bodies. Do not log them.
            metrics.fcmFailure("transport");
            return true;
        } finally {
            if (acquired) concurrencyLimiter.release();
        }
    }

    @Override
    public void sendBatch(Map<UUID, NotificationResponse> notificationsByRecipient) {
        if (notificationsByRecipient.isEmpty() || projectId == null || tokenProvider == null) return;
        Map<UUID, PushPayload> payloads = new LinkedHashMap<>();
        notificationsByRecipient.forEach((id, notification) -> payloads.put(id, PushPayload.from(notification)));
        sendPayloads(payloads);
    }

    void sendDirectMessage(DmPush notice) {
        // Web remains data only; native devices receive a generic OS-visible alert.
        var preview = notice.preview();
        sendPayloads(Map.of(notice.recipientId(), new PushPayload(UUID.randomUUID(), "MESSAGING_NOTICE",
                notice.conversationId(), preview == null ? null : preview.senderName(), null,
                preview == null ? null : preview.text(), "/chats", notice.recipientId(), notice.kind())));
    }

    private void sendPayloads(Map<UUID, PushPayload> notificationsByRecipient) {
        if (notificationsByRecipient.isEmpty() || projectId == null || tokenProvider == null) {
            return;
        }
        Map<UUID, PushPayload> snapshot = Map.copyOf(notificationsByRecipient);
        blockingExecutor.execute(() -> dispatchAsync(snapshot));
    }

    private void dispatchAsync(Map<UUID, PushPayload> notificationsByRecipient) {
        final String accessToken;
        try {
            accessToken = tokenProvider.accessToken();
        } catch (IOException e) {
            metrics.fcmFailure("auth");
            log.warn("Could not obtain FCM access token; skipping push batch", e);
            return;
        }
        if (accessToken == null || accessToken.isBlank()) {
            return;
        }
        List<PushDeviceToken> targets = store.findDeviceTokens(notificationsByRecipient.keySet());
        if (targets.isEmpty()) {
            return;
        }
        deliverAll(targets, notificationsByRecipient, accessToken);
    }

    private void deliverAll(List<PushDeviceToken> targets, Map<UUID, PushPayload> notificationsByRecipient,
                            String accessToken) {
        Set<String> staleTokens = ConcurrentHashMap.newKeySet();
        List<CompletableFuture<Void>> futures = new ArrayList<>(targets.size());
        for (PushDeviceToken deviceToken : targets) {
            try {
                concurrencyLimiter.acquire();
            } catch (InterruptedException e) {
                metrics.fcmFailure("transport");
                Thread.currentThread().interrupt();
                break;
            }
            try {
                futures.add(CompletableFuture.runAsync(
                        () -> deliverWithPermit(deviceToken, notificationsByRecipient, staleTokens, accessToken),
                        blockingExecutor));
            } catch (RuntimeException e) {
                concurrencyLimiter.release();
                metrics.fcmFailure("transport");
                log.debug("Could not schedule FCM delivery: {}", e.toString());
            }
        }
        if (!futures.isEmpty()) {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        }
        if (!staleTokens.isEmpty()) {
            try {
                int removed = store.deleteTokens(staleTokens);
                log.info("Removed {} stale FCM device token(s) after 404/UNREGISTERED response", removed);
            } catch (RuntimeException e) {
                log.warn("Failed to remove stale FCM device tokens", e);
            }
        }
    }

    private void deliverWithPermit(PushDeviceToken deviceToken, Map<UUID, PushPayload> notificationsByRecipient,
                                   Set<String> staleTokens, String accessToken) {
        try {
            var notification = notificationsByRecipient.get(deviceToken.userId());
            if (notification == null) return;
            byte[] body = buildFcmMessage(deviceToken.token(), deviceToken.platform(), notification);
            SendResult result = transport.send(projectId, accessToken, deviceToken.token(), body);
            if (result.status() == 404 || result.status() == 410 || "UNREGISTERED".equals(result.errorStatus())) {
                metrics.fcmFailure("unregistered");
                staleTokens.add(deviceToken.token());
            } else if (result.status() >= 500) {
                metrics.fcmFailure("http_5xx");
                log.debug("FCM delivery returned HTTP {} ({})", result.status(), result.errorStatus());
            } else if (result.status() >= 400) {
                metrics.fcmFailure("http_4xx");
                log.debug("FCM delivery returned HTTP {} ({})", result.status(), result.errorStatus());
            }
        } catch (InterruptedException e) {
            metrics.fcmFailure("transport");
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            metrics.fcmFailure("transport");
            log.debug("FCM delivery failed: {}", e.toString());
        } finally {
            concurrencyLimiter.release();
        }
    }

    byte[] buildFcmMessage(String token, NotificationResponse notification) throws IOException {
        return buildFcmMessage(token, null, PushPayload.from(notification));
    }

    private byte[] buildFcmMessage(String token, @Nullable String platform, PushPayload notification) throws IOException {
        if (notification.accountId() != null && notification.referenceId() != null) {
            boolean request = notification.dmKind() == DmPushKind.REQUEST;
            Map<String, String> dmData = new LinkedHashMap<>(Map.of(
                    "type", notification.type(),
                    "accountId", notification.accountId().toString(),
                    "eventId", notification.id().toString(),
                    "conversationId", notification.referenceId().toString(),
                    "kind", request ? "REQUEST" : "MESSAGE"
            ));
            // Only explicitly registered native platforms get OS-rendered notifications.
            // Never include a sender name or message preview in native push data: a token
            // can outlive a local login and the lock screen is not account-aware.
            if ("android".equals(platform) || "ios".equals(platform)) {
                int ttl = dmTtlSeconds(notification.dmKind());
                var alert = new FcmNotification("SadaFM",
                        request ? "New message request" : "New private message");
                var android = "android".equals(platform)
                        ? new FcmAndroid("high", ttl + "s") : null;
                var apns = "ios".equals(platform) ? new FcmApns(Map.of(
                        "apns-push-type", "alert",
                        "apns-priority", "10",
                        "apns-expiration", Long.toString(Instant.now().plusSeconds(ttl).getEpochSecond()))) : null;
                return objectMapper.writeValueAsBytes(new FcmEnvelope(
                        new FcmMessage(token, alert, dmData, null, android, apns)));
            }
            if (!request && notification.actorName() != null && notification.body() != null) {
                dmData.put("senderName", notification.actorName());
                dmData.put("preview", notification.body());
            }
            return objectMapper.writeValueAsBytes(new FcmEnvelope(new FcmMessage(token, null, dmData,
                    new FcmWebpush(null, dmWebPushHeaders(notification.referenceId(), notification.dmKind())), null, null)));
        }

        String deepLink = notification.deepLink();
        FcmNotification fcmNotification = new FcmNotification(
                notification.title() != null ? notification.title() : "SadaFM",
                notification.body() != null ? notification.body() : "");

        // FCM data values must be strings; only non-null values are sent.
        Map<String, String> data = new LinkedHashMap<>();
        data.put("notificationId", notification.id().toString());
        data.put("type", notification.type());
        if (notification.referenceId() != null) {
            data.put("referenceId", notification.referenceId().toString());
        }
        if (notification.actorName() != null) {
            data.put("actorName", notification.actorName());
        }
        data.put("url", deepLink);

        FcmMessage message = new FcmMessage(
                token,
                fcmNotification,
                data,
                new FcmWebpush(new FcmOptions(deepLink), null), null, null);
        return objectMapper.writeValueAsBytes(new FcmEnvelope(message));
    }

    @Serdeable.Serializable
    record FcmEnvelope(FcmMessage message) {
    }

    @Serdeable.Serializable
    record FcmMessage(
            String token,
            @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable FcmNotification notification,
            Map<String, String> data,
            @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable FcmWebpush webpush,
            @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable FcmAndroid android,
            @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable FcmApns apns) {
    }

    @Serdeable.Serializable
    record FcmAndroid(String priority, String ttl) {
    }

    @Serdeable.Serializable
    record FcmApns(Map<String, String> headers) {
    }

    @Serdeable.Serializable
    record FcmNotification(String title, String body) {
    }

    @Serdeable.Serializable
    record FcmWebpush(
            @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable FcmOptions fcm_options,
            @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable Map<String, String> headers) {
    }

    static Map<String, String> dmWebPushHeaders(UUID conversationId, DmPushKind kind) {
        byte[] uuid = ByteBuffer.allocate(16).putLong(conversationId.getMostSignificantBits())
                .putLong(conversationId.getLeastSignificantBits()).array();
        String topic = "dm_" + Base64.getUrlEncoder().withoutPadding().encodeToString(uuid);
        return Map.of("Topic", topic, "TTL", Integer.toString(dmTtlSeconds(kind)),
                "Urgency", switch (kind) {
                    case REQUEST -> "low";
                    case MESSAGE -> "normal";
                    case ROOM_INVITE -> "high";
                });
    }

    private static int dmTtlSeconds(DmPushKind kind) {
        return kind == DmPushKind.ROOM_INVITE ? 1800 : 86400;
    }

    @Serdeable.Serializable
    record FcmOptions(String link) {
    }

    @Serdeable.Deserializable
    record FcmErrorEnvelope(@Nullable FcmErrorDetail error) {
    }

    @Serdeable.Deserializable
    record FcmErrorDetail(@Nullable String status) {
    }

    private record PushPayload(UUID id, String type, @Nullable UUID referenceId, @Nullable String actorName,
                               @Nullable String title, @Nullable String body, String deepLink,
                               @Nullable UUID accountId, @Nullable DmPushKind dmKind) {
        static PushPayload from(NotificationResponse notification) {
            return new PushPayload(notification.id(), notification.type().name(), notification.referenceId(),
                    notification.actorName(), notification.title(), notification.body(), deepLinkFor(notification), null, null);
        }
    }

    private static String deepLinkFor(NotificationResponse notification) {
        return switch (notification.type()) {
            // Same rule as the app's resolveNotificationTargetUrl: a new
            // follower deep-links to the people search for that actor.
            case NEW_FOLLOWER -> notification.actorName() != null && !notification.actorName().isBlank()
                    ? "/people?q=" + URLEncoder.encode(notification.actorName(), StandardCharsets.UTF_8)
                    : "/people";
            case HOST_WENT_LIVE, ROOM_DIRECT_INVITE, COMMENT_MENTION, COMMENT_REPLY ->
                    notification.referenceId() != null ? "/room/" + notification.referenceId() : "/rooms";
        };
    }

    @Nullable
    private static String parseProjectId(@Nullable String serviceAccountJson, ObjectMapper objectMapper) {
        if (serviceAccountJson == null || serviceAccountJson.isBlank()) {
            return null;
        }
        try {
            Object decoded = objectMapper.readValue(serviceAccountJson, Map.class);
            Object projectId = decoded instanceof Map<?, ?> map ? map.get("project_id") : null;
            String value = projectId instanceof String s ? s : null;
            return value == null || value.isBlank() ? null : value;
        } catch (IOException e) {
            log.warn("Ignoring invalid FIREBASE_SERVICE_ACCOUNT_JSON: {}", e.getMessage());
            return null;
        }
    }

    @Nullable
    private static AccessTokenProvider tokenProviderFor(@Nullable String serviceAccountJson) {
        if (serviceAccountJson == null || serviceAccountJson.isBlank()) {
            return null;
        }
        try {
            GoogleCredentials credentials = GoogleCredentials
                    .fromStream(new ByteArrayInputStream(serviceAccountJson.getBytes(StandardCharsets.UTF_8)))
                    .createScoped(FCM_SCOPE);
            // getAccessToken() alone returns the cached token without refreshing
            // it, so it is null before the first refresh — refreshIfExpired()
            // is what mints (and later renews) the hourly token.
            return () -> {
                credentials.refreshIfExpired();
                AccessToken token = credentials.getAccessToken();
                return token == null ? null : token.getTokenValue();
            };
        } catch (IOException e) {
            log.warn("Ignoring invalid FIREBASE_SERVICE_ACCOUNT_JSON: {}", e.getMessage());
            return null;
        }
    }

    private static FcmHttpTransport defaultTransport(ObjectMapper objectMapper) {
        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(CONNECT_TIMEOUT)
                .build();
        return (projectId, accessToken, token, body) -> {
            HttpRequest request = HttpRequest.newBuilder(
                            URI.create(FCM_SEND_URL.formatted(projectId)))
                    .timeout(REQUEST_TIMEOUT)
                    .header("Authorization", "Bearer " + accessToken)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return new SendResult(response.statusCode(), parseErrorStatus(response.body(), objectMapper));
        };
    }

    /** Extracts the FCM error {@code status} (e.g. {@code NOT_FOUND}, {@code UNREGISTERED}) from an error body. */
    @Nullable
    static String parseErrorStatus(@Nullable String responseBody) {
        return parseErrorStatus(responseBody, ObjectMapper.getDefault());
    }

    @Nullable
    private static String parseErrorStatus(@Nullable String responseBody, ObjectMapper mapper) {
        if (responseBody == null || responseBody.isBlank()) {
            return null;
        }
        try {
            FcmErrorEnvelope decoded = mapper.readValue(responseBody, FcmErrorEnvelope.class);
            String value = decoded != null && decoded.error() != null ? decoded.error().status() : null;
            return value == null || value.isBlank() ? null : value;
        } catch (IOException e) {
            return null;
        }
    }
}
