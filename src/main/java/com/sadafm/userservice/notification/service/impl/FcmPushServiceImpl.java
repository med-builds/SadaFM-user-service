package com.sadafm.userservice.notification.service.impl;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.sadafm.userservice.notification.config.NotificationProperties;
import com.sadafm.userservice.notification.domain.PushDeviceToken;
import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.shared.realtime.MessagingPushNotice;
import java.util.function.BooleanSupplier;
import com.sadafm.userservice.notification.repository.NotificationStore;
import com.sadafm.userservice.notification.service.PushService;
import com.sadafm.userservice.shared.observability.BusinessMetrics;
import io.micronaut.context.annotation.Value;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.serde.ObjectMapper;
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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
 * <p>Credentials come from the {@code FIREBASE_SERVICE_ACCOUNT_JSON} environment variable (the service-account
 * JSON content, set in the Render dashboard — never committed). The project id is read from the same JSON.
 * Without it, push is silently disabled: notifications still persist and stream over SSE.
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
            @Value("${FIREBASE_SERVICE_ACCOUNT_JSON:}") @Nullable String serviceAccountJson,
            BusinessMetrics metrics) {
        this(store, properties, objectMapper, blockingExecutor, defaultTransport(), metrics,
                parseProjectId(serviceAccountJson, objectMapper), tokenProviderFor(serviceAccountJson));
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

    @Override
    public void sendBatch(Map<UUID, NotificationResponse> notificationsByRecipient) {
        if (notificationsByRecipient.isEmpty() || projectId == null || tokenProvider == null) {
            return;
        }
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
        blockingExecutor.execute(() -> deliverAll(targets, notificationsByRecipient, accessToken));
    }

    private void deliverAll(List<PushDeviceToken> targets, Map<UUID, NotificationResponse> notificationsByRecipient,
                            String accessToken) {
        deliverAll(targets.stream().filter(target -> notificationsByRecipient.containsKey(target.userId())).toList(),
                accessToken, target -> buildFcmMessage(target.token(), notificationsByRecipient.get(target.userId())),
                () -> true);
    }

    @Override
    public void sendMessagingNotice(MessagingPushNotice notice, BooleanSupplier stillEligible) {
        if (projectId == null || tokenProvider == null) return;
        final String accessToken;
        try {
            accessToken = tokenProvider.accessToken();
        } catch (IOException failure) {
            metrics.fcmFailure("auth");
            return;
        }
        if (accessToken == null || accessToken.isBlank()) return;
        var targets = store.findDeviceTokens(Set.of(notice.accountId())).stream()
                .filter(target -> notice.accountId().equals(target.userId())).toList();
        if (targets.isEmpty()) return;
        blockingExecutor.execute(() -> deliverAll(targets, accessToken,
                target -> buildMessagingFcmMessage(target.token(), notice), stillEligible));
    }

    @FunctionalInterface
    private interface BodyFactory {
        byte[] create(PushDeviceToken device) throws IOException;
    }

    private void deliverAll(List<PushDeviceToken> targets, String accessToken, BodyFactory body,
                            BooleanSupplier stillEligible) {
        Set<String> staleTokens = ConcurrentHashMap.newKeySet();
        CompletableFuture<?>[] futures = targets.stream()
                .map(deviceToken -> CompletableFuture.runAsync(
                        () -> deliverSingle(deviceToken, body, stillEligible, staleTokens, accessToken),
                        blockingExecutor))
                .toArray(CompletableFuture[]::new);
        if (futures.length > 0) {
            CompletableFuture.allOf(futures).join();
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

    private void deliverSingle(PushDeviceToken deviceToken, BodyFactory payload, BooleanSupplier stillEligible,
                               Set<String> staleTokens, String accessToken) {
        boolean acquired = false;
        try {
            concurrencyLimiter.acquire();
            acquired = true;

            if (!stillEligible.getAsBoolean()) return;
            byte[] body = payload.create(deviceToken);
            SendResult result = transport.send(projectId, accessToken, deviceToken.token(), body);
            if (result.status() == 404 || "UNREGISTERED".equals(result.errorStatus())) {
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
            if (acquired) {
                concurrencyLimiter.release();
            }
        }
    }

    byte[] buildFcmMessage(String token, NotificationResponse notification) throws IOException {
        String deepLink = deepLinkFor(notification);

        Map<String, Object> message = new LinkedHashMap<>();
        message.put("token", token);

        Map<String, Object> notificationBody = new LinkedHashMap<>();
        notificationBody.put("title", notification.title() != null ? notification.title() : "SadaFM");
        notificationBody.put("body", notification.body() != null ? notification.body() : "");
        message.put("notification", notificationBody);

        // FCM data values must be strings; only non-null values are sent.
        Map<String, String> data = new LinkedHashMap<>();
        data.put("notificationId", notification.id().toString());
        data.put("type", notification.type().name());
        if (notification.referenceId() != null) {
            data.put("referenceId", notification.referenceId().toString());
        }
        if (notification.actorName() != null) {
            data.put("actorName", notification.actorName());
        }
        data.put("url", deepLink);
        message.put("data", data);

        message.put("webpush", Map.of("fcm_options", Map.of("link", deepLink)));

        return objectMapper.writeValueAsBytes(Map.of("message", message));
    }

    byte[] buildMessagingFcmMessage(String token, MessagingPushNotice notice) throws IOException {
        var data = Map.of("type", "MESSAGING_NOTICE", "eventId", notice.eventId().toString(),
                "accountId", notice.accountId().toString(), "conversationId", notice.conversationId().toString(),
                "kind", notice.kind().name());
        // Data-only: the account-aware worker validates its local session before displaying a generic cue.
        return objectMapper.writeValueAsBytes(Map.of("message", Map.of(
                "token", token, "data", data, "webpush", Map.of("headers", Map.of("TTL", "60")),
                "android", Map.of("ttl", "60s"))));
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
            // Micronaut Serde's ObjectMapper has no readTree(); decode to a Map instead.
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

    private static FcmHttpTransport defaultTransport() {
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
            return new SendResult(response.statusCode(), parseErrorStatus(response.body()));
        };
    }

    /** Extracts the FCM error {@code status} (e.g. {@code NOT_FOUND}, {@code UNREGISTERED}) from an error body. */
    @Nullable
    static String parseErrorStatus(@Nullable String responseBody) {
        if (responseBody == null || responseBody.isBlank()) {
            return null;
        }
        try {
            // Micronaut Serde's ObjectMapper has no readTree(); decode to a Map instead.
            Object decoded = ObjectMapper.getDefault().readValue(responseBody, Map.class);
            Object error = decoded instanceof Map<?, ?> map ? map.get("error") : null;
            Object status = error instanceof Map<?, ?> errorMap ? errorMap.get("status") : null;
            String value = status instanceof String s ? s : null;
            return value == null || value.isBlank() ? null : value;
        } catch (IOException e) {
            return null;
        }
    }
}
