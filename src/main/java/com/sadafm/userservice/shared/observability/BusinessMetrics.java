package com.sadafm.userservice.shared.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.inject.Singleton;

import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The bounded business counters, in one place so tag cardinality is auditable.
 *
 * <p>Every counter is pre-registered with a fixed tag value set, so the series exist
 * (at zero) before the first event and no caller can mint a new series with a user
 * id, room id, language, or any other unbounded value: unknown values fold into the
 * existing {@code other} series where one exists, and are dropped where it does not.
 * Total series: 2 follows + 5 notification types + 5 FCM failure reasons
 * + 5 DPoP rejection reasons + 1 profile-created = 18.
 *
 * <p>Names follow the existing {@code sadafm.cache.*} convention; the OTLP registry
 * exports them to Grafana Cloud alongside the JVM/HTTP meters.
 */
@Singleton
public class BusinessMetrics {

    private final Counter follows;
    private final Counter unfollows;
    private final Counter profilesCreated;
    private final Map<String, Counter> notificationsSent;
    private final Map<String, Counter> fcmFailures;
    private final Map<String, Counter> dpopRejections;

    public BusinessMetrics(MeterRegistry registry) {
        this.follows = registry.counter("sadafm.follows", "action", "follow");
        this.unfollows = registry.counter("sadafm.follows", "action", "unfollow");
        this.profilesCreated = registry.counter("sadafm.profiles.created");
        // NotificationType values, duplicated as strings: shared code may not depend
        // on the notification feature (ArchitectureTest), and the fixed list is the
        // cardinality guard. A new NotificationType must be added here to be counted.
        this.notificationsSent = counters(registry, "sadafm.notifications.sent", "type",
                "host_went_live", "room_direct_invite", "comment_mention", "comment_reply", "new_follower");
        this.fcmFailures = counters(registry, "sadafm.fcm.failures", "reason",
                "auth", "unregistered", "http_4xx", "http_5xx", "transport");
        this.dpopRejections = counters(registry, "sadafm.dpop.rejections", "reason",
                "htu", "ath", "jti", "expired", "other");
    }

    private static Map<String, Counter> counters(MeterRegistry registry, String name, String tag, String... values) {
        return Stream.of(values).collect(Collectors.toUnmodifiableMap(
                Function.identity(),
                value -> registry.counter(name, tag, value)));
    }

    /** A follow row was actually created (repeat follows do not reach this). */
    public void follow() {
        follows.increment();
    }

    /** A follow row was actually removed by an explicit unfollow (blocks do not count). */
    public void unfollow() {
        unfollows.increment();
    }

    /** First profile creation: the signup-completion signal this service can see. */
    public void profileCreated() {
        profilesCreated.increment();
    }

    /** Notification rows persisted for {@code type} (a NotificationType name). */
    public void notificationsSent(String type, int count) {
        if (count <= 0 || type == null) {
            return;
        }
        Counter counter = notificationsSent.get(type.toLowerCase(Locale.ROOT));
        if (counter != null) {
            counter.increment(count);
        }
    }

    /** One FCM delivery failure; {@code reason} folds to {@code transport} if unknown. */
    public void fcmFailure(String reason) {
        fcmFailures.getOrDefault(reason, fcmFailures.get("transport")).increment();
    }

    /** One DPoP proof rejection; {@code reason} folds to {@code other} if unknown. */
    public void dpopRejection(String reason) {
        dpopRejections.getOrDefault(reason, dpopRejections.get("other")).increment();
    }
}
