package com.sadafm.userservice.notification.liveactivity;

import java.time.Instant;
import java.util.Map;

/** FCM HTTP v1 ActivityKit END; no alert, no attributes, no identity or microphone claim. */
public final class LiveActivityEndPayload {
    private LiveActivityEndPayload() {}

    public static Map<String, Object> message(String fcmToken, String pushToken, Instant now) {
        long seconds = now.getEpochSecond();
        return Map.of("message", Map.of(
                "token", fcmToken,
                "apns", Map.of(
                        "live_activity_token", pushToken,
                        "headers", Map.of("apns-priority", "10",
                                "apns-expiration", Long.toString(seconds + 120)),
                        "payload", Map.of("aps", Map.of(
                                "timestamp", seconds,
                                "dismissal-date", seconds,
                                "event", "end",
                                "content-state", Map.of("phase", "ended"))))));
    }
}
