package com.sadafm.userservice.notification.liveactivity;

import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.assertEquals;

class LiveActivityEndPayloadTest {
    @Test
    void terminalMessageContainsOnlyEndedState() {
        Instant now = Instant.ofEpochSecond(1_800_000_000L);
        assertEquals(Map.of("message", Map.of(
                "token", "test-device", "apns", Map.of(
                "live_activity_token", "test-activity",
                "headers", Map.of("apns-priority", "10", "apns-expiration", "1800000120"),
                "payload", Map.of("aps", Map.of(
                "timestamp", 1_800_000_000L, "dismissal-date", 1_800_000_000L,
                "event", "end", "content-state", Map.of("phase", "ended")))))),
                LiveActivityEndPayload.message("test-device", "test-activity", now));
    }
}
