package com.sadafm.userservice.shared.observability;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class BusinessMetricsTest {

    @Test
    void countersArePreRegisteredAndBounded() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        BusinessMetrics metrics = new BusinessMetrics(registry);

        // 2 follows + 5 notification types + 5 FCM reasons + 5 DPoP reasons + 1 profile.
        assertEquals(18, registry.getMeters().size());

        metrics.follow();
        metrics.unfollow();
        metrics.profileCreated();
        metrics.notificationsSent("NEW_FOLLOWER", 3);
        metrics.notificationsSent("NOT_A_TYPE", 10);
        metrics.fcmFailure("unregistered");
        metrics.fcmFailure("something-new");
        metrics.dpopRejection("htu");
        metrics.dpopRejection("something-new");

        assertEquals(1.0, registry.get("sadafm.follows").tag("action", "follow").counter().count());
        assertEquals(1.0, registry.get("sadafm.follows").tag("action", "unfollow").counter().count());
        assertEquals(1.0, registry.get("sadafm.profiles.created").counter().count());
        assertEquals(3.0, registry.get("sadafm.notifications.sent").tag("type", "new_follower").counter().count());
        assertEquals(1.0, registry.get("sadafm.fcm.failures").tag("reason", "unregistered").counter().count());
        assertEquals(1.0, registry.get("sadafm.fcm.failures").tag("reason", "transport").counter().count());
        assertEquals(1.0, registry.get("sadafm.dpop.rejections").tag("reason", "htu").counter().count());
        assertEquals(1.0, registry.get("sadafm.dpop.rejections").tag("reason", "other").counter().count());
        // Unknown values never mint new series.
        assertEquals(18, registry.getMeters().size());
        assertNotNull(registry.find("sadafm.dpop.rejections").tag("reason", "expired").counter());
    }
}
