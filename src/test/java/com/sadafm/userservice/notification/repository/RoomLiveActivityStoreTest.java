package com.sadafm.userservice.notification.repository;

import com.sadafm.userservice.notification.liveactivity.RoomLiveActivityStore;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.http.exceptions.HttpStatusException;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class RoomLiveActivityStoreTest extends ApiTestBase {
    @Inject RoomLiveActivityStore store;
    @Inject PushDeviceTokenRepository devices;

    @Override public Map<String, String> getProperties() {
        var props = new HashMap<>(super.getProperties());
        props.put("notifications.internal-secret", "test-secret");
        return props;
    }

    @Test
    void registrationRequiresExactOwnerAndNeverResurrectsRevokedActivity() {
        register("owner");
        register("stranger");
        String fcm = "test_device_owner";
        UUID room = UUID.randomUUID();
        devices.upsert(UUID.randomUUID(), id("owner"), fcm, "ios", Instant.now());
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpStatusException.class,
                () -> store.register(id("stranger"), room, "a".repeat(32), fcm, "b".repeat(64))).getStatus());
        store.revoke(id("owner"), room, "a".repeat(32));
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpStatusException.class,
                () -> store.register(id("owner"), room, "a".repeat(32), fcm, "b".repeat(64))).getStatus());
        store.requestEnd(room, id("owner"), null);
        assertEquals(HttpStatus.FORBIDDEN, assertThrows(HttpStatusException.class,
                () -> store.register(id("owner"), room, "c".repeat(32), fcm, "d".repeat(64))).getStatus());
    }

    @Test
    void internalTerminalRouteRequiresSecretEvenWhenRoomHasNoActivities() {
        var body = Map.of("roomId", UUID.randomUUID().toString());
        String path = "/api/v1/notifications/internal/room-live-activities/end";
        assertEquals(HttpStatus.UNAUTHORIZED, assertThrows(HttpClientResponseException.class,
                () -> http.exchange(HttpRequest.POST(path, body))).getStatus());
        assertEquals(HttpStatus.NO_CONTENT, http.exchange(HttpRequest.POST(path, body)
                .header("X-Internal-Service-Secret", "test-secret")).getStatus());
    }
}
