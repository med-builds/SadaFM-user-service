package com.sadafm.userservice.notification.service;

import io.micronaut.core.annotation.Nullable;
import java.util.UUID;

/** Internal live-room registration and terminal dismissal; not a notification feed. */
public interface RoomLiveActivities {
    void register(UUID owner, UUID room, String activity, String fcmToken, String pushToken);
    void revoke(UUID owner, UUID room, String activity);
    void end(UUID room, @Nullable UUID owner, @Nullable String activity);
}
