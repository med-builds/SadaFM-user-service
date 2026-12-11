package com.sadafm.userservice.notification.domain;

import io.micronaut.core.annotation.Nullable;

import java.util.UUID;

public final class NotificationDeduplication {
    private NotificationDeduplication() {}

    public static String buildDedupKey(NotificationType type, UUID actorId, @Nullable UUID referenceId, @Nullable UUID singleRecipientId) {
        return switch (type) {
            // Per host, not per room: a host restarting rooms inside the TTL
            // produces one live alert, not one per room.
            case HOST_WENT_LIVE -> "host-live:" + actorId;
            case ROOM_DIRECT_INVITE -> "room-invite:" + referenceId + ":" + singleRecipientId;
            case NEW_FOLLOWER -> "new-follower:" + actorId + ":" + singleRecipientId;
            case COMMENT_MENTION -> "comment-mention:" + actorId + ":" + referenceId + ":" + singleRecipientId;
            case COMMENT_REPLY -> "comment-reply:" + actorId + ":" + referenceId + ":" + singleRecipientId;
        };
    }
}
