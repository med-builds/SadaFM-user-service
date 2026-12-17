package com.sadafm.userservice.preferences.service;

import io.micronaut.core.annotation.Introspected;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface NotificationPreferences {
    enum Kind { HOST_WENT_LIVE, ROOM_DIRECT_INVITE, COMMENT_MENTION, NEW_FOLLOWER, COMMENT_REPLY, PRIVATE_MESSAGE, MESSAGE_REQUEST }

    @Introspected
    record MessageAppearance(boolean previews, boolean sounds) {}

    default MessageAppearance messageAppearance(UUID recipient) {
        return new MessageAppearance(false, false);
    }

    default Optional<MessageAppearance> allowedMessageAppearance(UUID recipient, Kind kind, UUID actorId) {
        return filterAllowedRecipients(List.of(recipient), kind, actorId).isEmpty()
                ? Optional.empty() : Optional.of(messageAppearance(recipient));
    }

    /** Sender permission only, independent of delivery preferences. */
    boolean allowsRoomInvitation(UUID recipientId, UUID actorId, boolean lockPreferences);

    List<UUID> roomInviteCandidates(UUID actorId, UUID roomId, List<UUID> recipients);

    List<UUID> hostLiveRecipients(UUID actorId);

    List<UUID> filterAllowedRecipients(List<UUID> recipients, Kind kind, UUID actorId);
}
