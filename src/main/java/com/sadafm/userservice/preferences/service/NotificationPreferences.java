package com.sadafm.userservice.preferences.service;

import java.util.List;
import java.util.UUID;

public interface NotificationPreferences {
    enum Kind { HOST_WENT_LIVE, ROOM_DIRECT_INVITE, COMMENT_MENTION, NEW_FOLLOWER, COMMENT_REPLY }

    /** Sender permission only, independent of delivery preferences. */
    boolean allowsRoomInvitation(UUID recipientId, UUID actorId, boolean lockPreferences);

    List<UUID> roomInviteCandidates(UUID actorId, UUID roomId, List<UUID> recipients);

    List<UUID> hostLiveRecipients(UUID actorId);

    List<UUID> filterAllowedRecipients(List<UUID> recipients, Kind kind, UUID actorId);
}
