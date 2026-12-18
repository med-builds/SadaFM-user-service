package com.sadafm.userservice.notification.repository;

import java.util.Collection;
import java.util.Set;
import java.util.UUID;

public abstract class TestNotificationStore extends NotificationStore {
    protected TestNotificationStore() {
        super(null, null, null);
    }

    @Override
    public int pruneExcessDeviceTokens(UUID userId, int maxTokens) {
        return 0;
    }

    @Override
    public Set<UUID> findClaimedRoomInviteRecipients(UUID roomId, Collection<UUID> recipients) {
        return Set.of();
    }
}
