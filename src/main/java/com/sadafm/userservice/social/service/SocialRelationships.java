package com.sadafm.userservice.social.service;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

public interface SocialRelationships {
    List<UUID> findNeighbours(UUID userId);
    boolean existsFollow(UUID followerId, UUID targetId);
    boolean followsBoth(UUID firstUserId, UUID secondUserId);
    boolean blockedBetween(UUID firstUserId, UUID secondUserId);
    List<UUID> findBlockedBetween(UUID userId, Collection<UUID> candidates);
    List<UUID> findMutedLiveFollowers(UUID hostId, Collection<UUID> followerIds);
}
