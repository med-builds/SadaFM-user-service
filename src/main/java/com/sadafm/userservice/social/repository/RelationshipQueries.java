package com.sadafm.userservice.social.repository;

import com.sadafm.userservice.social.service.SocialRelationships;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.util.Collection;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Singleton
@RequiredArgsConstructor
class RelationshipQueries implements SocialRelationships {
    private final FollowRepository follows;
    private final BlockRepository blocks;

    public List<UUID> findNeighbours(UUID userId) {
        return follows.findNeighbours(userId);
    }

    public boolean existsFollow(UUID followerId, UUID targetId) {
        return follows.existsFollow(followerId, targetId);
    }

    public boolean followsBoth(UUID firstUserId, UUID secondUserId) {
        return follows.followsBoth(firstUserId, secondUserId);
    }

    public boolean blockedBetween(UUID firstUserId, UUID secondUserId) {
        return blocks.existsBetween(firstUserId, secondUserId);
    }

    public List<UUID> findBlockedBetween(UUID userId, Collection<UUID> candidates) {
        return blocks.findBlockedBetween(userId, candidates);
    }

    public List<UUID> findMutedLiveFollowers(UUID hostId, Collection<UUID> followerIds) {
        if (followerIds == null || followerIds.isEmpty()) {
            return List.of();
        }
        String pgArray = followerIds.stream().map(UUID::toString).collect(Collectors.joining(",", "{", "}"));
        return follows.findMutedFollowerIds(hostId, pgArray);
    }
}
