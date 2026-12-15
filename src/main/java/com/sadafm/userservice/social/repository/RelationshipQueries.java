package com.sadafm.userservice.social.repository;

import com.sadafm.userservice.social.service.SocialRelationships;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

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
}
