package com.sadafm.userservice.social.service;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

public interface SocialRelationships {
    List<UUID> findNeighbours(UUID userId);
    boolean existsFollow(UUID followerId, UUID targetId);
    List<UUID> findBlockedBetween(UUID userId, Collection<UUID> candidates);
    /** A current snapshot only; it is not permission to admit a later message. */
    boolean isDirectChatEligible(UUID sender, UUID recipient);
}
