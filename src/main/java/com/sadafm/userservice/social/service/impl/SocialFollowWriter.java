package com.sadafm.userservice.social.service.impl;

import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.social.repository.SocialGraphStore;
import com.sadafm.userservice.social.service.SocialPairGuard;
import io.micronaut.transaction.annotation.Transactional;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
class SocialFollowWriter {
    private final SocialPairGuard pairGuard;
    private final SocialGraphStore graph;

    @Transactional
    boolean follow(UUID followerId, UUID targetId, Instant at) {
        pairGuard.lockWithinTransaction(followerId, targetId);
        if (graph.blockedBetween(followerId, targetId)) {
            throw ProblemType.FOLLOW_NOT_ALLOWED.because("You cannot follow this user");
        }
        return graph.persistFollow(followerId, targetId, at);
    }
}
