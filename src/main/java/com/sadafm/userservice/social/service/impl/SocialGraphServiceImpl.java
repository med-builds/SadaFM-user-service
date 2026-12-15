package com.sadafm.userservice.social.service.impl;

import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.config.UserConstants;
import com.sadafm.userservice.shared.config.UserProperties;
import com.sadafm.userservice.shared.observability.BusinessMetrics;
import com.sadafm.userservice.shared.realtime.SocialRestrictionChanged;
import com.sadafm.userservice.social.domain.GraphDirection;
import com.sadafm.userservice.social.dto.ConnectionUserResponse;
import com.sadafm.userservice.social.dto.FollowListResponse;
import com.sadafm.userservice.social.dto.SocialStatsResponse;
import com.sadafm.userservice.social.event.FollowGraphInvalidated;
import com.sadafm.userservice.social.event.FollowRemovedEvent;
import com.sadafm.userservice.social.event.NewFollowerEvent;
import com.sadafm.userservice.social.repository.SocialGraphStore;
import com.sadafm.userservice.social.service.SocialGraphService;
import com.sadafm.userservice.social.service.SocialPairGuard;
import io.micronaut.context.event.ApplicationEventPublisher;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * PostgreSQL owns follows and blocks. A follow invalidates the Redis views after commit, so
 * a block committing between the database and cache work cannot resurrect an edge.
 */
@Singleton
@RequiredArgsConstructor
class SocialGraphServiceImpl implements SocialGraphService {

    private final ProfileDirectory userService;
    private final SocialGraphStore graph;
    private final SocialPairGuard pairGuard;
    private final Optional<SocialFollowWriter> followWriter;
    private final ApplicationEventPublisher<SocialRestrictionChanged> restrictions;
    private final ApplicationEventPublisher<FollowRemovedEvent> removedFollows;
    private final ApplicationEventPublisher<FollowGraphInvalidated> invalidated;
    private final ApplicationEventPublisher<NewFollowerEvent> newFollowers;
    private final UserProperties properties;
    private final BusinessMetrics metrics;

    @Override
    public boolean liveNotificationsMuted(UUID followerId, UUID targetId) {
        return graph.liveNotificationsMuted(followerId, targetId)
                .orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("You do not follow this user"));
    }

    @Override
    public void updateLiveNotificationsMuted(UUID followerId, UUID targetId, boolean muted) {
        if (!graph.updateLiveNotificationsMuted(followerId, targetId, muted)) {
            throw ProblemType.USER_NOT_FOUND.because("You do not follow this user");
        }
    }

    @Override
    public void follow(UUID followerId, UUID targetId) {
        if (followerId.equals(targetId)) {
            throw ProblemType.CANNOT_FOLLOW_SELF.because("You cannot follow yourself");
        }
        // The common repeat (a double tap, a retry) is this one read and nothing else. A block removes the follow, so a set that holds it
        // proves no block exists, and the follow could not have been made without both users.
        SocialGraphStore.Membership following = graph.followingMembership(followerId, targetId);
        if (following.member()) {
            return;
        }
        boolean active = requireBoth(followerId, targetId);
        if (!active) {
            throw ProblemType.USER_NOT_FOUND.because("User " + targetId + " does not exist");
        }
        if (graph.blockedBetween(followerId, targetId)) {
            throw ProblemType.FOLLOW_NOT_ALLOWED.because("You cannot follow this user");
        }

        if (!following.loaded()) {
            graph.ensureLoaded(followerId, GraphDirection.FOLLOWING);
            following = graph.followingMembership(followerId, targetId);
            if (following.member()) {
                return;   // the set was cold, so only now can it say the follow already exists
            }
        }
        if (following.size() >= properties.maxFollowing()) {
            throw ProblemType.FOLLOW_LIMIT_REACHED.because("You can follow at most " + properties.maxFollowing() + " accounts");
        }

        Instant createdAt = Instant.now();
        boolean created = followWriter.map(writer -> writer.follow(followerId, targetId, createdAt))
                .orElseGet(() -> graph.follow(followerId, targetId));
        if (created) {
            if (followWriter.isPresent()) graph.invalidateCommittedFollow(followerId, targetId);
            metrics.follow();
            newFollowers.publishEvent(new NewFollowerEvent(followerId, targetId));
        }
    }

    @Override
    @Transactional
    public void unfollow(UUID followerId, UUID targetId) {
        if (followWriter.isPresent()) {
            if (followerId.equals(targetId) || userService.activeStatusesFromDatabase(List.of(followerId, targetId)).size() != 2) {
                return;
            }
            pairGuard.lockWithinTransaction(followerId, targetId);
        }
        if (graph.unfollow(followerId, targetId)) {
            metrics.unfollow();
            removedFollows.publishEvent(new FollowRemovedEvent(followerId, targetId));
            invalidated.publishEvent(new FollowGraphInvalidated(Set.of(followerId, targetId)));
        }
    }

    @Override
    public FollowListResponse followers(UUID viewerId, UUID userId, int page, int size) {
        return list(viewerId, userId, GraphDirection.FOLLOWERS, page, size);
    }

    @Override
    public FollowListResponse following(UUID viewerId, UUID userId, int page, int size) {
        return list(viewerId, userId, GraphDirection.FOLLOWING, page, size);
    }

    @Override
    public SocialStatsResponse stats(UUID viewerId, UUID userId) {
        // One round trip answers everything for a user whose sets are cached. A loaded set also proves the user exists (sets are only
        // built for users that do), so the existence check and the rebuild wait for the cold read.
        SocialGraphStore.Stats stats = graph.stats(userId, viewerId);
        if (!stats.loaded()) {
            userService.requireProfile(userId);
            graph.ensureLoaded(userId, GraphDirection.FOLLOWERS);
            graph.ensureLoaded(userId, GraphDirection.FOLLOWING);
            stats = graph.stats(userId, viewerId);
        }
        boolean self = viewerId.equals(userId);
        return new SocialStatsResponse(stats.followers(), stats.following(), !self && stats.followedByViewer(), !self && stats.followsViewer());
    }

    @Override
    @Transactional
    public void block(UUID blockerId, UUID targetId) {
        if (blockerId.equals(targetId)) {
            throw ProblemType.CANNOT_BLOCK_SELF.because("You cannot block yourself");
        }
        requireBoth(blockerId, targetId);
        pairGuard.lockWithinTransaction(blockerId, targetId);
        graph.block(blockerId, targetId);
        restrictions.publishEvent(new SocialRestrictionChanged(blockerId, targetId));
        removedFollows.publishEvent(new FollowRemovedEvent(blockerId, targetId));
        removedFollows.publishEvent(new FollowRemovedEvent(targetId, blockerId));
        invalidated.publishEvent(new FollowGraphInvalidated(Set.of(blockerId, targetId)));
    }

    @Override
    @Transactional
    public void unblock(UUID blockerId, UUID targetId) {
        if (followWriter.isPresent()) {
            if (blockerId.equals(targetId) || userService.activeStatusesFromDatabase(List.of(blockerId, targetId)).size() != 2) {
                return;
            }
            pairGuard.lockWithinTransaction(blockerId, targetId);
        }
        if (graph.unblock(blockerId, targetId)) {
            restrictions.publishEvent(new SocialRestrictionChanged(blockerId, targetId));
        }
    }

    @Override
    public List<UserSummaryResponse> blockedUsers(UUID blockerId) {
        return userService.getSummaries(graph.blockedIds(blockerId, UserConstants.MAX_BLOCKS_LISTED));
    }

    private FollowListResponse list(UUID viewerId, UUID userId, GraphDirection direction, int page, int size) {
        SocialGraphStore.Page found = graph.page(userId, direction, (long) page * size, size);
        if (!found.loaded()) {
            userService.requireProfile(userId);
            graph.ensureLoaded(userId, direction);
            found = graph.page(userId, direction, (long) page * size, size);
        }
        if (found.ids().isEmpty()) {
            return new FollowListResponse(List.of(), page, size, found.total());
        }
        List<UserSummaryResponse> summaries = userService.getSummaries(found.ids());
        SocialGraphStore.Relationships rels = graph.relationships(viewerId, found.ids());
        if (!rels.loaded()) {
            if (!rels.followingLoaded()) {
                graph.ensureLoaded(viewerId, GraphDirection.FOLLOWING);
            }
            if (!rels.followersLoaded()) {
                graph.ensureLoaded(viewerId, GraphDirection.FOLLOWERS);
            }
            rels = graph.relationships(viewerId, found.ids());
        }
        SocialGraphStore.Relationships resolvedRels = rels;
        List<ConnectionUserResponse> content = summaries.stream()
                .map(user -> new ConnectionUserResponse(
                        user.id(),
                        user.username(),
                        user.displayName(),
                        user.avatarUrl(),
                        user.countryCode(),
                        user.nativeLanguage(),
                        !viewerId.equals(user.id()) && resolvedRels.followedByViewer().contains(user.id()),
                        !viewerId.equals(user.id()) && resolvedRels.followsViewer().contains(user.id())))
                .toList();
        return new FollowListResponse(content, page, size, found.total());
    }

    /** Both users in one cache read (and one query for any the cache lacks); a missing one is the usual 404. */
    private boolean requireBoth(UUID callerId, UUID otherId) {
        Map<UUID, Boolean> found = userService.activeStatuses(List.of(callerId, otherId));
        if (!found.containsKey(callerId)) {
            throw ProblemType.USER_NOT_FOUND.because("You have no profile yet: create it first");
        }
        if (!found.containsKey(otherId)) {
            throw ProblemType.USER_NOT_FOUND.because("User " + otherId + " does not exist");
        }
        return found.get(otherId);
    }
}
