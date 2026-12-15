package com.sadafm.userservice.social.repository;

import com.sadafm.userservice.social.domain.FollowEdge;
import com.sadafm.userservice.social.domain.GraphDirection;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Singleton
@Slf4j
@RequiredArgsConstructor
public class SocialGraphStore {
    private final FollowRepository follows;
    private final BlockRepository blocks;
    private final SocialGraphRedisRepository graph;
    private final MeterRegistry metrics;

    /** Rows read from PostgreSQL per round trip while rebuilding a set. */
    private static final int REBUILD_CHUNK = 1000;
    /** Positions after every real follow: the rebuild reads newest first, from here. */
    private static final Instant END_OF_TIME = Instant.parse("9999-12-31T00:00:00Z");
    private static final UUID MAX_UUID = new UUID(-1L, -1L);

    /**
     * What a profile page needs about one user, read in one round trip.
     *
     * @param followersLoaded  the followers set is in Redis; when false the counts and flags below mean nothing yet
     * @param followingLoaded  the following set is in Redis
     * @param followedByViewer the viewer is among the user's followers
     * @param followsViewer    the viewer is among the people the user follows
     */
    public record Stats(boolean followersLoaded, boolean followingLoaded, long followers, long following,
                        boolean followedByViewer, boolean followsViewer) {

        public boolean loaded() {
            return followersLoaded && followingLoaded;
        }
    }

    /** One page of a set, newest first, with the size of the whole set. {@code loaded} is false when the set is not in Redis. */
    public record Page(boolean loaded, long total, List<UUID> ids) {
    }

    /**
     * Where one user stands in another's set, read together with the set's size.
     *
     * @param loaded whether the set is in Redis; when false the other two mean nothing yet
     * @param member whether the other user is in the set
     * @param size   how many people the set holds
     */
    public record Membership(boolean loaded, boolean member, long size) {
    }

    /** Batch relationship flags between {@code viewerId} and a page of users, read in one pipelined round trip. */
    public record Relationships(boolean followingLoaded, boolean followersLoaded,
                                Set<UUID> followedByViewer, Set<UUID> followsViewer) {

        public boolean loaded() {
            return followingLoaded && followersLoaded;
        }
    }

    public Optional<Boolean> liveNotificationsMuted(UUID followerId, UUID targetId) {
        return follows.liveNotificationsMuted(followerId, targetId);
    }

    public boolean updateLiveNotificationsMuted(UUID followerId, UUID targetId, boolean muted) {
        return follows.updateLiveNotificationsMuted(followerId, targetId, muted) > 0;
    }

    public boolean follow(UUID followerId, UUID targetId) {
        Instant now = Instant.now();
        int inserted = follows.follow(followerId, targetId, now);
        try {
            graph.recordFollow(followerId, targetId, now);
        } catch (RuntimeException e) {
            log.warn("Follow {} -> {} saved, but Redis could not record it: dropping both users' cached graphs", followerId, targetId, e);
            dropCachedGraphs(followerId, targetId);
        }
        return inserted > 0;
    }

    public boolean persistFollow(UUID followerId, UUID targetId, Instant now) {
        return follows.follow(followerId, targetId, now) > 0;
    }

    public void invalidateCommittedFollow(UUID followerId, UUID targetId) {
        // Invalidation cannot resurrect a cached edge if a block commits just after the follow.
        dropCachedGraphs(followerId, targetId);
    }

    public boolean unfollow(UUID followerId, UUID targetId) {
        return follows.unfollow(followerId, targetId) > 0;
    }

    public void block(UUID blockerId, UUID targetId) {
        blocks.block(blockerId, targetId, Instant.now());
        follows.deleteBetween(blockerId, targetId);
    }

    public boolean unblock(UUID blockerId, UUID targetId) {
        return blocks.unblock(blockerId, targetId) > 0;
    }

    public boolean blockedBetween(UUID first, UUID second) {
        return blocks.existsBetween(first, second);
    }

    public List<UUID> blockedIds(UUID blockerId, int limit) {
        return blocks.findBlockedIds(blockerId, limit);
    }

    public Membership followingMembership(UUID followerId, UUID targetId) {
        Membership membership = graph.membership(followerId, GraphDirection.FOLLOWING, targetId);
        recordCacheAccess(membership.loaded());
        return membership;
    }

    public Stats stats(UUID ownerId, UUID viewerId) {
        Stats stats = graph.stats(ownerId, viewerId);
        recordCacheAccess(stats.loaded());
        return stats;
    }

    public Page page(UUID ownerId, GraphDirection direction, long offset, int size) {
        Page page = graph.page(ownerId, direction, offset, size);
        recordCacheAccess(page.loaded());
        return page;
    }

    public Relationships relationships(UUID viewerId, Collection<UUID> ids) {
        Relationships relationships = graph.relationships(viewerId, ids);
        if (!ids.isEmpty()) {
            recordCacheAccess(relationships.loaded());
        }
        return relationships;
    }

    /** Rebuilds the set from PostgreSQL if Redis does not hold it (first read, expiry, eviction, a Redis restart). */
    public void ensureLoaded(UUID ownerId, GraphDirection direction) {
        if (graph.isLoaded(ownerId, direction)) {
            return;
        }
        SocialGraphRedisRepository.Rebuild rebuild = graph.startRebuild(ownerId, direction);
        long startedAt = System.nanoTime();
        long rows = 0;
        String result = "success";
        Instant afterCreatedAt = END_OF_TIME;
        UUID afterId = MAX_UUID;
        try {
            while (true) {
                List<FollowEdge> chunk = direction == GraphDirection.FOLLOWING
                        ? follows.findFollowingAfter(ownerId, afterCreatedAt, afterId, REBUILD_CHUNK)
                        : follows.findFollowersAfter(ownerId, afterCreatedAt, afterId, REBUILD_CHUNK);
                rebuild.add(chunk);
                rows += chunk.size();
                if (chunk.size() < REBUILD_CHUNK) {
                    break;
                }
                FollowEdge last = chunk.getLast();
                afterCreatedAt = last.createdAt();
                afterId = last.userId();
            }
            rebuild.commit();
        } catch (RuntimeException failure) {
            result = "failure";
            throw failure;
        } finally {
            metrics.counter("sadafm.cache.rebuilds", "cache", "graph", "result", result).increment();
            metrics.timer("sadafm.cache.rebuild.duration", "cache", "graph", "result", result)
                    .record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS);
            DistributionSummary.builder("sadafm.cache.rebuild.rows")
                    .tag("cache", "graph")
                    .register(metrics)
                    .record(rows);
        }
    }

    private void recordCacheAccess(boolean loaded) {
        metrics.counter("sadafm.cache.accesses", "cache", "graph", "result", loaded ? "hit" : "miss").increment();
    }

    private void dropCachedGraphs(UUID a, UUID b) {
        try {
            graph.evict(Set.of(a, b));
        } catch (RuntimeException e) {
            log.warn("Could not drop the cached graphs of {} and {}; they stay until they expire", a, b, e);
        }
    }
}
