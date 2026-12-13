package com.sadafm.userservice;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.sadafm.userservice.notification.domain.NotificationDeduplication;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.repository.NotificationStore;
import com.sadafm.userservice.notification.service.NotificationService;
import com.sadafm.userservice.support.ApiTestBase;
import com.sadafm.userservice.support.RedisCommandRecorder;
import com.sadafm.userservice.support.RedisCommandRecorder.Trace;
import io.micronaut.http.HttpRequest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Guards the optimizations on the hot paths by counting what a request really asks Redis, so a regression (a lookup per user, a check
 * that waits for the one before it) fails a test instead of showing up as latency under load. Round trips are what cost time over a
 * network; commands sent together share one.
 */
class PerformanceBudgetTest extends ApiTestBase {

    @Inject
    RedisCommandRecorder redisCommands;

    @Inject
    NotificationService notifications;

    @Inject
    NotificationStore notificationStore;

    private List<String> names(int count) {
        return IntStream.range(0, count).mapToObj(i -> "user" + i).toList();
    }

    private Trace batch(List<String> names) {
        List<UUID> ids = names.stream().map(ApiTestBase::id).toList();
        return redisCommands.during(() -> http.retrieve(
                withDpop(HttpRequest.POST("/api/v1/users/batch", Map.of("ids", ids)), "user0"), MAP_LIST));
    }

    @Test
    void aWholeRoomIsTwoRoundTripsWhenWarm_andFourAtMostWhenCold() {
        List<String> room = names(50);
        room.forEach(this::register);

        // Two round trips now, not one: DPoP verification claims the proof's jti in Redis before the controller runs, so every
        // authenticated request costs one SET of its own. The reads are still one pipelined round trip.
        Trace warm = batch(room);
        assertEquals(2, warm.roundTrips(), "the DPoP replay claim, then all 50 profiles read together");
        assertEquals(50, warm.count("HGETALL"));
        assertEquals(1, warm.count("SET"), "the DPoP replay claim");
        assertEquals(51, warm.commands().size(), "the reads plus the DPoP replay claim");

        redis.sync().flushall();
        Trace cold = batch(room);
        assertEquals(50, cold.count("HGETALL"));
        assertEquals(50, cold.count("EVALSHA"), "each missing profile is stored by digest, not by sending the script 50 times");
        assertEquals(0, cold.count("EVAL"));
        assertEquals(1, cold.count("SET"), "the DPoP replay claim");
        assertTrue(cold.roundTrips() <= 4, "claim, read, load the script once, store everything together: " + cold);
        assertEquals(2, batch(room).roundTrips(), "and the next room view is warm again");
    }

    @Test
    void warmRoomLookupsStayAvailableUnderConcurrentRequests() throws Exception {
        List<String> room = names(50);
        room.forEach(this::register);
        batch(room);

        int concurrency = 20;
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<UUID> ids = room.stream().map(ApiTestBase::id).toList();
        Map<String, Object> body = Map.of("ids", ids);
        List<Long> elapsedNanos = new java.util.concurrent.CopyOnWriteArrayList<>();

        try (var executor = Executors.newFixedThreadPool(concurrency)) {
            List<? extends java.util.concurrent.Future<?>> requests = IntStream.range(0, concurrency)
                    .mapToObj(_ -> executor.submit(() -> {
                        var request = withDpop(HttpRequest.POST("/api/v1/users/batch", body), "user0");
                        ready.countDown();
                        if (!start.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Concurrent request start timed out");
                        }
                        long started = System.nanoTime();
                        List<Map<String, Object>> result = http.retrieve(request, MAP_LIST);
                        elapsedNanos.add(System.nanoTime() - started);
                        assertEquals(50, result.size());
                        return null;
                    }))
                    .toList();

            assertTrue(ready.await(5, TimeUnit.SECONDS), "all requests are ready before they start");
            start.countDown();
            for (java.util.concurrent.Future<?> request : requests) {
                request.get(30, TimeUnit.SECONDS);
            }
        }

        List<Long> sorted = elapsedNanos.stream().sorted().toList();
        long p95Millis = TimeUnit.NANOSECONDS.toMillis(sorted.get((int) Math.ceil(sorted.size() * 0.95) - 1));
        LoggerFactory.getLogger(PerformanceBudgetTest.class)
                .info("Warm room lookup smoke test: {} concurrent requests, p95 {} ms", concurrency, p95Millis);
    }

    @Test
    void storingProfilesSurvivesRedisForgettingItsScripts() {
        List<String> room = names(10);
        room.forEach(this::register);
        redis.sync().flushall();
        batch(room);                       // loads the script and stores everyone
        redis.sync().flushall();
        redis.sync().scriptFlush();        // as after a Redis restart or failover

        batch(room);

        assertEquals("user3", redis.sync().hget("user:profile:{" + id("user3") + "}", "displayName"), "stored the slow way instead of failing");
        assertEquals(2, batch(room).roundTrips(), "the DPoP replay claim, then the warm read");
    }

    @Test
    void aFollowRepeatedIsTwoRoundTripsAndNeverTouchesTheDatabaseOrTheProfiles() {
        notificationStore.clearDedup(NotificationDeduplication.buildDedupKey(
                NotificationType.NEW_FOLLOWER, id("alice"), id("alice"), id("bob")));
        notifications.clearNotifications(id("bob"), "all");
        register("alice");
        register("bob");
        follow("alice", "bob");
        await("new follower notification", 3000, () -> notifications.unreadCount(id("bob")) == 1);

        Trace repeat = redisCommands.during(() -> follow("alice", "bob"));

        // Plus the DPoP replay claim, which runs before the controller and so comes first.
        assertEquals(List.of("SET", "ZCARD", "ZSCORE"), repeat.commands().stream().sorted().toList(), "the DPoP claim, where alice stands, and nothing else");
        assertEquals(2, repeat.roundTrips());
    }

    @Test
    void aProfilePageIsTwoRoundTripsWhenItsSetsAreCached() {
        register("alice");
        register("bob");
        follow("alice", "bob");
        social("alice", "bob");   // loads bob's sets

        Trace stats = redisCommands.during(() -> social("alice", "bob"));

        assertEquals(2, stats.roundTrips(), "the DPoP replay claim, then both counts and both relationship flags read together");
        assertEquals(List.of("SET", "ZCARD", "ZCARD", "ZSCORE", "ZSCORE"), stats.commands().stream().sorted().toList());
    }

    @Test
    void aFollowerListIsThreeRoundTripsWhateverItsSize() {
        register("star");
        for (int i = 0; i < 12; i++) {
            register("fan" + i);
            follow("fan" + i, "star");
        }
        get(userPath("star", "/followers?size=10"), "fan0");   // warm

        Trace page = redisCommands.during(() -> get(userPath("star", "/followers?size=10"), "fan0"));

        assertEquals(4, page.roundTrips(), "the DPoP claim, then the set page, profile batch, and viewer relationship state");
        assertEquals(1, page.count("ZREVRANGE"));
        assertEquals(10, page.count("HGETALL"), "one per person on the page, pipelined");
    }

    @Test
    void aNewFollowIsFourRoundTripsWhenTheSetsAreCached() {
        register("alice");
        register("bob");
        social("alice", "alice");   // alice's sets are cached
        social("alice", "bob");     // and bob's

        Trace trace = redisCommands.during(() -> follow("alice", "bob"));

        assertEquals(4, trace.roundTrips(), "the DPoP claim, where alice stands, then both profiles, then both sets updated together: " + trace);
        assertEquals(2, trace.count("EVAL"), "both sets are updated");
        assertEquals(2, trace.count("HGETALL"), "both profiles in one read");
        assertEquals(List.of("ZSCORE", "ZCARD", "SET"), trace.commands().subList(0, 3).stream().sorted(java.util.Comparator.reverseOrder()).toList());
    }

    @Test
    void typeaheadUsesOneSqlStatementEvenWhenItNeedsDisplayNameMatches() {
        register("viewer");
        register("sam");
        register("zed");
        patch("/api/v1/users/me", "zed", Map.of("displayName", "Sarah"));

        var queries = (Logger) LoggerFactory.getLogger("io.micronaut.data.query");
        Level previousLevel = queries.getLevel();
        var statements = new AtomicInteger();
        var counter = new AppenderBase<ILoggingEvent>() {
            @Override
            protected void append(ILoggingEvent event) {
                statements.incrementAndGet();
            }
        };
        counter.setContext(queries.getLoggerContext());
        counter.start();
        queries.addAppender(counter);
        queries.setLevel(Level.DEBUG);
        try {
            var matches = getList("/api/v1/users/search?q=sa&size=3", "viewer");
            assertEquals(List.of("sam", "zed"), matches.stream().map(user -> user.get("username")).toList());
            assertEquals(1, statements.get());
        } finally {
            queries.setLevel(previousLevel);
            queries.detachAppender(counter);
            counter.stop();
        }
    }

    @Test
    void exploreLoadsAWholePageAndItsLanguagesInTwoSqlStatements() {
        names(12).forEach(this::register);

        var queries = (Logger) LoggerFactory.getLogger("io.micronaut.data.query");
        Level previousLevel = queries.getLevel();
        var statements = new AtomicInteger();
        var counter = new AppenderBase<ILoggingEvent>() {
            @Override
            protected void append(ILoggingEvent event) {
                statements.incrementAndGet();
            }
        };
        counter.setContext(queries.getLoggerContext());
        counter.start();
        queries.addAppender(counter);
        queries.setLevel(Level.DEBUG);
        try {
            Map<String, Object> page = get("/api/v1/users/explore?size=10", "user0");
            assertEquals(10, ((List<?>) page.get("content")).size());
            assertEquals(2, statements.get(), "one bounded discovery query and one language-matrix query, regardless of page size");
        } finally {
            queries.setLevel(previousLevel);
            queries.detachAppender(counter);
            counter.stop();
        }
    }
}
