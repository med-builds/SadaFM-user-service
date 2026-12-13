package com.sadafm.userservice.shared.redis;

import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisCommandTimeoutException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * What every Redis-backed repository shares: the connection, and the one definition of how a user's keys are named. The
 * {@code {userId}} hash tag puts all of a user's keys in the same cluster slot, which is what lets Lua scripts and multi-key
 * commands touch them together, so it must never be spelled by hand anywhere else.
 */
public abstract class RedisRepository {

    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    protected final StatefulRedisConnection<String, String> connection;
    private final Counter failures;

    protected RedisRepository(StatefulRedisConnection<String, String> connection, MeterRegistry metrics, String repository) {
        this.connection = connection;
        this.failures = Counter.builder("sadafm.redis.failures")
                .tag("repository", repository)
                .register(metrics);
    }

    protected static String userKey(String kind, UUID userId) {
        return "user:" + kind + ":{" + userId + "}";
    }

    /** Waits for commands that were sent without waiting (pipelined); a command that does not answer in time fails the whole call. */
    protected final void await(RedisFuture<?>... futures) {
        try {
            if (!LettuceFutures.awaitAll(TIMEOUT, futures)) {
                throw new RedisCommandTimeoutException("Redis did not answer within " + TIMEOUT);
            }
            for (RedisFuture<?> future : futures) {
                future.toCompletableFuture().join();
            }
        } catch (RuntimeException failure) {
            failures.increment();
            throw failure;
        }
    }

    protected final <T> T redisCall(Supplier<T> command) {
        try {
            return command.get();
        } catch (RuntimeException failure) {
            failures.increment();
            throw failure;
        }
    }

    protected final void redisRun(Runnable command) {
        redisCall(() -> {
            command.run();
            return null;
        });
    }
}
