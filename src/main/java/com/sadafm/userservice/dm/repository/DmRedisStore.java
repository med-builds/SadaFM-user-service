package com.sadafm.userservice.dm.repository;

import com.sadafm.userservice.dm.config.DmConfig;
import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import jakarta.inject.Singleton;

import java.time.Duration;
import java.util.UUID;

@Singleton
public class DmRedisStore {
    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private static final int MAX_VOICE_UPLOADS_PER_MINUTE = 20;

    private static final String RATE_WINDOW_LUA = """
        local current = tonumber(redis.call('GET', KEYS[1]) or '0')
        if current >= tonumber(ARGV[1]) then
          return 0
        end
        local updated = redis.call('INCR', KEYS[1])
        if updated == 1 then
          redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
        end
        return 1
        """;

    /**
     * Atomically checks both burst and per-minute windows before incrementing either key,
     * so hitting the minute cap never burns burst quota and both keys share one Upstash round trip.
     * Returns 1 if allowed, -1 if burst exceeded, -2 if minute exceeded.
     */
    private static final String DUAL_RATE_WINDOW_LUA = """
        local burst = tonumber(redis.call('GET', KEYS[1]) or '0')
        if burst >= tonumber(ARGV[1]) then
          return -1
        end
        local minute = tonumber(redis.call('GET', KEYS[2]) or '0')
        if minute >= tonumber(ARGV[3]) then
          return -2
        end
        local b = redis.call('INCR', KEYS[1])
        if b == 1 then
          redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
        end
        local m = redis.call('INCR', KEYS[2])
        if m == 1 then
          redis.call('EXPIRE', KEYS[2], tonumber(ARGV[4]))
        end
        return 1
        """;

    private final StatefulRedisConnection<String, String> redis;
    private final DmConfig config;
    private volatile String singleWindowSha;
    private volatile String dualWindowSha;

    DmRedisStore(StatefulRedisConnection<String, String> redis, DmConfig config) {
        this.redis = redis;
        this.config = config;
    }

    public void enforceMessageLimits(UUID userId) {
        String tag = "{" + userId + "}";
        Long result = evalDualWindow(
            new String[]{"user:dm:burst:" + tag, "user:dm:rate:" + tag},
            String.valueOf(config.maxBurstPerFiveSeconds()), "5",
            String.valueOf(config.maxMessagesPerMinute()), "60"
        );
        if (result == null || result == -1L) {
            throw new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "Sending too fast");
        }
        if (result == -2L) {
            throw new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "DM rate limit exceeded");
        }
    }

    public void enforceColdThreadLimit(UUID userId) {
        Long ok = evalSingleWindow(
            "user:dm:new-thread:{" + userId + "}",
            String.valueOf(config.maxColdThreadsPerHour()), "3600"
        );
        if (ok == null || ok == 0L) {
            throw new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "New DM request limit reached");
        }
    }

    public void enforceVoiceUploadLimit(UUID userId) {
        Long ok = evalSingleWindow(
            "user:dm:voice-upload:{" + userId + "}",
            String.valueOf(MAX_VOICE_UPLOADS_PER_MINUTE), "60"
        );
        if (ok == null || ok == 0L) {
            throw new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "Too many voice upload requests");
        }
    }

    public boolean tryAcquireTypingCooldown(UUID conversationId, UUID userId) {
        String key = "user:dm:typing-cd:{" + conversationId + "}:" + userId;
        return "OK".equals(awaitValue(redis.async().set(key, "1", SetArgs.Builder.nx().ex(3))));
    }

    public boolean tryAcquirePushCooldown(UUID senderId, UUID recipientId) {
        String key = "user:dm:push-cd:{" + recipientId + "}:" + senderId;
        return "OK".equals(awaitValue(redis.async().set(key, "1", SetArgs.Builder.nx().ex(config.pushCooldown().toSeconds()))));
    }

    private Long evalSingleWindow(String key, String limit, String ttlSeconds) {
        String sha = singleWindowSha;
        if (sha == null) {
            sha = loadScript(RATE_WINDOW_LUA);
            singleWindowSha = sha;
        }
        try {
            return awaitValue(redis.async().evalsha(sha, ScriptOutputType.INTEGER, new String[]{key}, limit, ttlSeconds));
        } catch (RuntimeException ex) {
            if (!isNoScript(ex)) throw ex;
            String reloaded = loadScript(RATE_WINDOW_LUA);
            singleWindowSha = reloaded;
            return awaitValue(redis.async().evalsha(reloaded, ScriptOutputType.INTEGER, new String[]{key}, limit, ttlSeconds));
        }
    }

    private Long evalDualWindow(String[] keys, String... args) {
        String sha = dualWindowSha;
        if (sha == null) {
            sha = loadScript(DUAL_RATE_WINDOW_LUA);
            dualWindowSha = sha;
        }
        try {
            return awaitValue(redis.async().evalsha(sha, ScriptOutputType.INTEGER, keys, args));
        } catch (RuntimeException ex) {
            if (!isNoScript(ex)) throw ex;
            String reloaded = loadScript(DUAL_RATE_WINDOW_LUA);
            dualWindowSha = reloaded;
            return awaitValue(redis.async().evalsha(reloaded, ScriptOutputType.INTEGER, keys, args));
        }
    }

    private String loadScript(String script) {
        String sha = awaitValue(redis.async().scriptLoad(script));
        if (sha == null) {
            throw new HttpStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Rate limiter temporarily unavailable");
        }
        return sha;
    }

    private <T> T awaitValue(RedisFuture<T> future) {
        if (!LettuceFutures.awaitAll(TIMEOUT, future)) {
            throw new HttpStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Rate limiter temporarily unavailable");
        }
        return future.toCompletableFuture().join();
    }

    private static boolean isNoScript(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof RedisNoScriptException) {
                return true;
            }
        }
        return false;
    }
}
