package com.sadafm.userservice.dm.repository;

import com.sadafm.userservice.dm.config.DmConfig;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import jakarta.inject.Singleton;
import java.util.UUID;

@Singleton
public class DmRedisStore {
    private static final String RATE_WINDOW_LUA = """
        local current = redis.call('INCR', KEYS[1])
        if current == 1 then
          redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
        end
        if current > tonumber(ARGV[1]) then
          return 0
        end
        return 1
        """;

    private final StatefulRedisConnection<String, String> redis;
    private final DmConfig config;

    DmRedisStore(StatefulRedisConnection<String, String> redis, DmConfig config) {
        this.redis = redis;
        this.config = config;
    }

    public void enforceMessageLimits(UUID userId) {
        var sync = redis.sync();
        Long burstOk = sync.eval(
            RATE_WINDOW_LUA, ScriptOutputType.INTEGER,
            new String[]{"dm:burst:" + userId},
            String.valueOf(config.maxBurstPerFiveSeconds()), "5"
        );
        if (burstOk == null || burstOk == 0L) {
            throw new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "Sending too fast");
        }
        Long minuteOk = sync.eval(
            RATE_WINDOW_LUA, ScriptOutputType.INTEGER,
            new String[]{"dm:rate:" + userId},
            String.valueOf(config.maxMessagesPerMinute()), "60"
        );
        if (minuteOk == null || minuteOk == 0L) {
            throw new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "DM rate limit exceeded");
        }
    }

    public void enforceColdThreadLimit(UUID userId) {
        Long ok = redis.sync().eval(
            RATE_WINDOW_LUA, ScriptOutputType.INTEGER,
            new String[]{"dm:new-thread:" + userId},
            String.valueOf(config.maxColdThreadsPerHour()), "3600"
        );
        if (ok == null || ok == 0L) {
            throw new HttpStatusException(HttpStatus.TOO_MANY_REQUESTS, "New DM request limit reached");
        }
    }

    public boolean tryAcquireTypingCooldown(UUID conversationId, UUID userId) {
        String key = "dm:typing-cd:" + conversationId + ":" + userId;
        return "OK".equals(redis.sync().set(key, "1", SetArgs.Builder.nx().ex(3)));
    }

    public boolean tryAcquirePushCooldown(UUID senderId, UUID recipientId) {
        String key = "dm:push-cd:" + senderId + ":" + recipientId;
        return "OK".equals(redis.sync().set(key, "1", SetArgs.Builder.nx().ex(config.pushCooldown().toSeconds())));
    }
}
