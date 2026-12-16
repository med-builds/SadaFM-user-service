package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationActivity;
import com.sadafm.userservice.messaging.service.MessagingActivity;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
class RedisMessagingActivity implements MessagingActivity {
    // All clients are bounded to one user-scoped key. Use the broker's clock on both update and read.
    private static final String CLOCK_AND_PRUNE = """
            local parts = redis.call('TIME')
            local now = tonumber(parts[1]) * 1000 + math.floor(tonumber(parts[2]) / 1000)
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
            """;
    private static final String UPDATE = CLOCK_AND_PRUNE + """
            for _, lease in ipairs(redis.call('ZRANGE', KEYS[1], 0, -1)) do
              if string.sub(lease, 1, 36) == ARGV[1] then redis.call('ZREM', KEYS[1], lease) end
            end
            if ARGV[2] ~= '' then
              redis.call('ZADD', KEYS[1], now + 30000, ARGV[2])
              redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -17)
              redis.call('PEXPIRE', KEYS[1], 30000)
            end
            return 1
            """;
    private static final String READ = CLOCK_AND_PRUNE + "return redis.call('ZRANGE', KEYS[1], 0, -1)";

    private final StatefulRedisConnection<String, String> redis;

    RedisMessagingActivity(StatefulRedisConnection<String, String> redis) {
        this.redis = redis;
    }

    @Override
    public void update(UUID userId, MessagingNotificationActivity request) {
        String lease = Boolean.TRUE.equals(request.foreground())
                ? request.clientId() + "|" + request.surface() + "|" + (request.conversationId() == null
                ? "" : request.conversationId()) + "|" + request.voice()
                : "";
        redis.sync().eval(UPDATE, ScriptOutputType.INTEGER, keys(userId), request.clientId().toString(), lease);
    }

    Attention attention(UUID userId, UUID conversationId) {
        List<String> leases = redis.sync().eval(READ, ScriptOutputType.MULTI, keys(userId));
        boolean covered = !leases.isEmpty();
        boolean voiceActive = false;
        for (String lease : leases) {
            String[] fields = lease.split("\\|", -1);
            if (fields.length != 4) continue;
            covered &= "INBOX".equals(fields[1]) || ("CHAT".equals(fields[1]) && conversationId.toString().equals(fields[2]));
            voiceActive |= !"NONE".equals(fields[3]);
        }
        return new Attention(!leases.isEmpty(), covered, voiceActive);
    }

    private static String[] keys(UUID userId) {
        return new String[]{"sadafm:messaging:foreground:v1:" + userId};
    }

    record Attention(boolean foreground, boolean alreadyCovered, boolean voiceActive) {}
}
