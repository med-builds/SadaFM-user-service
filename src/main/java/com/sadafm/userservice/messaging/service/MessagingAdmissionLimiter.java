package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.shared.redis.RedisRepository;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micrometer.core.instrument.MeterRegistry;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import jakarta.inject.Singleton;

import java.time.Duration;
import java.util.UUID;

/** Admission control at the HTTP boundary, outside messaging database transactions. */
@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
public final class MessagingAdmissionLimiter extends RedisRepository {
    private static final String RESERVE = """
            local key=KEYS[1]
            local target=ARGV[1]
            local total=tonumber(redis.call('HGET',key,'total') or '0')
            local distinct=tonumber(redis.call('HGET',key,'distinct') or '0')
            local count=tonumber(redis.call('HGET',key,target) or '0')
            if total >= tonumber(ARGV[3]) or count >= tonumber(ARGV[4]) or
               (count == 0 and distinct >= tonumber(ARGV[5])) then
              return math.max(1,redis.call('PTTL',key))
            end
            redis.call('HINCRBY',key,'total',1)
            redis.call('HINCRBY',key,target,1)
            if count == 0 then redis.call('HINCRBY',key,'distinct',1) end
            if total == 0 then redis.call('PEXPIRE',key,ARGV[2]) end
            return 0
            """;

    private static final String RESERVE_INBOUND = """
            local key=KEYS[1]
            local total=tonumber(redis.call('GET',key) or '0')
            if total >= tonumber(ARGV[2]) then return math.max(1,redis.call('PTTL',key)) end
            if redis.call('INCR',key) == 1 then redis.call('PEXPIRE',key,ARGV[1]) end
            return 0
            """;

    private final Duration window;
    private final int senderLimit;
    private final int pairLimit;
    private final int distinctLimit;
    private final int inboundLimit;

    public MessagingAdmissionLimiter(StatefulRedisConnection<String, String> connection, MeterRegistry metrics,
                                     @Value("${sadafm.messaging.admission.window:0s}") Duration window,
                                     @Value("${sadafm.messaging.admission.sender-limit:0}") int senderLimit,
                                     @Value("${sadafm.messaging.admission.pair-limit:0}") int pairLimit,
                                     @Value("${sadafm.messaging.admission.distinct-limit:0}") int distinctLimit,
                                     @Value("${sadafm.messaging.admission.inbound-limit:0}") int inboundLimit) {
        super(connection, metrics, "messaging-admission");
        this.window = window;
        this.senderLimit = senderLimit;
        this.pairLimit = pairLimit;
        this.distinctLimit = distinctLimit;
        this.inboundLimit = inboundLimit;
    }

    public boolean configured() {
        return window.toMillis() > 0 && senderLimit > 0 && pairLimit > 0 && distinctLimit > 0 && inboundLimit > 0;
    }

    public Duration reserve(UUID sender, UUID recipient) {
        if (!configured()) throw new IllegalStateException("Messaging admission limits are not configured");
        String[] keys = {userKey("messaging-admission-v1", sender)};
        Long milliseconds = redisCall(() -> connection.sync().eval(RESERVE, ScriptOutputType.INTEGER, keys,
                "target:" + recipient, Long.toString(window.toMillis()), Integer.toString(senderLimit),
                Integer.toString(pairLimit), Integer.toString(distinctLimit)));
        if (milliseconds > 0) return Duration.ofMillis(milliseconds);
        // No cross-slot Lua transaction: a saturated inbox still consumes the sender's attempt,
        // but a sender already over budget cannot consume the recipient's remaining capacity.
        String[] inbound = {userKey("messaging-inbound-v1", recipient)};
        Long inboundDelay = redisCall(() -> connection.sync().eval(RESERVE_INBOUND, ScriptOutputType.INTEGER, inbound,
                Long.toString(window.toMillis()), Integer.toString(inboundLimit)));
        return Duration.ofMillis(inboundDelay);
    }
}
