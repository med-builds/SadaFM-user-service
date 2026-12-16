package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.dto.MessagingNotice;
import com.sadafm.userservice.shared.realtime.UserStreamNotice;
import com.sadafm.userservice.shared.realtime.UserStreamRefresh.LiveRevision;
import io.micrometer.core.instrument.MeterRegistry;
import io.micronaut.http.sse.Event;
import io.micronaut.serde.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import io.lettuce.core.LettuceFutures;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micronaut.configuration.lettuce.pubsub.RedisPubSubPublisher;
import io.micronaut.configuration.lettuce.pubsub.annotation.RedisListener;
import io.micronaut.configuration.lettuce.pubsub.annotation.MessageChannel;
import io.micronaut.messaging.annotation.MessageBody;
import io.micronaut.http.annotation.Consumes;
import io.micronaut.http.MediaType;
import io.micronaut.core.type.Argument;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/** Internal broker hints contain a recipient, monotonic revision and optional conversation route. */
@RedisListener
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingRedisSignals implements UserStreamNotice {
    private static final String CHANNEL = "sadafm:messaging:revision:v1";
    private static final String NOTICE_CHANNEL = "sadafm:messaging:notice:v1";
    private static final String OUTCOMES = "sadafm.messaging.redis.hint.outcomes";
    private final ObjectMapper mapper;
    private final MeterRegistry metrics;
    private final UserSignals<MessagingNotice> notices = new UserSignals<>("notice");
    private final StatefulRedisConnection<String, String> commands;
    private final RedisPubSubPublisher publisher;
    private final UserSignals<LiveRevision> revisions = new UserSignals<>("revision");
    MessagingRedisSignals(StatefulRedisConnection<String, String> commands,
                          RedisPubSubPublisher publisher, ObjectMapper mapper, MeterRegistry metrics) {
        this.mapper = mapper;
        this.metrics = metrics;
        this.commands = commands;
        this.publisher = publisher;
    }

    RedisFuture<Long> publishRevision(UUID userId, long revision, boolean invalidateHistory, @Nullable UUID conversationId) {
        String suffix = invalidateHistory ? "!" : conversationId == null ? "" : ":" + conversationId;
        try {
            return commands.async().publish(CHANNEL, userId + ":" + revision + suffix);
        } catch (RuntimeException failure) {
            record("revision", "publish_failed");
            throw failure;
        }
    }

    void awaitRevision(RedisFuture<Long> publication) {
        try {
            if (LettuceFutures.awaitOrCancel(publication, commands.getTimeout().toNanos(), TimeUnit.NANOSECONDS) == 0) {
                record("revision", "no_redis_subscriber");
            }
        } catch (RuntimeException failure) {
            record("revision", "publish_failed");
            throw failure;
        }
    }

    Flux<LiveRevision> liveRevisions(UUID userId) {
        return revisions.stream(userId);
    }

    void publishNotice(UUID userId, MessagingNotice notice) {
        try {
            publish("notice", NOTICE_CHANNEL, userId + ":" + mapper.writeValueAsString(notice));
        } catch (IOException failure) {
            record("notice", "encode_failed");
            throw new UncheckedIOException(failure);
        }
    }

    private void publish(String kind, String channel, String payload) {
        try {
            if (publisher.publishOnConnection(null, channel, Argument.STRING, MediaType.TEXT_PLAIN_TYPE, payload) == 0) record(kind, "no_redis_subscriber");
        } catch (RuntimeException failure) {
            record(kind, "publish_failed");
            throw failure;
        }
    }

    @Consumes(MediaType.TEXT_PLAIN)
    @MessageChannel(CHANNEL)
    void receiveRevision(@MessageBody String payload) {
        if (payload.length() < 38 || payload.length() > 93 || payload.charAt(36) != ':') return;
        try {
            UUID userId = UUID.fromString(payload.substring(0, 36));
            boolean invalidateHistory = payload.endsWith("!");
            int separator = payload.indexOf(':', 37);
            int end = separator >= 0 ? separator : payload.length() - (invalidateHistory ? 1 : 0);
            long revision = Long.parseLong(payload.substring(37, end));
            UUID conversationId = null;
            if (!invalidateHistory && separator >= 0 && payload.length() - separator == 37) {
                conversationId = UUID.fromString(payload.substring(separator + 1));
            }
            if (revision > 0) revisions.emit(userId, new LiveRevision(revision, invalidateHistory, conversationId));
        } catch (IllegalArgumentException ignored) {
            // Malformed hints never contribute to a user's durable stream position.
        }
    }

    @Consumes(MediaType.TEXT_PLAIN)
    @MessageChannel(NOTICE_CHANNEL)
    void receiveNotice(@MessageBody String payload) {
        if (payload.length() > 512 || payload.length() < 38 || payload.charAt(36) != ':') return;
        try {
            var userId = UUID.fromString(payload.substring(0, 36));
            var notice = mapper.readValue(payload.substring(37), MessagingNotice.class);
            if (notice != null) notices.emit(userId, notice);
        } catch (IOException | IllegalArgumentException ignored) {
            // Non-durable interruption hints are safe to drop.
        }
    }

    @Override
    public Flux<Event<?>> liveNotices(UUID userId) {
        return notices.stream(userId).map(notice -> Event.of(notice).name("messaging.notice"));
    }

    private void observe(String kind, Sinks.EmitResult result) {
        if (result.isFailure()) record(kind, result.name().toLowerCase(Locale.ROOT));
    }

    private void record(String kind, String result) {
        metrics.counter(OUTCOMES, "kind", kind, "result", result).increment();
    }

    /** Route only to the recipient's local sessions; remove idle groups when the last session leaves. */
    private final class UserSignals<T> {
        private final String kind;
        private final ConcurrentHashMap<UUID, Group<T>> groups = new ConcurrentHashMap<>();

        private UserSignals(String kind) {
            this.kind = kind;
        }

        Flux<T> stream(UUID userId) {
            return Flux.using(() -> groups.compute(userId, (id, existing) -> {
                        var group = existing == null ? new Group<T>() : existing;
                        group.subscribers++;
                        return group;
                    }),
                    group -> group.sink.asFlux().onBackpressureDrop(ignored -> record(kind, "backpressure")),
                    group -> groups.computeIfPresent(userId, (id, current) ->
                            current == group && --current.subscribers == 0 ? null : current));
        }

        void emit(UUID userId, T value) {
            var group = groups.get(userId);
            if (group == null) {
                observe(kind, Sinks.EmitResult.FAIL_ZERO_SUBSCRIBER);
                return;
            }
            // Native listeners can execute concurrently. Serialize emissions only for this account.
            synchronized (group) {
                observe(kind, group.sink.tryEmitNext(value));
            }
        }
    }

    private static final class Group<T> {
        private final Sinks.Many<T> sink = Sinks.many().multicast().directBestEffort();
        // Accessed only inside ConcurrentHashMap.compute for the account.
        private int subscribers;
    }
}
