package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.dto.MessagingNotice;
import com.sadafm.userservice.shared.realtime.UserStreamNotice;
import com.sadafm.userservice.shared.realtime.UserStreamRefresh.LiveRevision;
import io.micronaut.http.sse.Event;
import io.micronaut.serde.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.micronaut.context.annotation.Requires;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Singleton;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.UUID;

/** Internal broker hints contain only a recipient UUID and a monotonic revision. */
@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingRedisSignals implements UserStreamNotice {
    private static final String CHANNEL = "sadafm:messaging:revision:v1";
    private static final String NOTICE_CHANNEL = "sadafm:messaging:notice:v1";
    private final ObjectMapper mapper;
    private final Sinks.Many<NoticeSignal> notices = Sinks.many().multicast().directBestEffort();
    private final StatefulRedisConnection<String, String> commands;
    private final StatefulRedisPubSubConnection<String, String> subscriber;
    private final Sinks.Many<Signal> received = Sinks.many().multicast().directBestEffort();
    private final RedisPubSubAdapter<String, String> listener = new RedisPubSubAdapter<>() {
        @Override
        public void message(String channel, String message) {
            if (NOTICE_CHANNEL.equals(channel)) {
                receiveNotice(message);
                return;
            }
            if (!CHANNEL.equals(channel) || message.length() > 57) return;
            int separator = message.indexOf(':');
            if (separator != 36) return;
            try {
                UUID userId = UUID.fromString(message.substring(0, separator));
                boolean invalidateHistory = message.endsWith("!");
                int end = invalidateHistory ? message.length() - 1 : message.length();
                long revision = Long.parseLong(message.substring(separator + 1, end));
                if (revision > 0) received.tryEmitNext(new Signal(userId,
                        new LiveRevision(revision, invalidateHistory)));
            } catch (IllegalArgumentException ignored) {
                // Ignore malformed hints; durable versions still reconcile on reconnect.
            }
        }
    };

    MessagingRedisSignals(StatefulRedisConnection<String, String> commands,
                          StatefulRedisPubSubConnection<String, String> subscriber, ObjectMapper mapper) {
        this.mapper = mapper;
        this.commands = commands;
        this.subscriber = subscriber;
    }

    @PostConstruct
    void subscribe() {
        subscriber.addListener(listener);
        subscriber.async().subscribe(CHANNEL, NOTICE_CHANNEL);
    }

    @PreDestroy
    void removeListener() {
        subscriber.removeListener(listener);
        subscriber.async().unsubscribe(CHANNEL, NOTICE_CHANNEL);
    }

    void publish(UUID userId, long revision, boolean invalidateHistory) {
        commands.sync().publish(CHANNEL, userId + ":" + revision + (invalidateHistory ? "!" : ""));
    }

    Flux<LiveRevision> liveRevisions(UUID userId) {
        return received.asFlux().filter(signal -> signal.userId().equals(userId)).map(Signal::revision);
    }

    void publishNotice(UUID userId, MessagingNotice notice) {
        try {
            commands.sync().publish(NOTICE_CHANNEL, userId + ":" + mapper.writeValueAsString(notice));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private void receiveNotice(String payload) {
        if (payload.length() > 512 || payload.length() < 38 || payload.charAt(36) != ':') return;
        try {
            var userId = UUID.fromString(payload.substring(0, 36));
            var notice = mapper.readValue(payload.substring(37), MessagingNotice.class);
            if (notice != null) notices.tryEmitNext(new NoticeSignal(userId, notice));
        } catch (IOException | IllegalArgumentException ignored) {
            // Non-durable interruption hints are safe to drop.
        }
    }

    @Override
    public Flux<Event<?>> liveNotices(UUID userId) {
        return notices.asFlux().filter(signal -> signal.userId().equals(userId))
                .map(signal -> Event.of(signal.notice()).name("messaging.notice"));
    }

    private record NoticeSignal(UUID userId, MessagingNotice notice) {}

    private record Signal(UUID userId, LiveRevision revision) {}
}
