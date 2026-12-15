package com.sadafm.userservice.messaging.service.impl;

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
class MessagingRedisSignals {
    private static final String CHANNEL = "sadafm:messaging:revision:v1";
    private final StatefulRedisConnection<String, String> commands;
    private final StatefulRedisPubSubConnection<String, String> subscriber;
    private final Sinks.Many<Signal> received = Sinks.many().multicast().directBestEffort();
    private final RedisPubSubAdapter<String, String> listener = new RedisPubSubAdapter<>() {
        @Override
        public void message(String channel, String message) {
            if (!CHANNEL.equals(channel) || message.length() > 56) return;
            int separator = message.indexOf(':');
            if (separator != 36) return;
            try {
                UUID userId = UUID.fromString(message.substring(0, separator));
                long revision = Long.parseLong(message.substring(separator + 1));
                if (revision > 0) received.tryEmitNext(new Signal(userId, revision));
            } catch (IllegalArgumentException ignored) {
                // Ignore malformed hints; durable versions still reconcile on reconnect.
            }
        }
    };

    MessagingRedisSignals(StatefulRedisConnection<String, String> commands,
                          StatefulRedisPubSubConnection<String, String> subscriber) {
        this.commands = commands;
        this.subscriber = subscriber;
    }

    @PostConstruct
    void subscribe() {
        subscriber.addListener(listener);
        subscriber.async().subscribe(CHANNEL);
    }

    @PreDestroy
    void removeListener() {
        subscriber.removeListener(listener);
        subscriber.async().unsubscribe(CHANNEL);
    }

    void publish(UUID userId, long revision) {
        commands.sync().publish(CHANNEL, userId + ":" + revision);
    }

    Flux<Long> liveRevisions(UUID userId) {
        return received.asFlux().filter(signal -> signal.userId().equals(userId)).map(Signal::revision);
    }

    private record Signal(UUID userId, long revision) {}
}
