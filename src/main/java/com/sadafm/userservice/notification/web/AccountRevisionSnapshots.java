package com.sadafm.userservice.notification.web;

import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

/** Shares a bounded stream of silent durable snapshots while an account has connected tabs. */
final class AccountRevisionSnapshots {
    private static final Duration INTERVAL = Duration.ofSeconds(60);
    private final ConcurrentHashMap<Key, Shared> active = new ConcurrentHashMap<>();
    private final Scheduler blockingScheduler;
    private final Supplier<Flux<Long>> ticks;

    AccountRevisionSnapshots(Scheduler blockingScheduler) {
        this(blockingScheduler, () -> Flux.interval(Duration.ZERO, INTERVAL).onBackpressureDrop());
    }

    AccountRevisionSnapshots(Scheduler blockingScheduler, Supplier<Flux<Long>> ticks) {
        this.blockingScheduler = blockingScheduler;
        this.ticks = ticks;
    }

    Flux<Long> revisions(UserStreamRefresh source, UUID userId) {
        var key = new Key(source, userId);
        return Flux.using(
                () -> active.compute(key, (_, previous) -> {
                    var shared = previous == null ? new Shared(currentRevisions(source, userId)) : previous;
                    shared.subscriptions++;
                    return shared;
                }),
                shared -> shared.values.onBackpressureLatest(),
                shared -> active.computeIfPresent(key, (_, current) ->
                        current == shared && --current.subscriptions == 0 ? null : current));
    }

    private Flux<Long> currentRevisions(UserStreamRefresh source, UUID userId) {
        return Flux.defer(ticks)
                .concatMap(_ -> Mono.fromCallable(() -> source.revision(userId))
                        .subscribeOn(blockingScheduler)
                        .onErrorResume(failure -> Mono.empty()), 1)
                .distinctUntilChanged()
                .replay(1)
                .refCount(1);
    }

    private record Key(UserStreamRefresh source, UUID userId) {}

    /** Reference count is modified only inside the account key's map computation. */
    private static final class Shared {
        private final Flux<Long> values;
        private int subscriptions;

        private Shared(Flux<Long> values) {
            this.values = values;
        }
    }
}
