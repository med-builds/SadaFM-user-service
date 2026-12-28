package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.notification.liveactivity.RoomLiveActivityStore;
import com.sadafm.userservice.notification.service.RoomLiveActivities;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.scheduling.annotation.Scheduled;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

@Singleton
@Slf4j
class RoomLiveActivityServiceImpl implements RoomLiveActivities {
    private static final int MAX_BATCH = 16;
    private final RoomLiveActivityStore store;
    private final FcmPushServiceImpl fcm;
    private final ExecutorService executor;

    RoomLiveActivityServiceImpl(RoomLiveActivityStore store, FcmPushServiceImpl fcm,
                            @Named(TaskExecutors.BLOCKING) ExecutorService executor) {
        this.store = store;
        this.fcm = fcm;
        this.executor = executor;
    }

    @Override
    public void register(UUID owner, UUID room, String activity, String fcmToken, String pushToken) {
        if (!fcm.liveActivityAvailable()) {
            throw new HttpStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Remote activities unavailable");
        }
        store.register(owner, room, activity, fcmToken, pushToken);
    }

    @Override
    public void revoke(UUID owner, UUID room, String activity) {
        store.revoke(owner, room, activity);
    }

    @Override
    public void end(UUID room, @Nullable UUID owner, @Nullable String activity) {
        store.requestEnd(room, owner, activity);
    }

    @Scheduled(fixedDelay = "5s", initialDelay = "5s")
    @ExecuteOn(TaskExecutors.BLOCKING)
    void deliverPending() {
        if (!fcm.liveActivityAvailable()) return;
        var jobs = new ArrayList<CompletableFuture<Void>>(MAX_BATCH);
        try {
            for (int i = 0; i < MAX_BATCH; i++) {
                var claim = store.claim().orElse(null);
                if (claim == null) break;
                jobs.add(CompletableFuture.runAsync(() -> deliver(claim), executor));
            }
        } catch (RuntimeException e) {
            log.warn("Live Activity delivery unavailable ({})", e.getClass().getSimpleName());
        }
        CompletableFuture.allOf(jobs.toArray(CompletableFuture[]::new)).join();
    }

    private void deliver(RoomLiveActivityStore.Claim claim) {
        try {
            var delivery = store.delivery(claim).orElse(null);
            boolean retry = delivery != null && fcm.retryLiveActivityEnd(delivery.fcmToken(), delivery.pushToken());
            store.finish(claim, retry);
        } catch (RuntimeException e) {
            // Claim lease expires naturally and can be retried after a crash.
            log.warn("Live Activity dispatch unavailable ({})", e.getClass().getSimpleName());
        }
    }

    @Scheduled(fixedDelay = "15m", initialDelay = "1m")
    @ExecuteOn(TaskExecutors.BLOCKING)
    void cleanExpired() {
        try {
            store.purgeExpired();
        } catch (RuntimeException e) {
            log.warn("Live Activity expiry cleanup unavailable ({})", e.getClass().getSimpleName());
        }
    }
}
