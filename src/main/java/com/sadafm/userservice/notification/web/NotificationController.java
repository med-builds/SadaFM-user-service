package com.sadafm.userservice.notification.web;

import com.sadafm.userservice.notification.config.NotificationProperties;
import com.sadafm.userservice.notification.dto.DeletePushDeviceTokenRequest;
import com.sadafm.userservice.notification.dto.NotificationResponse;
import com.sadafm.userservice.notification.dto.PushDeviceTokenRequest;
import com.sadafm.userservice.notification.dto.UnreadCountResponse;
import com.sadafm.userservice.notification.service.NotificationService;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.config.UserConstants;
import com.sadafm.userservice.shared.security.CurrentUser;
import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import com.sadafm.userservice.shared.realtime.UserStreamNotice;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.model.CursoredPage;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Delete;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Header;
import io.micronaut.http.annotation.Patch;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.http.annotation.Status;
import io.micronaut.http.sse.Event;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.inject.Named;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;

/** Authenticated user notification inbox, live SSE stream, and FCM push device-token endpoints. */
@Controller("/api/v1/notifications")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Validated
@Slf4j
class NotificationController {

    private static final int SSE_BUFFER_LIMIT = 128;

    private final NotificationService notifications;
    private final NotificationStreamRegistry streamRegistry;
    private final NotificationProperties properties;
    private final Scheduler blockingScheduler;
    private final AccountRevisionSnapshots revisionSnapshots;
    private final List<UserStreamRefresh> refreshSources;
    private final List<UserStreamNotice> noticeSources;

    NotificationController(
            NotificationService notifications,
            NotificationStreamRegistry streamRegistry,
            NotificationProperties properties,
            List<UserStreamRefresh> refreshSources,
            List<UserStreamNotice> noticeSources,
            @Named(TaskExecutors.BLOCKING) ExecutorService blockingExecutor) {
        this.notifications = notifications;
        this.streamRegistry = streamRegistry;
        this.properties = properties;
        this.refreshSources = List.copyOf(refreshSources);
        this.noticeSources = List.copyOf(noticeSources);
        this.blockingScheduler = Schedulers.fromExecutor(blockingExecutor);
        this.revisionSnapshots = new AccountRevisionSnapshots(blockingScheduler);
    }

    @Get
    @ExecuteOn(TaskExecutors.BLOCKING)
    CursoredPage<NotificationResponse> list(
            @CurrentUser UUID userId,
            @QueryValue(defaultValue = "20") @Min(1) @Max(UserConstants.MAX_NOTIFICATIONS_PAGE_SIZE) int size,
            @Nullable @QueryValue Instant afterCreatedAt,
            @Nullable @QueryValue UUID afterId) {
        return notifications.listInbox(userId, size, afterCreatedAt, afterId);
    }

    @Get("/unread-count")
    @ExecuteOn(TaskExecutors.BLOCKING)
    UnreadCountResponse unreadCount(@CurrentUser UUID userId) {
        return new UnreadCountResponse(notifications.unreadCount(userId));
    }

    @Patch("/{id}/read")
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void markRead(@CurrentUser UUID userId, UUID id) {
        notifications.markRead(userId, id);
    }

    @Post("/mark-all-read")
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void markAllRead(@CurrentUser UUID userId) {
        notifications.markAllRead(userId);
    }

    @Post("/mark-read-through/{throughId}")
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void markReadThrough(UUID throughId, @CurrentUser UUID userId) {
        notifications.markReadThrough(userId, throughId);
    }

    @Delete("/{id}")
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void deleteNotification(@CurrentUser UUID userId, UUID id) {
        notifications.deleteNotification(userId, id);
    }

    @Delete
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void clearNotifications(@CurrentUser UUID userId, @Nullable @QueryValue String filter) {
        notifications.clearNotifications(userId, filter);
    }

    @Get(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM)
    Flux<Event<?>> stream(@CurrentUser UUID userId, @Nullable @Header("Last-Event-ID") String lastEventId,
                          @QueryValue(defaultValue = "false") boolean messagingScope) {
        return Flux.defer(() -> {
            Sinks.Many<Event<?>> sink = streamRegistry.register(userId);
            Set<UUID> replayedIds = ConcurrentHashMap.newKeySet();

            Flux<Event<?>> replayFlux = (lastEventId == null || lastEventId.isBlank())
                    ? Flux.empty()
                    : Flux.defer(() -> {
                                List<NotificationResponse> missed = notifications.replayMissed(userId, lastEventId);
                                missed.forEach(item -> replayedIds.add(item.id()));
                                return Flux.fromIterable(missed);
                            })
                            .subscribeOn(blockingScheduler)
                            .<Event<?>>map(item -> Event.of(item)
                                    .name("notification")
                                    .id(NotificationService.formatSseEventId(item)))
                            .onErrorResume(e -> {
                                log.warn("Failed to replay missed notifications for user {}; continuing with live stream", userId, e);
                                return Flux.empty();
                            });

            Flux<Event<?>> liveFlux = sink.asFlux()
                    .filter(event -> !(event.getData() instanceof NotificationResponse item)
                            || !replayedIds.contains(item.id()));

            Flux<Event<?>> heartbeats = Flux.interval(properties.sseHeartbeatInterval())
                    .map(_ -> Event.of("").comment("ping"));

            Flux<Event<?>> refresh = Flux.fromIterable(refreshSources)
                    .flatMap(source -> Flux.merge(
                                    source.liveRevisions(userId).map(value ->
                                            new RefreshHint(value.value(), true, value.invalidateHistory(), value.conversationId())),
                                    revisionSnapshots.revisions(source, userId)
                                            .map(value -> new RefreshHint(value, false, false)))
                            .scan(new RefreshHint(-1, false, false), RefreshHint::advance)
                            .skip(1)
                            .distinctUntilChanged(RefreshHint::revision)
                            .<Event<?>>map(hint -> {
                                var event = Event.of(Long.toString(hint.revision())).name(source.eventName());
                                // Keep the version frame compatible with older clients; only live hints can
                                // trigger chat announcements. Periodic/initial reconciliation stays silent.
                                if (!hint.live()) return event;
                                if (hint.invalidateHistory()) return event.comment("live history");
                                if (messagingScope && hint.conversationId() != null) {
                                    return event.comment("live chat " + hint.conversationId());
                                }
                                return event.comment("live");
                            }));

            // The hint deliberately carries no notification cursor or message content.
            Flux<Event<?>> notices = Flux.fromIterable(noticeSources).flatMap(source -> source.liveNotices(userId));
            return Flux.merge(replayFlux.concatWith(liveFlux), heartbeats, refresh, notices)
                    .startWith(Event.of("").comment("connected"))
                    .doFinally(_ -> streamRegistry.unregister(userId, sink));
        }).onBackpressureBuffer(SSE_BUFFER_LIMIT);
    }

    @Post("/push-subscriptions")
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void registerPushDeviceToken(@CurrentUser UUID userId, @Body @Valid PushDeviceTokenRequest request) {
        notifications.registerPushDeviceToken(userId, request);
    }

    @Delete("/push-subscriptions")
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void removePushDeviceToken(
            @CurrentUser UUID userId,
            @Nullable @Body @Valid DeletePushDeviceTokenRequest body,
            @Nullable @QueryValue String token) {
        String targetToken = body != null ? body.token() : token;
        if (targetToken == null || targetToken.isBlank()) {
            throw ProblemType.INVALID_INPUT.because("Push device token is required");
        }
        notifications.removePushDeviceToken(userId, targetToken);
    }
    record RefreshHint(long revision, boolean live, boolean invalidateHistory, @Nullable UUID conversationId) {
        RefreshHint(long revision, boolean live, boolean invalidateHistory) {
            this(revision, live, invalidateHistory, null);
        }

        RefreshHint advance(RefreshHint next) {
            if (next.revision <= revision) return this;
            // Redis hints are best-effort. A later hint can overtake a dropped or delayed invalidation;
            // if we skipped a revision (or have no baseline), use the same silent reconciliation frame
            // as a reconnect. Clients then refresh history without announcing old messages as new.
            if (next.live && (revision < 0 || next.revision - revision > 1)) {
                return new RefreshHint(next.revision, false, false);
            }
            return next;
        }
    }

}
