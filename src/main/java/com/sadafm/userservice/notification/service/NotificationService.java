package com.sadafm.userservice.notification.service;

import com.sadafm.userservice.notification.dto.InternalDispatchNotificationRequest;
import com.sadafm.userservice.notification.dto.PushDeviceTokenRequest;
import com.sadafm.userservice.notification.dto.DispatchNotificationResponse;
import com.sadafm.userservice.notification.dto.NotificationResponse;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.model.CursoredPage;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Validated
public interface NotificationService {

    CursoredPage<NotificationResponse> listInbox(
            @NotNull UUID recipientId,
            int size,
            @Nullable Instant afterCreatedAt,
            @Nullable UUID afterId);

    long unreadCount(@NotNull UUID recipientId);

    void markRead(@NotNull UUID recipientId, @NotNull UUID notificationId);

    void markAllRead(@NotNull UUID recipientId);

    void markReadThrough(@NotNull UUID recipientId, @NotNull UUID throughId);

    void deleteNotification(@NotNull UUID recipientId, @NotNull UUID notificationId);

    void clearNotifications(@NotNull UUID recipientId, @Nullable String filter);

    List<NotificationResponse> replayMissed(@NotNull UUID recipientId, @NotBlank String lastEventId);

    void registerPushDeviceToken(@NotNull UUID userId, @Valid @NotNull PushDeviceTokenRequest request);

    void removePushDeviceToken(@NotNull UUID userId, @NotBlank String token);

    DispatchNotificationResponse dispatchInternal(@Valid @NotNull InternalDispatchNotificationRequest request);

    List<UUID> roomInviteCandidates(@NotNull UUID actorId, @NotNull UUID roomId, @NotNull List<UUID> recipients);

    void notifyNewFollower(@NotNull UUID followerId, @NotNull UUID targetId);

    int pruneExpired();

    static String formatSseEventId(NotificationResponse notification) {
        return notification.createdAt().toString() + "|" + notification.id();
    }
}
