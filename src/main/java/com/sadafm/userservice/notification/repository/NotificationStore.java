package com.sadafm.userservice.notification.repository;

import com.sadafm.userservice.notification.domain.Notification;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.domain.PushDeviceToken;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.model.CursoredPage;
import io.micronaut.data.model.CursoredPageable;
import jakarta.inject.Singleton;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import java.util.stream.Collectors;

@Singleton
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
public class NotificationStore {
    private static final int DELETE_BATCH_SIZE = 1000;

    private final NotificationRepository notifications;
    private final PushDeviceTokenRepository deviceTokens;
    private final NotificationBulkRepository bulkNotifications;

    public long countByRecipientIdAndReadFalse(UUID recipientId) {
        return notifications.countByRecipientIdAndReadFalse(recipientId);
    }

    public int deleteExpired(Instant readBefore, Instant unreadBefore) {
        int total = 0;
        int deleted;
        do {
            deleted = notifications.deleteExpiredBatch(readBefore, unreadBefore, DELETE_BATCH_SIZE);
            total += deleted;
        } while (deleted == DELETE_BATCH_SIZE);
        return total;
    }

    public Optional<Notification> findByIdAndRecipientId(UUID id, UUID recipientId) {
        return notifications.findByIdAndRecipientId(id, recipientId);
    }

    public CursoredPage<Notification> findByRecipientId(UUID recipientId, CursoredPageable pageable) {
        return notifications.findByRecipientId(recipientId, pageable);
    }

    public List<Notification> findMissedAfter(UUID recipientId, Instant afterCreatedAt, UUID afterId, int limit) {
        return notifications.findMissedAfter(recipientId, afterCreatedAt, afterId, limit);
    }

    public int markAllRead(UUID recipientId) {
        return notifications.markAllRead(recipientId);
    }

    public int markReadThrough(UUID recipientId, UUID throughId) {
        return notifications.markReadThrough(recipientId, throughId);
    }

    public int markRead(UUID id, UUID recipientId) {
        return notifications.markRead(id, recipientId);
    }

    public int deleteByRecipientId(UUID recipientId) {
        return notifications.deleteByRecipientId(recipientId);
    }

    public int deleteByIdAndRecipientId(UUID id, UUID recipientId) {
        return notifications.deleteByIdAndRecipientId(id, recipientId);
    }

    public int deleteByRecipientIdAndReadFalse(UUID recipientId) {
        return notifications.deleteByRecipientIdAndReadFalse(recipientId);
    }

    public int deleteByRecipientIdAndTypeIn(UUID recipientId, Collection<NotificationType> types) {
        return notifications.deleteByRecipientIdAndTypeIn(recipientId, types);
    }

    public void saveDeviceToken(UUID id, UUID userId, String token,
                @Nullable String platform, Instant createdAt) {
        deviceTokens.upsert(id, userId, token, platform, createdAt);
    }

    public int pruneExcessDeviceTokens(UUID userId, int maxTokens) {
        return deviceTokens.pruneExcessTokens(userId, maxTokens);
    }

    public int deleteByUserIdAndToken(UUID userId, String token) {
        return deviceTokens.deleteByUserIdAndToken(userId, token);
    }

    public int deleteDeviceTokens(UUID userId) {
        return deviceTokens.deleteByUserId(userId);
    }

    public List<PushDeviceToken> findDeviceTokens(Collection<UUID> userIds) {
        if (userIds == null || userIds.isEmpty()) {
            return List.of();
        }
        String pgArray = userIds.stream().map(UUID::toString).collect(Collectors.joining(",", "{", "}"));
        return deviceTokens.findByUserIds(pgArray);
    }

    public int deleteTokens(Collection<String> tokens) {
        return deviceTokens.deleteByTokenIn(tokens);
    }

    public record BatchInsertResult(Map<UUID, UUID> insertedIds, boolean deduplicated) {}

    public BatchInsertResult insertBatch(
            List<UUID> recipientIds,
            UUID actorId,
            @Nullable String actorName,
            @Nullable String actorAvatar,
            NotificationType type,
            @Nullable UUID referenceId,
            @Nullable String title,
            @Nullable String body,
            Instant createdAt,
            @Nullable Duration dedupTtl) {
        return bulkNotifications.insertBatch(recipientIds, actorId, actorName, actorAvatar, type, referenceId, title, body, createdAt, dedupTtl);
    }

    public Set<UUID> findClaimedRoomInviteRecipients(UUID roomId, Collection<UUID> recipients) {
        return bulkNotifications.findClaimedRoomInviteRecipients(roomId, recipients);
    }

    public void clearDedup(String key) {
        notifications.clearDispatchClaim(key);
    }

    public void deleteExpiredDedup(Instant now) {
        int deleted;
        do {
            deleted = notifications.deleteExpiredDispatchClaimsBatch(now, DELETE_BATCH_SIZE);
        } while (deleted == DELETE_BATCH_SIZE);
    }
}
