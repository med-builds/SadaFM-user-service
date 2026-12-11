package com.sadafm.userservice.notification.config;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.bind.annotation.Bindable;

import java.time.Duration;

/** Tunables and secrets for notifications, SSE streaming, deduplication, and FCM push. */
@ConfigurationProperties("notifications")
public record NotificationProperties(
        @Nullable String internalSecret,
        @Nullable String previousInternalSecret,
        @Bindable(defaultValue = "16") int maxPushConcurrency,
        @Bindable(defaultValue = "PT30M") Duration dedupHostLiveTtl,
        @Bindable(defaultValue = "PT5M") Duration dedupDirectInviteTtl,
        @Bindable(defaultValue = "PT24H") Duration dedupNewFollowerTtl,
        @Bindable(defaultValue = "PT10M") Duration dedupCommentTtl,
        @Bindable(defaultValue = "PT25S") Duration sseHeartbeatInterval,
        @Bindable(defaultValue = "14") int retentionReadDays,
        @Bindable(defaultValue = "30") int retentionUnreadDays) {
}
