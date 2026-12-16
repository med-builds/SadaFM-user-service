package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public record MessagingNotificationPreviewResponse(
        String senderName, @Nullable String senderAvatarUrl, @Nullable String text, @Nullable Integer durationMs) {}
