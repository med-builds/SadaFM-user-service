package com.sadafm.userservice.notification.domain;

import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;

import java.time.Instant;
import java.util.UUID;

/** Firebase Cloud Messaging device token stored in {@code notifications_schema.push_device_tokens}. */
@MappedEntity(value = "push_device_tokens", schema = UserConstants.NOTIFICATIONS_SCHEMA)
public record PushDeviceToken(
        @Id UUID id,
        UUID userId,
        String token,
        @Nullable String platform,
        Instant createdAt,
        Instant updatedAt) {
}
