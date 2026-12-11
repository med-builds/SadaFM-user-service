package com.sadafm.userservice.profile.domain;

import io.micronaut.data.annotation.AutoPopulated;
import io.micronaut.data.annotation.Id;
import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.data.annotation.MappedEntity;

import java.util.UUID;

/** One weekly window when a user is usually free to talk; {@code dayOfWeek} is ISO-8601 (1 = Monday). */
@MappedEntity(value = "user_availability", schema = UserConstants.SCHEMA)
public record UserAvailability(
        @Id @AutoPopulated UUID id,
        UUID userId,
        int dayOfWeek,
        AvailabilitySlot slot) {

    public static UserAvailability of(UUID userId, int dayOfWeek, AvailabilitySlot slot) {
        return new UserAvailability(null, userId, dayOfWeek, slot);
    }
}
