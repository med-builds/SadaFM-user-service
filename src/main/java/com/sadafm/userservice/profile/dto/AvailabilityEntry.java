package com.sadafm.userservice.profile.dto;

import com.sadafm.userservice.profile.domain.AvailabilitySlot;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/** One weekly availability window, used in both directions. {@code dayOfWeek} is ISO-8601 (1 = Monday). */
@Serdeable
public record AvailabilityEntry(
        @Min(1) @Max(7) int dayOfWeek,
        @NotNull AvailabilitySlot slot) {
}
