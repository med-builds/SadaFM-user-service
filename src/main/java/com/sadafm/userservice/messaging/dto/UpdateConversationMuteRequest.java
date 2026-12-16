package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;

@Serdeable
public record UpdateConversationMuteRequest(@NotNull Duration duration) {
    @Serdeable
    public enum Duration {
        ONE_HOUR, EIGHT_HOURS, TWENTY_FOUR_HOURS, INDEFINITE, OFF
    }
}
