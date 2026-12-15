package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

@Serdeable
public record AdvanceConversationReadRequest(@NotNull @Min(0) Long throughSequence) {
}
