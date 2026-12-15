package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

/** Account identifiers from the trusted Matrix runtime, never the message content. */
@Serdeable
public record ChatAdmissionRequest(@NotNull UUID sender, @NotNull UUID recipient) {
}
