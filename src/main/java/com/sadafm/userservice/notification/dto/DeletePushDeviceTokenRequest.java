package com.sadafm.userservice.notification.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/** Deletes a Firebase Cloud Messaging device token. */
@Serdeable.Deserializable
public record DeletePushDeviceTokenRequest(
        @NotBlank @Size(min = 10, max = 4096) String token) {
}
