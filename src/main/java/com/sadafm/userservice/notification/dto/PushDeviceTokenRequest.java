package com.sadafm.userservice.notification.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/** Firebase Cloud Messaging device-token registration payload. */
@Serdeable.Deserializable
public record PushDeviceTokenRequest(
        @NotBlank @Size(min = 10, max = 4096)
        @Pattern(regexp = "^[A-Za-z0-9_:\\-.]+$", message = "must be an FCM registration token")
        String token,
        @Nullable @Size(max = 24) String platform) {
}
