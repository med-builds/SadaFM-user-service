package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

@Serdeable
public record EditMessageRequest(
    @NotBlank @Size(max = 1000) String body,
    @Nullable @Size(max = 300) String correctedBody
) {}
