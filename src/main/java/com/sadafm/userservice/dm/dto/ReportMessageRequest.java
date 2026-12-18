package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

@Serdeable
public record ReportMessageRequest(
    @NotBlank @Size(max = 64) String reason
) {}
