package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;

@Serdeable
public record VoiceUploadRequest(
    @NotBlank String contentType,
    long sizeBytes,
    int durationMs
) {}
