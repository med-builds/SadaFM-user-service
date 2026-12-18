package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

@Serdeable
public record RoomInvitation(@NotNull UUID roomId, @NotBlank @Size(max = 80) String title,
                             @NotBlank @Size(max = 10) String targetLanguage) {}
