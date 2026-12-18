package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.util.UUID;

@Serdeable
public record VoiceUploadGrant(
    UUID conversationId,
    String mediaObjectKey,
    String uploadUrl,
    Instant expiresAt
) {}
