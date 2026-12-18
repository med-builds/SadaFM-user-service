package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.util.UUID;

@Serdeable
public record VoicePlaybackGrant(
    UUID messageId,
    String playbackUrl,
    Instant expiresAt
) {}
