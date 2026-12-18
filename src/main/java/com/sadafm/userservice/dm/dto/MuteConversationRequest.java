package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;

@Serdeable
public record MuteConversationRequest(
    @Nullable Instant mutedUntil
) {}
