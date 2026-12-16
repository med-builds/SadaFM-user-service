package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;

@Serdeable
public record ChatMessageActionsResponse(boolean canEdit, boolean canDeleteForMe,
                                         boolean canDeleteForEveryone, @Nullable Instant editedAt) {}
