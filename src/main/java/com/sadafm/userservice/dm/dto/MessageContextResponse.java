package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import java.util.List;
import java.util.UUID;

@Serdeable
public record MessageContextResponse(UUID anchorMessageId, List<MessageResponse> items,
    boolean hasOlder, @Nullable String olderCursor, boolean hasNewer, @Nullable String newerCursor) {}
