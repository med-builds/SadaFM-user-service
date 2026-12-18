package com.sadafm.userservice.dm.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import java.util.UUID;

@Introspected
public record ReplyTargetRow(UUID id, UUID senderId, @Nullable String kind, @Nullable String body,
                            @Nullable Integer voiceDurationMs) {}
