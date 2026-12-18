package com.sadafm.userservice.dm.dto;

import com.sadafm.userservice.dm.domain.MessageKind;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import java.util.UUID;

@Serdeable
public record ReplyPreview(UUID messageId, @Nullable UUID senderId, @Nullable MessageKind kind,
    @Nullable String snippet, boolean deleted) {}
