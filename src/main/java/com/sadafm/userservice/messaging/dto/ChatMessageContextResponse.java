package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import java.util.List;
import java.util.UUID;

@Serdeable
public record ChatMessageContextResponse(List<ChatMessageResponse> messages, UUID anchorMessageId,
                                         @Nullable Long olderBeforeSequence, @Nullable Long newerAfterSequence) {}
