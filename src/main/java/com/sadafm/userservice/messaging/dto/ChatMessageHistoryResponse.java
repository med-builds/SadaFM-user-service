package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.util.List;

@Serdeable
public record ChatMessageHistoryResponse(List<ChatMessageResponse> messages, @Nullable Long nextBeforeSequence) {
}
