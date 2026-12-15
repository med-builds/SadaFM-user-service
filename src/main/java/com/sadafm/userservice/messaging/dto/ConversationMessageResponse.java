package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.messaging.domain.ConversationStatus;
import io.micronaut.serde.annotation.Serdeable;

import java.util.UUID;

@Serdeable
public record ConversationMessageResponse(
        UUID conversationId,
        ConversationStatus status,
        ChatMessageResponse message) {
}
