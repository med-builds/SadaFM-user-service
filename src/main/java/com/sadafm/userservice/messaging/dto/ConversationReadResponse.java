package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public record ConversationReadResponse(long lastReadSequence, long unreadCount) {
}
