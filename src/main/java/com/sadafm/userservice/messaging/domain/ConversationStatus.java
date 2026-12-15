package com.sadafm.userservice.messaging.domain;

import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public enum ConversationStatus {
    ACTIVE,
    PENDING,
    CLOSED,
    RESTRICTED
}
