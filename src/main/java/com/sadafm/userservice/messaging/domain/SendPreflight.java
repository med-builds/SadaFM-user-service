package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;

import java.util.UUID;

/** Advisory snapshot only; the send transaction still locks and rechecks authorization. */
@Introspected
public record SendPreflight(UUID id, UUID userLow, UUID userHigh, ConversationStatus status,
                            boolean senderActive, boolean recipientActive, MessagingContactPolicy contactPolicy,
                            boolean mutual, boolean blocked, boolean retry) {

    public ConversationRow conversation() {
        return new ConversationRow(id, userLow, userHigh, status);
    }
}
