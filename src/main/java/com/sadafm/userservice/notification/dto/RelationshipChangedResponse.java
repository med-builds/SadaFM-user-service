package com.sadafm.userservice.notification.dto;

import io.micronaut.serde.annotation.Serdeable;

import java.util.UUID;

/**
 * Realtime follow-state sync over the notification SSE stream (event name
 * {@code relationship}), sent to every session of both users so follow
 * buttons update instantly on any device. Perspective of the receiver:
 * {@code following} = receiver follows {@code userId},
 * {@code followsMe} = {@code userId} follows receiver.
 */
@Serdeable.Serializable
public record RelationshipChangedResponse(UUID userId, boolean following, boolean followsMe) {
}
