package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;

@Serdeable
public record EditChatMessageResponse(Instant editedAt) {}
