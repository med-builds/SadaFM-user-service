package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public record MessageReactionSummary(String emoji, long count, boolean reactedByMe) {}
