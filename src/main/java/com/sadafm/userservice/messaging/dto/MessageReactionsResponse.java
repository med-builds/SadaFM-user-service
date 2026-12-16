package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;

import java.util.List;

@Serdeable
public record MessageReactionsResponse(List<MessageReactionSummary> reactions) {}
