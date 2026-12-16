package com.sadafm.userservice.messaging.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.serde.annotation.Serdeable;

import java.util.List;

@Serdeable
public record ChatMessageUpdatesResponse(
        @JsonInclude(JsonInclude.Include.ALWAYS) List<ChatMessageResponse> messages,
        boolean hasMore) {}
