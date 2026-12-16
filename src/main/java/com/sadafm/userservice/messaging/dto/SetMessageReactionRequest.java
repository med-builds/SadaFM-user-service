package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

@Serdeable
public record SetMessageReactionRequest(
        @NotNull @Pattern(regexp = "❤️|👍|😂|👏|😊|🔥", message = "Choose a supported reaction") String emoji) {}
