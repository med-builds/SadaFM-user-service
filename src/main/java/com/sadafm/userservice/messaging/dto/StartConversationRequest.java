package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.shared.text.VisibleText;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

@Serdeable
public record StartConversationRequest(
        @NotNull UUID recipientId,
        @NotNull UUID clientMessageId,
        @NotBlank @VisibleText(multiline = true) @Size(max = 16000) String text) {
}
