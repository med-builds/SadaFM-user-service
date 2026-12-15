package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.messaging.config.MessagingConstants;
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
        @NotBlank @VisibleText(multiline = true) @Size(max = MessagingConstants.MAX_TEXT_UTF16_UNITS) String text) {
}
