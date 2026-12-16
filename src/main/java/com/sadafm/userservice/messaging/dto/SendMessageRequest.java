package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.shared.text.VisibleText;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

@Serdeable
public record SendMessageRequest(
        @NotNull UUID clientMessageId,
        @NotBlank @VisibleText(multiline = true) @Size(max = MessagingConstants.MAX_TEXT_LENGTH) String text,
        @Nullable UUID replyToMessageId) {
    public SendMessageRequest(UUID clientMessageId, String text) {
        this(clientMessageId, text, null);
    }
}
