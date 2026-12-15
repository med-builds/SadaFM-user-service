package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;

@Serdeable
public record ReportMessageRequest(@NotNull Reason reason) {
    public enum Reason { SPAM, HARASSMENT, UNSAFE_CONTENT, OTHER }
}
