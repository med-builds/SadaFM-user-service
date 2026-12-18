package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

@Serdeable
public record ReadReceiptRequest(
    @NotNull UUID lastReadMessageId,
    @Nullable Boolean shareReceipt
) {}
