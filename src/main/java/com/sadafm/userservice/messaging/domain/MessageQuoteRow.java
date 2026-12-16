package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import java.util.UUID;

@Introspected
public record MessageQuoteRow(UUID messageId, UUID senderId, String kind, @Nullable String text) {}
