package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.messaging.domain.MessagingContactPolicy;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;

@Serdeable
public record UpdateMessagingPrivacyRequest(@NotNull MessagingContactPolicy contactPolicy) {}
