package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.preferences.service.MessagingContactPolicy;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;

@Serdeable
public record UpdateMessagingPrivacyRequest(@NotNull MessagingContactPolicy contactPolicy) {}
