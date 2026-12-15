package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.preferences.service.MessagingContactPolicy;
import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public record MessagingPrivacyResponse(boolean eligible, MessagingContactPolicy contactPolicy) {}
