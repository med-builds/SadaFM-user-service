package com.sadafm.userservice.messaging.dto;

import com.sadafm.userservice.messaging.domain.MessagingContactPolicy;
import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public record MessagingPrivacyResponse(boolean eligible, MessagingContactPolicy contactPolicy) {}
