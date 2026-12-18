package com.sadafm.userservice.shared.security;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.core.annotation.Nullable;

@ConfigurationProperties("notifications")
public record InternalServiceAuthProperties(
        @Nullable String internalSecret,
        @Nullable String previousInternalSecret) {
}
