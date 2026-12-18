package com.sadafm.userservice.notification.config;

import io.micronaut.context.annotation.ConfigurationProperties;
import io.micronaut.core.annotation.Nullable;

@ConfigurationProperties("firebase")
public record FcmProperties(@Nullable String serviceAccountJson) {
}
