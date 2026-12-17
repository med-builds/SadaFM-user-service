package com.sadafm.userservice.shared.security;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.context.annotation.Value;
import jakarta.inject.Singleton;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

@Singleton
public class InternalServiceAuthorization {
    private final String current;
    private final String previous;

    InternalServiceAuthorization(@Value("${notifications.internal-secret:}") String current,
                                 @Value("${notifications.previous-internal-secret:}") String previous) {
        this.current = current;
        this.previous = previous;
    }

    public boolean configured() {
        return configured(current) || configured(previous);
    }

    public boolean authorized(@Nullable String provided) {
        return configured(provided) && (matches(provided, current)
                || matches(provided, previous));
    }

    private static boolean configured(@Nullable String secret) {
        return secret != null && !secret.isBlank();
    }

    private static boolean matches(String provided, @Nullable String expected) {
        return configured(expected) && MessageDigest.isEqual(
                provided.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8));
    }
}
