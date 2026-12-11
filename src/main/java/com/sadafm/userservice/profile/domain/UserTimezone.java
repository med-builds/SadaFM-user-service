package com.sadafm.userservice.profile.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;

import java.util.UUID;

@Introspected
/** A user's stored IANA timezone, read on its own like the private gender; it is not part of the User entity. */
public record UserTimezone(UUID id, @Nullable String timezone) {
}
