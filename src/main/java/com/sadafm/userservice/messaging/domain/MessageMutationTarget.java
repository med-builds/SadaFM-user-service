package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;

import java.time.Instant;
import java.util.UUID;

@Introspected
public record MessageMutationTarget(UUID senderId, String kind, @Nullable String text, Instant createdAt,
                                    @Nullable Instant editedAt, boolean deleted, boolean hidden) {}
