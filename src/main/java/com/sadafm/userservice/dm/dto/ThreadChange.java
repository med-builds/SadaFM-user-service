package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.util.UUID;

@Introspected
@Serdeable
public record ThreadChange(long sequence, String kind, @Nullable UUID messageId) {}
