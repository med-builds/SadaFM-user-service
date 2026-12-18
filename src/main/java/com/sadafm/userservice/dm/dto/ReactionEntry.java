package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import java.util.UUID;

@Serdeable
public record ReactionEntry(UUID userId, String emoji) {}
