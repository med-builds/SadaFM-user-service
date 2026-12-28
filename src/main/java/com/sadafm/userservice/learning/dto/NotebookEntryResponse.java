package com.sadafm.userservice.learning.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.util.UUID;

@Serdeable
public record NotebookEntryResponse(
        String id,
        String word,
        String clue,
        @Nullable String categoryLabel,
        @Nullable String personalNote,
        @Nullable String languageCode,
        long savedAt,
        @Nullable Long reviewedAt,
        UUID revision) {
}
