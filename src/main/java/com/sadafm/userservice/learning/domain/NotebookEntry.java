package com.sadafm.userservice.learning.domain;

import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;

import java.time.Instant;
import java.util.UUID;

@MappedEntity(value = "word_notebook_entries", schema = UserConstants.SCHEMA)
public record NotebookEntry(
        @Id String id,
        UUID userId,
        String word,
        String clue,
        @Nullable String categoryLabel,
        @Nullable String personalNote,
        @Nullable String languageCode,
        Instant savedAt,
        @Nullable Instant reviewedAt,
        UUID revision) {

    public NotebookEntry(String id, UUID userId, String word, String clue, @Nullable String categoryLabel,
                         @Nullable String personalNote, @Nullable String languageCode, Instant savedAt,
                         @Nullable Instant reviewedAt) {
        this(id, userId, word, clue, categoryLabel, personalNote, languageCode, savedAt, reviewedAt, UUID.randomUUID());
    }

    public NotebookEntry reviewedAt(Instant value) {
        return new NotebookEntry(id, userId, word, clue, categoryLabel, personalNote, languageCode, savedAt, value, UUID.randomUUID());
    }
}
