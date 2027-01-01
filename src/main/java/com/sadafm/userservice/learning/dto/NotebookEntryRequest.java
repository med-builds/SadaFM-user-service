package com.sadafm.userservice.learning.dto;

import com.sadafm.userservice.shared.text.VisibleText;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.UUID;

@Serdeable.Deserializable
public record NotebookEntryRequest(
        @NotBlank @VisibleText @Size(max = 120) String word,
        @Nullable @VisibleText(allowEmpty = true, multiline = true) @Size(max = 300) String clue,
        @Nullable @VisibleText(allowEmpty = true) @Size(max = 60) String categoryLabel,
        @Nullable @VisibleText(allowEmpty = true, multiline = true) @Size(max = 500) String personalNote,
        @Nullable @Pattern(regexp = "(?i)([a-z]{2,3}(-[a-z0-9]{2,8}){0,3})?") @Size(max = 40) String languageCode,
        @Nullable Long savedAt,
        @Nullable Long reviewedAt,
        @Nullable Boolean createOnly,
        @Nullable UUID expectedRevision) {
}
