package com.sadafm.userservice.learning.service;

import com.sadafm.userservice.learning.domain.NotebookEntry;
import com.sadafm.userservice.learning.dto.NotebookEntryRequest;
import com.sadafm.userservice.learning.dto.NotebookEntryResponse;
import com.sadafm.userservice.learning.repository.NotebookEntryRepository;
import com.sadafm.userservice.profile.config.TextSanitizer;
import com.sadafm.userservice.shared.config.ProblemType;
import io.micronaut.core.annotation.Nullable;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor
public class NotebookService {
    private static final int MAX_ENTRIES = 200;

    private final NotebookEntryRepository repository;
    @Transactional
    public List<NotebookEntryResponse> list(UUID userId) {
        requireUser(userId);
        return repository.findByUserIdOrderBySavedAtDescIdAsc(userId).stream().map(NotebookService::response).toList();
    }

    @Transactional
    public NotebookEntryResponse upsert(UUID userId, String id, NotebookEntryRequest request) {
        repository.lockUser(userId).orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("Profile not found"));
        String word = requiredSingleLine(request.word());
        String clue = optionalMultiLine(request.clue());
        String categoryLabel = optionalSingleLine(request.categoryLabel());
        String personalNote = optionalMultiLine(request.personalNote());
        String languageCode = optionalSingleLine(request.languageCode());
        var existing = repository.findByUserIdAndId(userId, id).orElse(null);
        String exceptId = existing == null ? "" : existing.id();
        String duplicateId = repository.findDuplicateId(userId, word.toLowerCase(Locale.ROOT), exceptId).orElse(null);
        if (existing != null && duplicateId != null) {
            throw ProblemType.NOTEBOOK_WORD_DUPLICATE.because("That word or phrase is already in your notebook");
        }
        NotebookEntry canonical = existing;
        if (canonical == null && duplicateId != null) {
            canonical = repository.findByUserIdAndId(userId, duplicateId).orElseThrow();
        }
        if (canonical == null && repository.countByUserId(userId) >= MAX_ENTRIES) {
            throw ProblemType.NOTEBOOK_LIMIT_REACHED.because("Your notebook can contain up to 200 entries");
        }

        Instant savedAt = canonical == null
                ? timestamp(request.savedAt(), Instant.now())
                : canonical.savedAt();
        Instant reviewedAt = canonical != null && !canonical.id().equals(id) && request.reviewedAt() == null
                ? canonical.reviewedAt()
                : timestampOrNull(request.reviewedAt());
        NotebookEntry entry = new NotebookEntry(canonical == null ? id : canonical.id(), userId, word, clue,
                categoryLabel, personalNote, languageCode, savedAt, reviewedAt);
        return response(canonical == null ? repository.save(entry) : repository.update(entry));
    }

    @Transactional
    public NotebookEntryResponse review(UUID userId, String id) {
        repository.lockUser(userId).orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("Profile not found"));
        NotebookEntry entry = repository.findByUserIdAndId(userId, id)
                .orElseThrow(() -> ProblemType.NOTEBOOK_ENTRY_NOT_FOUND.because("Notebook entry not found"));
        return response(repository.update(entry.reviewedAt(Instant.now())));
    }

    @Transactional
    public void delete(UUID userId, String id) {
        repository.lockUser(userId).orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("Profile not found"));
        repository.deleteByUserIdAndId(userId, id);
    }

    private void requireUser(UUID userId) {
        if (!repository.userExists(userId)) {
            throw ProblemType.USER_NOT_FOUND.because("Profile not found");
        }
    }

    private static String requiredSingleLine(String value) {
        String cleaned = TextSanitizer.cleanSingleLine(value);
        if (cleaned == null || cleaned.isEmpty() || !TextSanitizer.isVisible(cleaned)) {
            throw ProblemType.INVALID_INPUT.because("Word or phrase must contain visible characters");
        }
        return cleaned;
    }

    @Nullable
    private static String optionalSingleLine(@Nullable String value) {
        if (value == null) return null;
        String cleaned = TextSanitizer.cleanSingleLine(value);
        return cleaned == null || cleaned.isEmpty() ? null : cleaned;
    }

    private static String optionalMultiLine(@Nullable String value) {
        if (value == null) return "";
        String cleaned = TextSanitizer.cleanMultiLine(value);
        return cleaned == null ? "" : cleaned;
    }

    private static Instant timestamp(@Nullable Long epochMillis, Instant fallback) {
        if (epochMillis == null || epochMillis <= 0) return fallback;
        try {
            return Instant.ofEpochMilli(epochMillis);
        } catch (RuntimeException exception) {
            return fallback;
        }
    }

    @Nullable
    private static Instant timestampOrNull(@Nullable Long epochMillis) {
        return epochMillis == null || epochMillis <= 0 ? null : timestamp(epochMillis, null);
    }

    private static NotebookEntryResponse response(NotebookEntry entry) {
        return new NotebookEntryResponse(entry.id(), entry.word(), entry.clue(), entry.categoryLabel(),
                entry.personalNote(), entry.languageCode(), entry.savedAt().toEpochMilli(),
                entry.reviewedAt() == null ? null : entry.reviewedAt().toEpochMilli());
    }
}
