package com.sadafm.userservice.learning.service;

import com.sadafm.userservice.learning.domain.NotebookEntry;
import com.sadafm.userservice.learning.dto.NotebookEntryRequest;
import com.sadafm.userservice.learning.dto.NotebookEntryResponse;
import com.sadafm.userservice.learning.repository.NotebookEntryRepository;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.text.TextSanitizer;
import io.micronaut.core.annotation.Nullable;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor
public class NotebookService {
    private static final int MAX_ENTRIES = 200;

    private final NotebookEntryRepository repository;

    public List<NotebookEntryResponse> list(UUID userId) {
        requireUser(userId);
        return repository.findByUserIdOrderBySavedAtDescIdAsc(userId).stream().map(NotebookService::response).toList();
    }

    @Transactional
    public NotebookEntryResponse upsert(UUID userId, String id, NotebookEntryRequest request) {
        lockUser(userId);
        String word = requiredSingleLine(request.word());
        String clue = optionalMultiLine(request.clue());
        String categoryLabel = optionalSingleLine(request.categoryLabel());
        String personalNote = optionalMultiLine(request.personalNote());
        String languageCode = optionalSingleLine(request.languageCode());
        boolean createOnly = Boolean.TRUE.equals(request.createOnly());
        if (createOnly && request.expectedRevision() != null) {
            throw ProblemType.INVALID_INPUT.because("Choose create-only or conditional edit");
        }
        NotebookEntry requested = repository.findByUserIdAndId(userId, id).orElse(null);
        // The check happens under the same user-row lock as edit, review and delete.
        if (request.expectedRevision() != null &&
                (requested == null || !requested.revision().equals(request.expectedRevision()))) {
            throw ProblemType.NOTEBOOK_ENTRY_CHANGED.because("The notebook entry changed or was removed");
        }
        if (createOnly && requested != null) {
            return response(requested);
        }
        NotebookEntry existing = findExistingEntry(userId, id, word, requested);
        if (createOnly && existing != null) {
            return response(existing);
        }
        if (existing == null && repository.countByUserId(userId) >= MAX_ENTRIES) {
            throw ProblemType.NOTEBOOK_LIMIT_REACHED.because("Your notebook can contain up to " + MAX_ENTRIES + " entries");
        }

        Instant savedAt = existing == null
                ? timestamp(request.savedAt(), Instant.now())
                : existing.savedAt();
        Instant reviewedAt = existing != null && !existing.id().equals(id) && request.reviewedAt() == null
                ? existing.reviewedAt()
                : timestampOrNull(request.reviewedAt());
        NotebookEntry entry = new NotebookEntry(existing == null ? id : existing.id(), userId, word, clue,
                categoryLabel, personalNote, languageCode, savedAt, reviewedAt, UUID.randomUUID());
        if (existing == null) {
            return response(repository.save(entry));
        }
        repository.updateEntry(userId, entry.id(), entry.word(), entry.clue(), entry.categoryLabel(),
                entry.personalNote(), entry.languageCode(), entry.savedAt(), entry.reviewedAt(), entry.revision());
        return response(entry);
    }

    @Transactional
    public NotebookEntryResponse review(UUID userId, String id) {
        lockUser(userId);
        NotebookEntry entry = repository.findByUserIdAndId(userId, id)
                .orElseThrow(() -> ProblemType.NOTEBOOK_ENTRY_NOT_FOUND.because("Notebook entry not found"));
        NotebookEntry updated = entry.reviewedAt(Instant.now());
        repository.updateEntry(userId, updated.id(), updated.word(), updated.clue(), updated.categoryLabel(),
                updated.personalNote(), updated.languageCode(), updated.savedAt(), updated.reviewedAt(), updated.revision());
        return response(updated);
    }

    @Transactional
    public void delete(UUID userId, String id) {
        lockUser(userId);
        repository.deleteByUserIdAndId(userId, id);
    }

    @Nullable
    private NotebookEntry findExistingEntry(UUID userId, String id, String word, @Nullable NotebookEntry requested) {
        String exceptId = requested == null ? "" : requested.id();
        String duplicateId = repository.findDuplicateId(userId, word, exceptId).orElse(null);
        if (requested != null && duplicateId != null) {
            throw ProblemType.NOTEBOOK_WORD_DUPLICATE.because("That word or phrase is already in your notebook");
        }
        if (requested != null || duplicateId == null) {
            return requested;
        }
        return repository.findByUserIdAndId(userId, duplicateId).orElseThrow();
    }

    private void lockUser(UUID userId) {
        repository.lockUser(userId).orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("Profile not found"));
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
        return epochMillis == null || epochMillis <= 0 ? fallback : Instant.ofEpochMilli(epochMillis);
    }

    @Nullable
    private static Instant timestampOrNull(@Nullable Long epochMillis) {
        return epochMillis == null || epochMillis <= 0 ? null : Instant.ofEpochMilli(epochMillis);
    }

    private static NotebookEntryResponse response(NotebookEntry entry) {
        return new NotebookEntryResponse(entry.id(), entry.word(), entry.clue(), entry.categoryLabel(),
                entry.personalNote(), entry.languageCode(), entry.savedAt().toEpochMilli(),
                entry.reviewedAt() == null ? null : entry.reviewedAt().toEpochMilli(), entry.revision());
    }
}
