package com.sadafm.userservice.learning.repository;

import com.sadafm.userservice.learning.domain.NotebookEntry;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.CrudRepository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
public interface NotebookEntryRepository extends CrudRepository<NotebookEntry, String> {

    @Query(value = "SELECT id FROM user_service.users WHERE id = :userId FOR UPDATE", nativeQuery = true)
    Optional<UUID> lockUser(UUID userId);

    @Query(value = "SELECT EXISTS (SELECT 1 FROM user_service.users WHERE id = :userId)", nativeQuery = true)
    boolean userExists(UUID userId);

    @Query(value = """
            SELECT * FROM user_service.word_notebook_entries
            WHERE user_id = :userId
            ORDER BY saved_at DESC, id ASC
            """, nativeQuery = true)
    List<NotebookEntry> findByUserIdOrderBySavedAtDescIdAsc(UUID userId);

    Optional<NotebookEntry> findByUserIdAndId(UUID userId, String id);

    long countByUserId(UUID userId);

    @Query(value = """
            SELECT id FROM user_service.word_notebook_entries
            WHERE user_id = :userId AND lower(btrim(word)) = lower(btrim(:word)) AND id <> :exceptId
            LIMIT 1
            """, nativeQuery = true)
    Optional<String> findDuplicateId(UUID userId, String word, String exceptId);

    @Query(value = """
            UPDATE user_service.word_notebook_entries
            SET word = :word,
                clue = :clue,
                category_label = :categoryLabel,
                personal_note = :personalNote,
                language_code = :languageCode,
                saved_at = :savedAt,
                reviewed_at = :reviewedAt,
                revision = :revision
            WHERE user_id = :userId AND id = :id
            """, nativeQuery = true)
    int updateEntry(UUID userId, String id, String word, String clue, @Nullable String categoryLabel,
                    @Nullable String personalNote, @Nullable String languageCode, Instant savedAt,
                    @Nullable Instant reviewedAt, UUID revision);

    int deleteByUserIdAndId(UUID userId, String id);
}
