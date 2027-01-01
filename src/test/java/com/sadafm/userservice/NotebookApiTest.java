package com.sadafm.userservice;

import com.sadafm.userservice.learning.domain.NotebookEntry;
import com.sadafm.userservice.learning.repository.NotebookEntryRepository;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class NotebookApiTest extends ApiTestBase {
    private static final String PATH = "/api/v1/users/me/notebook";

    @Inject
    NotebookEntryRepository repository;

    @Test
    void entriesArePrivateAndPersistAcrossRequests() {
        register("alice");
        register("bob");

        Map<String, Object> saved = put("alice", "word-1", Map.of(
                "word", "break the ice",
                "clue", "To make people comfortable",
                "categoryLabel", "Room comment",
                "personalNote", "Use this at the start of a conversation",
                "languageCode", "en",
                "savedAt", 1_700_000_000_000L));

        assertEquals("word-1", saved.get("id"));
        assertEquals("break the ice", saved.get("word"));
        assertEquals(1_700_000_000_000L, saved.get("savedAt"));
        assertEquals(List.of(saved), getList(PATH, "alice"));
        assertEquals(List.of(), getList(PATH, "bob"));

        var response = send(HttpRequest.GET(PATH), "alice");
        assertEquals("private, no-store", response.getHeaders().get(HttpHeaders.CACHE_CONTROL));
        assertEquals(HttpHeaders.AUTHORIZATION, response.getHeaders().get(HttpHeaders.VARY));
    }

    @Test
    void updatesPreserveSavedDateAndReviewUsesServerTimestamp() {
        register("alice");
        Map<String, Object> created = put("alice", "word-1", Map.of("word", "Eventually", "clue", "After some time", "savedAt", 1_700_000_000_000L));

        Map<String, Object> updated = put("alice", "word-1", Map.of("word", "Eventually", "clue", "After a while", "personalNote", "Updated"));
        assertEquals(created.get("savedAt"), updated.get("savedAt"));
        assertNull(updated.get("reviewedAt"));

        Map<String, Object> reviewed = post(PATH + "/word-1/review", "alice", "");
        assertNotNull(reviewed.get("reviewedAt"));
        assertEquals("After a while", reviewed.get("clue"));
    }

    @Test
    void duplicatePhrasesAreCanonicalizedOnImportAndEditsCannotDuplicate() {
        register("alice");
        put("alice", "legacy-1", Map.of("word", "Hello there", "clue", "First"));
        Map<String, Object> imported = put("alice", "legacy-2", Map.of("word", "  HELLO THERE  ", "clue", "Second"));

        assertEquals("legacy-1", imported.get("id"));
        assertEquals(1, getList(PATH, "alice").size());
        assertEquals("Second", imported.get("clue"));

        put("alice", "word-2", Map.of("word", "Good morning", "clue", "Greeting"));
        assertProblem(HttpStatus.CONFLICT, "notebook-word-duplicate", () -> put("alice", "word-2", Map.of("word", "hello there", "clue", "Edit")));
    }

    @Test
    void duplicateDetectionUsesPostgresCaseFoldingForUnicodeWords() {
        register("alice");
        put("alice", "ascii-i", Map.of("word", "i", "clue", "First"));

        Map<String, Object> imported = put("alice", "dotted-i", Map.of("word", "İ", "clue", "Updated"));

        assertEquals("ascii-i", imported.get("id"));
        assertEquals("Updated", imported.get("clue"));
        assertEquals(1, getList(PATH, "alice").size());
    }

    @Test
    void createOnlyReturnsExistingEntryWithoutReplacingNotesOrReview() {
        register("alice");
        var original = put("alice", "first", Map.of("word", "Hello", "clue", "Original", "personalNote", "Private note"));
        var reviewed = post(PATH + "/first/review", "alice", "");
        var duplicate = put("alice", "second", Map.of("word", " HELLO ", "clue", "New", "createOnly", true));
        assertEquals(reviewed, duplicate);
        assertEquals(original.get("savedAt"), duplicate.get("savedAt"));
        assertEquals("Private note", duplicate.get("personalNote"));
        assertEquals(1, getList(PATH, "alice").size());
    }

    @Test
    void conditionalEditRejectsConcurrentReviewAndDeletedEntry() {
        register("alice");
        var initial = put("alice", "entry", Map.of("word", "Hello", "clue", "Original"));
        var updated = put("alice", "entry", Map.of("word", "Hello", "clue", "Changed", "expectedRevision", initial.get("revision")));
        assertNotEquals(initial.get("revision"), updated.get("revision"));
        post(PATH + "/entry/review", "alice", "");
        assertProblem(HttpStatus.CONFLICT, "notebook-entry-changed", () ->
                put("alice", "entry", Map.of("word", "Hello", "clue", "Stale", "expectedRevision", updated.get("revision"))));
        assertEquals("Changed", getList(PATH, "alice").getFirst().get("clue"));
        send(HttpRequest.DELETE(PATH + "/entry"), "alice");
        assertProblem(HttpStatus.CONFLICT, "notebook-entry-changed", () ->
                put("alice", "entry", Map.of("word", "Hello", "expectedRevision", updated.get("revision"))));
        assertEquals(List.of(), getList(PATH, "alice"));
        var recreated = put("alice", "entry", Map.of("word", "Hello", "clue", "Recreated", "createOnly", true));
        assertNotEquals(updated.get("revision"), recreated.get("revision"));
        assertProblem(HttpStatus.CONFLICT, "notebook-entry-changed", () ->
                put("alice", "entry", Map.of("word", "Hello", "clue", "Stale", "expectedRevision", updated.get("revision"))));
    }

    @Test
    void notebookLimitBlocksNewEntriesButAllowsUpdates() {
        register("alice");
        Instant savedAt = Instant.now();
        List<NotebookEntry> entries = new ArrayList<>(200);
        for (int index = 0; index < 200; index++) {
            entries.add(new NotebookEntry("entry-" + index, id("alice"), "word " + index, "", null, null, null, savedAt, null));
        }
        repository.saveAll(entries);

        assertProblem(HttpStatus.UNPROCESSABLE_ENTITY, "notebook-limit-reached",
                () -> put("alice", "new-word", Map.of("word", "A new word")));
        Map<String, Object> updated = put("alice", "entry-0", Map.of("word", "Updated word"));

        assertEquals("Updated word", updated.get("word"));
        assertEquals(200, getList(PATH, "alice").size());
    }

    @Test
    void emptyLanguageCodeClearsTheOptionalNotebookLanguage() {
        register("alice");
        put("alice", "word-1", Map.of("word", "Hello", "languageCode", "en"));

        Map<String, Object> updated = put("alice", "word-1", Map.of("word", "Hello", "languageCode", ""));

        assertNull(updated.get("languageCode"));
    }

    @Test
    void deletesAreIdempotentAndCannotDeleteAnotherUsersEntry() {
        register("alice");
        register("bob");
        put("alice", "word-1", Map.of("word", "To break the ice", "clue", "Start a conversation"));

        send(HttpRequest.DELETE(PATH + "/word-1"), "bob");
        assertEquals(1, getList(PATH, "alice").size());
        var deleted = send(HttpRequest.DELETE(PATH + "/word-1"), "alice");
        assertEquals(HttpStatus.NO_CONTENT, deleted.status());
        assertEquals("private, no-store", deleted.getHeaders().get(HttpHeaders.CACHE_CONTROL));
        assertEquals(HttpHeaders.AUTHORIZATION, deleted.getHeaders().get(HttpHeaders.VARY));
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.DELETE(PATH + "/word-1"), "alice").status());
        assertEquals(List.of(), getList(PATH, "alice"));
    }

    @Test
    void validatesWordsAndRequiresAnExistingProfile() {
        register("alice");
        assertProblem(HttpStatus.BAD_REQUEST, null, () -> put("alice", "word-1", Map.of("word", "  ", "clue", "Empty")));
        assertProblem(HttpStatus.NOT_FOUND, "user-not-found", () -> getList(PATH, "ghost"));
        assertProblem(HttpStatus.NOT_FOUND, "notebook-entry-not-found", () -> post(PATH + "/missing/review", "alice", ""));
    }

    private Map<String, Object> put(String user, String entryId, Object body) {
        return http.retrieve(withDpop(HttpRequest.PUT(PATH + "/" + entryId, body), user), MAP);
    }
}
