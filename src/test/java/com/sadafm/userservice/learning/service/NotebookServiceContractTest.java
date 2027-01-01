package com.sadafm.userservice.learning.service;

import com.sadafm.userservice.learning.domain.NotebookEntry;
import com.sadafm.userservice.learning.dto.NotebookEntryRequest;
import com.sadafm.userservice.learning.repository.NotebookEntryRepository;
import org.junit.jupiter.api.Test;
import org.zalando.problem.ThrowableProblem;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Runs the actual service logic without a database; HTTP/transaction coverage lives in NotebookApiTest. */
class NotebookServiceContractTest {
    private final UUID user = UUID.randomUUID();
    private final Map<String, NotebookEntry> entries = new HashMap<>();
    private final NotebookEntryRepository repository = (NotebookEntryRepository) Proxy.newProxyInstance(
            NotebookEntryRepository.class.getClassLoader(), new Class<?>[]{NotebookEntryRepository.class},
            (proxy, method, args) -> switch (method.getName()) {
                case "lockUser" -> Optional.of(user);
                case "findByUserIdAndId" -> Optional.ofNullable(entries.get(args[1]));
                case "findDuplicateId" -> entries.values().stream()
                        .filter(entry -> !entry.id().equals(args[2]) &&
                                entry.word().strip().toLowerCase(Locale.ROOT).equals(
                                        ((String) args[1]).strip().toLowerCase(Locale.ROOT)))
                        .map(NotebookEntry::id).findFirst();
                case "countByUserId" -> (long) entries.size();
                case "save" -> {
                    NotebookEntry entry = (NotebookEntry) args[0];
                    entries.put(entry.id(), entry);
                    yield entry;
                }
                case "updateEntry" -> {
                    NotebookEntry entry = new NotebookEntry((String) args[1], (UUID) args[0], (String) args[2],
                            (String) args[3], (String) args[4], (String) args[5], (String) args[6],
                            (Instant) args[7], (Instant) args[8], (UUID) args[9]);
                    entries.put(entry.id(), entry);
                    yield 1;
                }
                case "deleteByUserIdAndId" -> entries.remove(args[1]) == null ? 0 : 1;
                default -> throw new UnsupportedOperationException(method.getName());
            });
    private final NotebookService service = new NotebookService(repository);

    private static NotebookEntryRequest request(String word, String clue, String note,
                                                Boolean createOnly, UUID expectedRevision) {
        return new NotebookEntryRequest(word, clue, null, note, "en", null, null, createOnly, expectedRevision);
    }

    @Test
    void duplicateCreateOnlyIsAReadOfExistingEntryNotAnOverwrite() {
        service.upsert(user, "one", request("Hello", "Original", "My note", true, null));
        var reviewed = service.review(user, "one");
        var result = service.upsert(user, "two", request("HELLO", "Replacement", "Lost note", true, null));
        assertEquals(reviewed, result);
        assertEquals(1, entries.size());
        assertEquals(reviewed, service.upsert(user, "one", request("Hello", "Retry", "", true, null)));
    }

    @Test
    void onlyTheObservedRevisionCanBeEditedAndReviewChangesIt() {
        var initial = service.upsert(user, "one", request("Hello", "", "", true, null));
        var edited = service.upsert(user, "one", request("Hello", "Edit", "", null, initial.revision()));
        assertNotEquals(initial.revision(), edited.revision());
        var reviewed = service.review(user, "one");
        assertNotEquals(edited.revision(), reviewed.revision());
        var failure = assertThrows(ThrowableProblem.class, () ->
                service.upsert(user, "one", request("Hello", "Stale edit", "", null, edited.revision())));
        assertTrue(failure.getType().toString().endsWith("notebook-entry-changed"));
        assertEquals("Edit", entries.get("one").clue());
        assertEquals(reviewed.revision(), entries.get("one").revision());
    }

    @Test
    void deletingAndRecreatingTheSameIdDoesNotReuseTheRevision() {
        var initial = service.upsert(user, "one", request("Hello", "", "", true, null));
        service.delete(user, "one");
        assertThrows(ThrowableProblem.class, () ->
                service.upsert(user, "one", request("Hello", "", "", null, initial.revision())));
        assertTrue(entries.isEmpty());
        var recreated = service.upsert(user, "one", request("Hello", "New", "", true, null));
        assertNotEquals(initial.revision(), recreated.revision());
        assertThrows(ThrowableProblem.class, () ->
                service.upsert(user, "one", request("Hello", "Stale", "", null, initial.revision())));
        assertEquals("New", entries.get("one").clue());
    }

    @Test
    void legacyImportStillKeepsItsExistingCanonicalId() {
        service.upsert(user, "one", request("Hello", "First", "", null, null));
        var imported = service.upsert(user, "two", request("HELLO", "Second", "", null, null));
        assertEquals("one", imported.id());
        assertEquals("Second", imported.clue());
    }
}
