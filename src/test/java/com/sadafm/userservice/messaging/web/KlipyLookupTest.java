package com.sadafm.userservice.messaging.web;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KlipyLookupTest {
    @Test
    void matchesCanonicalAndPickerSlugs() {
        assertTrue(KlipyLookup.matchesRequestedSlug("hello-123", "hello-123"));
        assertTrue(KlipyLookup.matchesRequestedSlug("hello-123--k1spf77Je", "hello-123"));
        assertTrue(KlipyLookup.matchesRequestedSlug("hello--again--k1spf77Je", "hello--again"));
    }

    @Test
    void rejectsUnrelatedOrInvalidProviderResults() {
        assertFalse(KlipyLookup.matchesRequestedSlug("hello-123--k1spf77Je", "hello-999"));
        assertFalse(KlipyLookup.matchesRequestedSlug("hello-123--k1spf77Je--x", "hello-123"));
        assertFalse(KlipyLookup.matchesRequestedSlug("hello-123--", "hello-123"));
        assertFalse(KlipyLookup.matchesRequestedSlug("hello-123--bad_suffix", "hello-123"));
        assertFalse(KlipyLookup.matchesRequestedSlug("hello-123--" + "x".repeat(33), "hello-123"));
        assertFalse(KlipyLookup.matchesRequestedSlug("hello-123", null));
    }
}
