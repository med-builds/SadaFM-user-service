package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.domain.MessagePayload.GifSize;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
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

    @Test
    void keepsDistinctDimensionsForTheExactSelectedGifAndJpegPreview() {
        var item = item(Map.of(
                "md", Map.of("gif", Map.of("url", "https://static.klipy.com/full.gif", "width", 480, "height", 301)),
                "sm", Map.of("gif", Map.of("url", "https://static.klipy.com/small.gif", "width", 220, "height", 165)),
                "xs", Map.of("jpg", Map.of("url", "https://static.klipy.com/still.jpg", "width", 96, "height", 80))));
        var payload = KlipyLookup.parseResponse("example--Token", item).orElseThrow();
        assertEquals("https://static.klipy.com/full.gif", payload.url());
        assertEquals(new GifSize(480, 301), payload.gifSize());
        assertEquals("https://static.klipy.com/still.jpg", payload.previewUrl());
        assertEquals(new GifSize(96, 80), payload.previewSize());
    }

    @Test
    void invalidPairsAreAbsentAndDoNotBorrowDimensionsFromSiblingRenditions() {
        var item = item(Map.of(
                "md", Map.of("gif", Map.of("url", "http://static.klipy.com/unsafe.gif", "width", 480, "height", 301)),
                "sm", Map.of("gif", Map.of("url", "https://static.klipy.com/small.gif", "width", 8193, "height", 165)),
                "xs", Map.of("gif", Map.of("url", "https://static.klipy.com/other.gif", "width", 96, "height", 80),
                        "jpg", Map.of("url", "https://static.klipy.com/still.jpg", "width", 42.5))));
        var payload = KlipyLookup.parseResponse("example", item).orElseThrow();
        assertEquals("https://static.klipy.com/small.gif", payload.url());
        assertNull(payload.gifSize());
        assertEquals("https://static.klipy.com/still.jpg", payload.previewUrl());
        assertNull(payload.previewSize());
    }

    private static Map<?, ?> item(Map<String, ?> formats) {
        return Map.of("result", true, "data", Map.of("data", List.of(Map.of("slug", "example", "file", formats))));
    }
}
