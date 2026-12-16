package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.MessagingModels.MessageKind;
import com.sadafm.userservice.messaging.MessagingModels.MessagePayload.GifSize;
import com.sun.net.httpserver.HttpServer;
import io.micronaut.json.tree.JsonNode;
import io.micronaut.serde.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KlipyLookupTest {
    @Test
    void resolvedGifUsesTypedInternalMessageKind() {
        var payload = KlipyLookup.parseResponse("example", item(Map.of("md", Map.of("gif",
                Map.of("url", "https://static.klipy.com/example.gif"))))).orElseThrow();
        assertEquals(MessageKind.GIF, payload.kind());
    }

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

    @Test
    void refusesOversizedProviderBodyAndTimesOutStalledBodyAfterHeaders() throws IOException, InterruptedException {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var releaseBody = new CountDownLatch(1);
        server.createContext("/too-large", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write(new byte[131_073]);
            }
        });
        server.createContext("/stalled", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().write(1);
                exchange.getResponseBody().flush();
                try {
                    releaseBody.await(7, TimeUnit.SECONDS);
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        server.start();
        try (var client = HttpClient.newHttpClient()) {
            String origin = "http://127.0.0.1:" + server.getAddress().getPort();
            var tooLarge = HttpRequest.newBuilder(URI.create(origin + "/too-large"))
                    .timeout(Duration.ofSeconds(5)).build();
            assertThrows(IOException.class, () -> KlipyLookup.fetchBounded(client, tooLarge, Duration.ofSeconds(5)));
            var stalled = HttpRequest.newBuilder(URI.create(origin + "/stalled"))
                    .timeout(Duration.ofSeconds(1)).build();
            assertThrows(HttpTimeoutException.class, () -> KlipyLookup.fetchBounded(client, stalled, Duration.ofSeconds(1)));
        } finally {
            releaseBody.countDown();
            server.stop(0);
        }
    }

    @Test
    void directArrayAndMalformedSiblingsAreHandledWithoutScalarCoercion() throws IOException {
        var json = ObjectMapper.getDefault().readValue("""
                {"result":true,"data":[null,42,{"slug":"example","file":{"md":{"gif":{"url":7}}}},
                  {"slug":"example","file":{"md":{"gif":{"url":"https://static.klipy.com/example.gif","width":"100","height":100}}}}]}
                """.getBytes(StandardCharsets.UTF_8), JsonNode.class);
        var payload = KlipyLookup.parseResponse("example", json).orElseThrow();
        assertEquals("https://static.klipy.com/example.gif", payload.url());
        assertNull(payload.gifSize());
        assertTrue(KlipyLookup.parseResponse("example", JsonNode.from(Map.of("result", "true", "data", List.of()))).isEmpty());
    }

    private static JsonNode item(Map<String, ?> formats) {
        return JsonNode.from(Map.of("result", true, "data", Map.of("data", List.of(Map.of("slug", "example", "file", formats)))));
    }
}
