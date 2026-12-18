package com.sadafm.userservice.dm.service.impl;

import com.sadafm.userservice.dm.domain.MessageKind;

import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;
import java.net.URI;
import java.util.Locale;
import java.util.Set;

final class DmTextSanitizer {
    private DmTextSanitizer() {}

    static String cleanText(String raw, int maxLen) {
        if (raw == null) return null;
        String stripped = raw.replaceAll("[\\p{Cntrl}\\u200B-\\u200F\\u202A-\\u202E\\u2066-\\u2069]", "")
                             .trim();
        if (stripped.isEmpty()) return null;
        return stripped.length() > maxLen ? stripped.substring(0, maxLen) : stripped;
    }

    static String validateKlipyUrl(String rawUrl, Set<String> allowedHosts) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "GIF mediaUrl is required");
        }
        final URI uri;
        try {
            uri = URI.create(rawUrl.trim());
        } catch (IllegalArgumentException ex) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Invalid GIF URL");
        }
        if (!"https".equalsIgnoreCase(uri.getScheme())) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "GIF URL must use https");
        }
        String host = uri.getHost();
        if (host == null) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "GIF URL missing host");
        }
        String normalizedHost = host.toLowerCase(Locale.ROOT);
        boolean allowed = allowedHosts.stream().anyMatch(h ->
            normalizedHost.equals(h) || normalizedHost.endsWith("." + h)
        );
        if (!allowed) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "GIF host is not allowlisted");
        }
        return uri.toString();
    }

    static String preview(MessageKind kind, String body, Integer durationMs) {
        String raw = switch (kind) {
            case TEXT -> body == null ? "" : body;
            case CORRECTION -> body == null ? "Correction" : "Correction: " + body;
            case GIF -> "GIF";
            case ROOM_INVITE -> body == null ? "Room invitation" : body;
            case VOICE_NOTE -> {
                int sec = durationMs == null ? 0 : Math.max(1, Math.round(durationMs / 1000f));
                yield "Voice note · " + (sec / 60) + ":" + String.format(Locale.ROOT, "%02d", sec % 60);
            }
        };
        return raw.length() > 160 ? raw.substring(0, 157) + "..." : raw;
    }
}
