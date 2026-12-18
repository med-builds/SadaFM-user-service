package com.sadafm.userservice.dm.service.impl;

import io.micronaut.http.HttpStatus;
import io.micronaut.http.exceptions.HttpStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

final class DmCursorCodec {

    private DmCursorCodec() {
    }

    record CursorPair(Instant createdAt, UUID id) {
    }

    static CursorPair decode(String cursor) {
        if (cursor == null || cursor.isBlank()) {
            return new CursorPair(null, null);
        }
        try {
            String decoded = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
            String[] parts = decoded.split("\\|");
            if (parts.length != 2) {
                throw new IllegalArgumentException("Invalid cursor");
            }
            Instant timestamp = parts[0].matches("-?\\d+")
                    ? Instant.ofEpochMilli(Long.parseLong(parts[0]))
                    : Instant.parse(parts[0]);
            return new CursorPair(timestamp, UUID.fromString(parts[1]));
        } catch (Exception ex) {
            throw new HttpStatusException(HttpStatus.BAD_REQUEST, "Invalid cursor");
        }
    }

    static String encode(Instant ts, UUID id) {
        String raw = ts + "|" + id;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }
}
