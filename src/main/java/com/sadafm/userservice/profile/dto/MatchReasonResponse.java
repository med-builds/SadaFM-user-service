package com.sadafm.userservice.profile.dto;

import io.micronaut.serde.annotation.Serdeable;

import java.util.List;

/**
 * One human-readable reason two people suit each other, as a stable code plus the values the frontend
 * interpolates into a sentence (language codes, shared interest codes, overlap hours as a string).
 * Codes: NATIVE_TARGET_MATCH, TARGET_NATIVE_MATCH, SIMILAR_LEVEL, SHARED_INTERESTS,
 * SHARED_OBJECTIVES, AVAILABILITY_OVERLAP.
 */
@Serdeable.Serializable
public record MatchReasonResponse(
        String code,
        List<String> values) {
}
