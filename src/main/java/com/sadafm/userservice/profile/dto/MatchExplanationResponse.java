package com.sadafm.userservice.profile.dto;

import io.micronaut.serde.annotation.Serdeable;

import java.util.List;

/**
 * Why a candidate suits the viewer: a deterministic 0-100 score and the reasons behind it, strongest first.
 * The score only ever compares candidates for the same viewer; it is not a quality rating of a person.
 */
@Serdeable.Serializable
public record MatchExplanationResponse(
        int score,
        List<MatchReasonResponse> reasons) {
}
