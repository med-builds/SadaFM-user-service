package com.sadafm.userservice.profile.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.util.UUID;

@Serdeable.Serializable
public record DiscoveredUserResponse(UUID id, String username, String displayName, @Nullable String avatarUrl,
                                     @Nullable String countryCode,
                                     String nativeLanguage, boolean followedByMe,
                                     @JsonInclude(JsonInclude.Include.NON_NULL)
                                     @Nullable MatchExplanationResponse matchExplanation) {

    public DiscoveredUserResponse withMatchExplanation(@Nullable MatchExplanationResponse value) {
        return new DiscoveredUserResponse(id, username, displayName, avatarUrl, countryCode,
                nativeLanguage, followedByMe, value);
    }
}
