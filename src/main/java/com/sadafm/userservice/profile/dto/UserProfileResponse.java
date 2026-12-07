package com.sadafm.userservice.profile.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.sadafm.userservice.profile.domain.Gender;
import com.sadafm.userservice.social.dto.SocialStatsResponse;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** A profile response; gender is populated only by the authenticated owner route. */
@Serdeable.Serializable
public record UserProfileResponse(
        UUID id,
        String username,
        String displayName,
        String bio,
        String avatarUrl,
        String countryCode,
        String nativeLanguage,
        @JsonInclude(JsonInclude.Include.ALWAYS) List<String> nativeLanguages,
        @JsonInclude(JsonInclude.Include.ALWAYS) List<LanguageEntryResponse> learningLanguages,
        Instant createdAt,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable SocialStatsResponse socialStats,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable Gender gender) {

    public UserProfileResponse(
            UUID id,
            String username,
            String displayName,
            String bio,
            String avatarUrl,
            String countryCode,
            String nativeLanguage,
            List<String> nativeLanguages,
            List<LanguageEntryResponse> learningLanguages,
            Instant createdAt) {
        this(id, username, displayName, bio, avatarUrl, countryCode, nativeLanguage,
                nativeLanguages, learningLanguages, createdAt, null, null);
    }

    public UserProfileResponse withSocialStats(SocialStatsResponse stats) {
        return new UserProfileResponse(id, username, displayName, bio, avatarUrl, countryCode,
                nativeLanguage, nativeLanguages, learningLanguages, createdAt, stats, gender);
    }

    public UserProfileResponse withGender(@Nullable Gender value) {
        return new UserProfileResponse(id, username, displayName, bio, avatarUrl, countryCode,
                nativeLanguage, nativeLanguages, learningLanguages, createdAt, socialStats, value);
    }
}
