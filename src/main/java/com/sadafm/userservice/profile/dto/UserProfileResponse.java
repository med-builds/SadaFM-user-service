package com.sadafm.userservice.profile.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.sadafm.userservice.profile.domain.Gender;
import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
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
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable Gender gender,
        @JsonInclude(JsonInclude.Include.ALWAYS) List<Interest> interests,
        @JsonInclude(JsonInclude.Include.ALWAYS) List<LearningObjective> learningObjectives,
        @JsonInclude(JsonInclude.Include.ALWAYS) List<AvailabilityEntry> availability,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable String timezone,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable MatchExplanationResponse matchExplanation,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable DailyDiscoveryResponse dailyDiscovery,
        @JsonInclude(JsonInclude.Include.NON_NULL) @Nullable String profileRevision) {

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
                nativeLanguages, learningLanguages, createdAt, null, null, List.of(), List.of(), List.of(), null, null, null, null);
    }

    public UserProfileResponse withDailyDiscovery(DailyDiscoveryResponse value) {
        return new UserProfileResponse(id, username, displayName, bio, avatarUrl, countryCode,
                nativeLanguage, nativeLanguages, learningLanguages, createdAt, socialStats, gender,
                interests, learningObjectives, availability, timezone, matchExplanation, value, profileRevision);
    }

    public UserProfileResponse withSocialStats(SocialStatsResponse stats) {
        return new UserProfileResponse(id, username, displayName, bio, avatarUrl, countryCode,
                nativeLanguage, nativeLanguages, learningLanguages, createdAt, stats, gender,
                interests, learningObjectives, availability, timezone, matchExplanation, dailyDiscovery, profileRevision);
    }

    public UserProfileResponse withGender(@Nullable Gender value) {
        return new UserProfileResponse(id, username, displayName, bio, avatarUrl, countryCode,
                nativeLanguage, nativeLanguages, learningLanguages, createdAt, socialStats, value,
                interests, learningObjectives, availability, timezone, matchExplanation, dailyDiscovery, profileRevision);
    }

    public UserProfileResponse withMatchExplanation(@Nullable MatchExplanationResponse value) {
        return new UserProfileResponse(id, username, displayName, bio, avatarUrl, countryCode,
                nativeLanguage, nativeLanguages, learningLanguages, createdAt, socialStats, gender,
                interests, learningObjectives, availability, timezone, value, dailyDiscovery, profileRevision);
    }
    /** Only the authenticated owner's read/write response carries this token. */
    public UserProfileResponse withProfileRevision(String value) {
        return new UserProfileResponse(id, username, displayName, bio, avatarUrl, countryCode,
                nativeLanguage, nativeLanguages, learningLanguages, createdAt, socialStats, gender,
                interests, learningObjectives, availability, timezone, matchExplanation, dailyDiscovery, value);
    }
}
