package com.sadafm.userservice.profile.dto;

import com.sadafm.userservice.shared.text.VisibleText;
import com.sadafm.userservice.profile.domain.Gender;
import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
import com.sadafm.userservice.profile.service.ProfileDetailsService;
import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.List;

/**
 * A partial update: a field that is absent keeps its value. {@code bio}, {@code avatarUrl}, and {@code countryCode} are optional, so an
 * empty string clears them. The username can be changed, but only once in a while (see {@code user.username-change-interval}).
 *
 * <p>{@code learningLanguages} replaces the whole list of languages being learned when it is present (an empty list clears it) and leaves
 * it alone when it is absent. It is applied with the rest, in one transaction: either everything changes or nothing does, and a language
 * can move between native and learning in the same request.
 */
@Serdeable.Deserializable
public record UpdateProfileRequest(
        @Nullable @Size(min = 1, max = 50) @VisibleText(message = "must not be blank") String displayName,
        @Nullable @Size(max = 300) @VisibleText(allowEmpty = true, multiline = true) String bio,
        @Nullable @Size(max = 500) @Pattern(regexp = UserConstants.AVATAR_PATTERN, message = "must be an https URL or an app path such as /avatars/a.svg") String avatarUrl,
        @Nullable @Pattern(regexp = UserConstants.OPTIONAL_COUNTRY_PATTERN, message = "must be an ISO 3166-1 alpha-2 code such as MA") String countryCode,
        @Nullable @Pattern(regexp = UserConstants.LANGUAGE_PATTERN, message = "must be a language tag such as ar or pt-BR") String nativeLanguage,
        @Nullable @Size(max = UserConstants.MAX_LEARNING_LANGUAGES, message = UserConstants.LEARNING_LIMIT_MESSAGE)
        List<@NotNull @Valid LearningLanguageRequest> learningLanguages,
        @Nullable @Pattern(regexp = UserConstants.USERNAME_PATTERN, message = "must be 3-30 lowercase letters, digits, '_' or '.'") String username,
        @Nullable Gender gender,
        @Nullable @Size(max = ProfileDetailsService.MAX_INTERESTS) List<@NotNull Interest> interests,
        @Nullable @Size(max = ProfileDetailsService.MAX_OBJECTIVES) List<@NotNull LearningObjective> learningObjectives,
        @Nullable @Size(max = ProfileDetailsService.MAX_AVAILABILITY_ENTRIES) List<@NotNull @Valid AvailabilityEntry> availability,
        @Nullable @Size(max = 64) String timezone,
        @Nullable @Pattern(regexp = "[0-9a-f]{64}") String expectedRevision) {
}
