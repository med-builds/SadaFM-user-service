package com.sadafm.userservice.profile.web;

import com.sadafm.userservice.profile.dto.AddLanguageRequest;
import com.sadafm.userservice.profile.dto.ExpectedLanguageRole;
import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.dto.BatchProfilesRequest;
import com.sadafm.userservice.profile.dto.CreateProfileRequest;
import com.sadafm.userservice.profile.dto.DiscoveredUserResponse;
import com.sadafm.userservice.profile.dto.LanguageMatrixResponse;
import com.sadafm.userservice.profile.dto.UpdateProfileRequest;
import com.sadafm.userservice.profile.dto.UserPageResponse;
import com.sadafm.userservice.profile.dto.UserProfileResponse;
import com.sadafm.userservice.profile.dto.UserSummaryResponse;
import com.sadafm.userservice.profile.dto.UsernameAvailabilityResponse;
import com.sadafm.userservice.profile.service.DailyDiscovery;
import com.sadafm.userservice.profile.service.LanguageService;
import com.sadafm.userservice.profile.service.UserService;
import com.sadafm.userservice.shared.config.UserConstants;
import com.sadafm.userservice.shared.security.CurrentUser;
import com.sadafm.userservice.social.service.SocialGraphService;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Delete;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Patch;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.http.annotation.Status;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.authentication.Authentication;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Profiles, the language matrix and discovery. {@code me} is the caller, taken from the verified token. */
@Controller("/api/v1/users")
@Secured(SecurityRule.IS_AUTHENTICATED)
@ExecuteOn(TaskExecutors.BLOCKING)
@Validated
@RequiredArgsConstructor
class UserProfileController {

    private final UserService users;
    private final LanguageService languages;
    private final SocialGraphService graph;
    private final DailyDiscovery dailyDiscovery;

    @Post("/me")
    HttpResponse<UserProfileResponse> createProfile(@CurrentUser UUID userId, @Body @Valid CreateProfileRequest request,
                                                    @Nullable @QueryValue @Min(-840) @Max(840) Integer utcOffsetMinutes) {
        UserProfileResponse profile = users.createProfile(userId, request);
        return HttpResponse.created(withDiscovery(profile.withGender(request.gender()), utcOffsetMinutes),
                        URI.create("/api/v1/users/" + profile.id()))
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store");
    }

    @Get("/me")
    HttpResponse<UserProfileResponse> getMyProfile(@CurrentUser UUID userId,
                                     @Nullable @QueryValue @Min(-840) @Max(840) Integer utcOffsetMinutes) {
        UserProfileResponse profile = users.getProfile(userId).withSocialStats(graph.stats(userId, userId))
                .withGender(users.findGender(userId));
        return HttpResponse.ok(withDiscovery(profile, utcOffsetMinutes))
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store");
    }

    @Patch("/me")
    HttpResponse<UserProfileResponse> updateMyProfile(
            @CurrentUser UUID userId, @Body @Valid UpdateProfileRequest request,
            @Nullable @QueryValue @Min(-840) @Max(840) Integer utcOffsetMinutes) {
        UserProfileResponse profile = users.updateProfile(userId, request)
                .withGender(request.gender() == null ? users.findGender(userId) : request.gender());
        return HttpResponse.ok(withDiscovery(profile, utcOffsetMinutes))
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store");
    }

    private UserProfileResponse withDiscovery(UserProfileResponse profile, @Nullable Integer utcOffsetMinutes) {
        // Opt-in only; public profiles and existing clients keep their current payload.
        return utcOffsetMinutes == null ? profile
                : profile.withDailyDiscovery(dailyDiscovery.forProfile(profile, Instant.now(), utcOffsetMinutes));
    }

    /** Deletes the caller's account and everything that hangs off it, plus the Auth0 identity if configured. Idempotent. */
    @Delete("/me")
    @Status(HttpStatus.NO_CONTENT)
    void deleteMyAccount(@CurrentUser UUID userId, Authentication authentication) {
        String sub = authentication.getAttributes().get("sub") instanceof String s ? s : null;
        users.deleteAccount(userId, sub);
    }

    @Get("/username-available")
    UsernameAvailabilityResponse isUsernameAvailable(
            @CurrentUser UUID userId,
            @QueryValue @NotBlank @Pattern(regexp = UserConstants.USERNAME_PATTERN, message = "must be 3-30 lowercase letters, digits, '_' or '.'") String username) {
        return new UsernameAvailabilityResponse(username, users.isUsernameAvailable(userId, username));
    }

    @Get("/{userId}")
    UserProfileResponse getProfile(@CurrentUser UUID viewerId, UUID userId, @Nullable @QueryValue String expand) {
        UserProfileResponse profile = users.getProfile(viewerId, userId);
        return "socialStats".equalsIgnoreCase(expand) ? profile.withSocialStats(graph.stats(viewerId, userId)) : profile;
    }

    /** Resolves a whole room at once. A POST because up to 500 ids do not fit in a URL; it reads nothing and changes nothing. */
    @Post("/batch")
    List<UserSummaryResponse> getProfiles(@Body @Valid BatchProfilesRequest request) {
        return users.getSummaries(request.ids());
    }

    @Get("/search")
    List<DiscoveredUserResponse> search(@CurrentUser UUID userId,
                                     @QueryValue @NotBlank @Size(max = 50) String q,
                                     @QueryValue(defaultValue = "20") @Min(1) @Max(UserConstants.MAX_SEARCH_RESULTS) int size) {
        return users.search(userId, q, size);
    }

    @Get("/explore")
    UserPageResponse explore(@CurrentUser UUID userId,
                             @Nullable @QueryValue @Size(max = 50) String q,
                             @Nullable @QueryValue @Pattern(regexp = UserConstants.LANGUAGE_PATTERN) String spokenLang,
                             @Nullable @QueryValue @Pattern(regexp = UserConstants.LANGUAGE_PATTERN) String learningLang,
                             @QueryValue(defaultValue = "20") @Min(1) @Max(UserConstants.MAX_PAGE_SIZE) int size,
                             @Nullable @QueryValue Instant afterCreatedAt,
                             @Nullable @QueryValue UUID afterId) {
        return users.explore(userId, q, spokenLang, learningLang, size, afterCreatedAt, afterId);
    }

    /**
     * Language-exchange partners. With no parameters: native in what you are learning and learning what you speak. Keyset pagination:
     * pass the last user's {@code createdAt} and {@code id} as {@code afterCreatedAt} and {@code afterId}.
     */
    @Get("/matchmaking")
    UserPageResponse matchmaking(@CurrentUser UUID userId,
                                 @Nullable @QueryValue @Pattern(regexp = UserConstants.LANGUAGE_PATTERN) String nativeLang,
                                 @Nullable @QueryValue @Pattern(regexp = UserConstants.LANGUAGE_PATTERN) String learningLang,
                                 @QueryValue(defaultValue = "20") @Min(1) @Max(UserConstants.MAX_PAGE_SIZE) int size,
                                 @Nullable @QueryValue Instant afterCreatedAt,
                                 @Nullable @QueryValue UUID afterId) {
        return languages.findPartners(userId, nativeLang, learningLang, size, afterCreatedAt, afterId);
    }

    @Get("/me/languages")
    LanguageMatrixResponse getMyLanguages(@CurrentUser UUID userId) {
        return languages.getLanguages(userId);
    }

    @Get("/{userId}/languages")
    LanguageMatrixResponse getLanguages(UUID userId) {
        return languages.getLanguages(userId);
    }

    @Post("/me/languages")
    LanguageMatrixResponse addLanguage(@CurrentUser UUID userId, @Body @Valid AddLanguageRequest request) {
        return languages.addLanguage(userId, request);
    }

    @Delete("/me/languages/{languageCode}")
    LanguageMatrixResponse removeLanguage(
            @CurrentUser UUID userId,
            @PathVariable @Pattern(regexp = UserConstants.LANGUAGE_PATTERN, message = "must be a language tag such as ar or pt-BR") String languageCode,
            @Nullable @QueryValue ExpectedLanguageRole expectedRole,
            @Nullable @QueryValue ProficiencyLevel expectedLevel) {
        return languages.removeLanguage(userId, languageCode, expectedRole, expectedLevel);
    }
}
