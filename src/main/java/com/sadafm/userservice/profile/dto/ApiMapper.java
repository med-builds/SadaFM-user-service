package com.sadafm.userservice.profile.dto;

import com.sadafm.userservice.profile.domain.DiscoveredUser;
import com.sadafm.userservice.profile.domain.User;
import com.sadafm.userservice.profile.domain.UserLanguage;
import com.sadafm.userservice.profile.service.ProfileDetailsService;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.context.annotation.Mapper;
import jakarta.inject.Singleton;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Domain -> API mappings, generated at compile time by Micronaut's own {@link Mapper} (properties are matched by name, and a response
 * property with no source fails the build instead of silently going out empty).
 */
@Singleton
public interface ApiMapper {

    /** A profile with its languages. Built by hand because the languages come from another table, not from the user. */
    default UserProfileResponse toProfile(User user, List<UserLanguage> languages) {
        return toProfile(user, languages, ProfileDetailsService.Details.empty(), null);
    }

    default UserProfileResponse toProfile(User user, List<UserLanguage> languages,
                                          ProfileDetailsService.Details details,
                                          @Nullable MatchExplanationResponse matchExplanation) {
        LanguageMatrixResponse matrix = toMatrix(user.id(), languages);
        return new UserProfileResponse(user.id(), user.username(), user.displayName(), user.bio(), user.avatarUrl(), user.countryCode(),
                user.nativeLanguage(), matrix.nativeLanguages(), matrix.learningLanguages(), user.createdAt(),
                null, null, details.interests(), details.objectives(), details.availability(),
                details.timezone(), matchExplanation, null, null);
    }

    @Mapper
    UserSummaryResponse toSummary(User user);

    /** By hand: the match explanation is computed per viewer, it is not a column of the row. Search results carry none. */
    default DiscoveredUserResponse toDiscovery(DiscoveredUser user) {
        return new DiscoveredUserResponse(user.id(), user.username(), user.displayName(), user.avatarUrl(),
                user.countryCode(), user.nativeLanguage(), user.followedByMe(), user.followsMe(), null, null, null);
    }

    default List<DiscoveredUserResponse> toDiscoveries(List<DiscoveredUser> users) {
        return users.stream().map(this::toDiscovery).toList();
    }

    default List<DiscoveredUserResponse> toDiscoveries(List<DiscoveredUser> users, List<UserLanguage> languages) {
        Map<UUID, List<UserLanguage>> byUser = languages.stream()
                .collect(Collectors.groupingBy(UserLanguage::userId));
        return toDiscoveries(users, byUser);
    }

    default List<DiscoveredUserResponse> toDiscoveries(List<DiscoveredUser> users,
                                                       Map<UUID, List<UserLanguage>> languages) {
        if (users.isEmpty()) {
            return List.of();
        }
        return users.stream()
                .map(user -> toDiscovery(user, languages.getOrDefault(user.id(), List.of())))
                .toList();
    }

    default DiscoveredUserResponse toDiscovery(DiscoveredUser user, List<UserLanguage> languages) {
        List<String> nativeLanguages = languages.stream()
                .filter(UserLanguage::isNative)
                .map(UserLanguage::languageCode)
                .sorted()
                .toList();
        List<LanguageEntryResponse> learningLanguages = languages.stream()
                .filter(language -> !language.isNative())
                .sorted(Comparator.comparing(UserLanguage::languageCode))
                .map(language -> new LanguageEntryResponse(language.languageCode(), language.proficiencyLevel()))
                .toList();
        return new DiscoveredUserResponse(user.id(), user.username(), user.displayName(), user.avatarUrl(),
                user.countryCode(), user.nativeLanguage(), user.followedByMe(), user.followsMe(), null,
                nativeLanguages, learningLanguages);
    }

    @Mapper
    LanguageEntryResponse toEntry(UserLanguage language);

    default List<UserSummaryResponse> toSummaries(List<User> users) {
        return users.stream().map(this::toSummary).toList();
    }

    default LanguageMatrixResponse toMatrix(UUID userId, List<UserLanguage> languages) {
        return new LanguageMatrixResponse(userId,
                languages.stream().filter(UserLanguage::isNative).map(UserLanguage::languageCode).sorted().toList(),
                languages.stream().filter(language -> !language.isNative())
                        .sorted(Comparator.comparing(UserLanguage::languageCode))
                        .map(this::toEntry).toList());
    }
}
