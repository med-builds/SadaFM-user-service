package com.sadafm.userservice.profile.service.impl;

import com.sadafm.userservice.profile.domain.DiscoveredUser;
import com.sadafm.userservice.profile.domain.LanguageType;
import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.domain.User;
import com.sadafm.userservice.profile.domain.UserLanguage;
import com.sadafm.userservice.profile.dto.AddLanguageRequest;
import com.sadafm.userservice.profile.dto.ExpectedLanguageRole;
import com.sadafm.userservice.profile.dto.ApiMapper;
import com.sadafm.userservice.profile.dto.DiscoveredUserResponse;
import com.sadafm.userservice.profile.dto.MatchExplanationResponse;
import com.sadafm.userservice.profile.dto.LanguageMatrixResponse;
import com.sadafm.userservice.profile.dto.UserPageResponse;
import com.sadafm.userservice.profile.repository.ProfileStore;
import com.sadafm.userservice.profile.service.LanguageService;
import com.sadafm.userservice.profile.service.ProfileDetailsService;
import com.sadafm.userservice.profile.service.UserService;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.config.UserConstants;
import com.sadafm.userservice.shared.config.UserProperties;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor
class LanguageServiceImpl implements LanguageService {

    private final UserService userService;
    private final ProfileStore store;
    private final ProfileDetailsService details;
    private final ApiMapper mapper;
    private final UserProperties properties;

    @Override
    public LanguageMatrixResponse getLanguages(UUID userId) {
        userService.getRequiredUser(userId);
        return matrix(userId);
    }

    @Override
    @Transactional
    public LanguageMatrixResponse addLanguage(UUID userId, AddLanguageRequest request) {
        User user = lockProfile(userId);
        Optional<UserLanguage> existing = store.findByUserIdAndLanguageCode(userId, request.languageCode());
        LanguagePrecondition.require(existing, request.expectedRole(), request.expectedLevel());
        if (existing.isPresent()) {
            UserLanguage row = existing.get();
            if (row.languageType() != request.languageType()) {
                if (row.isNative() && row.languageCode().equals(user.nativeLanguage())) {
                    throw ProblemType.PRIMARY_LANGUAGE_REQUIRED.because(
                            "'" + request.languageCode() + "' is your primary native language: change it on your profile first");
                }
                requireLearningSlot(userId, request.languageType());
                UserLanguage switched = request.languageType() == LanguageType.NATIVE
                        ? row.asNative()
                        : row.asLearning(request.proficiencyLevel());
                store.update(switched);
            } else if (!row.isNative()) {
                store.update(row.withProficiency(request.proficiencyLevel()));
            }
        } else {
            requireLearningSlot(userId, request.languageType());
            if (store.countByUserId(userId) >= properties.maxLanguages()) {
                throw ProblemType.TOO_MANY_LANGUAGES.because("You can list at most " + properties.maxLanguages() + " languages");
            }
            store.save(request.languageType() == LanguageType.NATIVE
                    ? UserLanguage.nativeOf(userId, request.languageCode())
                    : UserLanguage.learning(userId, request.languageCode(), request.proficiencyLevel()));
        }
        return matrix(userId);
    }

    private void requireLearningSlot(UUID userId, LanguageType requestedType) {
        // Called under the profile row lock, only when a learning slot would be added.
        if (requestedType == LanguageType.LEARNING
                && store.countLearningLanguages(userId) >= UserConstants.MAX_LEARNING_LANGUAGES) {
            throw ProblemType.TOO_MANY_LEARNING_LANGUAGES.because(UserConstants.LEARNING_LIMIT_MESSAGE);
        }
    }

    @Override
    @Transactional
    public LanguageMatrixResponse removeLanguage(UUID userId, String languageCode, @Nullable ExpectedLanguageRole expectedRole,
                                                 @Nullable ProficiencyLevel expectedLevel) {
        User user = lockProfile(userId);
        Optional<UserLanguage> existing = store.findByUserIdAndLanguageCode(userId, languageCode);
        LanguagePrecondition.require(existing, expectedRole, expectedLevel);
        if (expectedRole == ExpectedLanguageRole.ABSENT) return matrix(userId);
        UserLanguage row = existing.orElseThrow(() -> ProblemType.LANGUAGE_NOT_FOUND.because("You do not list '" + languageCode + "'"));
        if (row.isNative() && row.languageCode().equals(user.nativeLanguage())) {
            throw ProblemType.PRIMARY_LANGUAGE_REQUIRED.because("'" + languageCode + "' is your primary native language: change it on your profile first");
        }
        store.deleteByUserIdAndLanguageCode(userId, languageCode);
        return matrix(userId);
    }

    @Override
    public UserPageResponse findPartners(UUID viewerId, @Nullable String nativeLang, @Nullable String learningLang, int size,
                                         @Nullable Instant afterCreatedAt, @Nullable UUID afterId) {
        User viewer = userService.getRequiredUser(viewerId);
        // What the person speaks and what they are learning, all of it: a partner may match on any of them. Naming a language in the
        // request replaces that side with just that language.
        List<UserLanguage> mine = blankToNull(nativeLang) == null || blankToNull(learningLang) == null
                ? store.findByUserIdOrderByLanguageCode(viewerId) : List.of();
        Set<String> speaks = new LinkedHashSet<>();
        Set<String> learns = new LinkedHashSet<>();
        if (blankToNull(nativeLang) == null) {
            speaks.add(viewer.nativeLanguage());
            mine.stream().filter(UserLanguage::isNative).map(UserLanguage::languageCode).forEach(speaks::add);
        } else {
            speaks.add(nativeLang);
        }
        if (blankToNull(learningLang) == null) {
            mine.stream().filter(language -> !language.isNative()).map(UserLanguage::languageCode).forEach(learns::add);
            if (learns.isEmpty()) {
                throw ProblemType.NO_LEARNING_LANGUAGE.because("Add a language you are learning, or say which one to match with (learningLang)");
            }
        } else {
            learns.add(learningLang);
        }

        if ((afterCreatedAt == null) != (afterId == null)) {
            throw ProblemType.INVALID_INPUT.because("afterCreatedAt and afterId must be supplied together");
        }
        // One extra row tells whether another page exists, without a COUNT.
        int limit = size + 1;
        List<DiscoveredUser> rows = afterCreatedAt == null
                ? store.findMatches(viewerId, learns, speaks, limit)
                : store.findMatchesAfter(viewerId, learns, speaks, afterCreatedAt, afterId, limit);
        boolean hasNext = rows.size() > size;
        List<DiscoveredUser> page = hasNext ? rows.subList(0, size) : rows;
        // Cursor from the oldest fetched row, before ranking: sorting the page must not move the keyset boundary.
        DiscoveredUser last = page.isEmpty() ? null : page.getLast();
        ProfileDetailsService.MatchDetails matchDetails =
                details.matchDetails(viewerId, page.stream().map(DiscoveredUser::id).toList());
        Map<UUID, MatchExplanationResponse> explanations = matchDetails.explanations();
        List<DiscoveredUser> ranked = new ArrayList<>(page);
        ranked.sort(Comparator
                .comparingInt((DiscoveredUser row) -> scoreOf(explanations.get(row.id()))).reversed()
                .thenComparing(DiscoveredUser::createdAt, Comparator.reverseOrder())
                .thenComparing(DiscoveredUser::id, Comparator.reverseOrder()));
        List<DiscoveredUserResponse> content = mapper.toDiscoveries(ranked, matchDetails.languages()).stream()
                .map(user -> user.withMatchExplanation(explanations.get(user.id())))
                .toList();
        return new UserPageResponse(content, hasNext,
                hasNext ? last.createdAt() : null, hasNext ? last.id() : null);
    }

    private static int scoreOf(@Nullable MatchExplanationResponse explanation) {
        return explanation == null ? -1 : explanation.score();
    }

    private LanguageMatrixResponse matrix(UUID userId) {
        return mapper.toMatrix(userId, store.findByUserIdOrderByLanguageCode(userId));
    }

    private User lockProfile(UUID userId) {
        return store.findByIdForUpdate(userId)
                .orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("User " + userId + " does not exist"));
    }

    @Nullable
    private static String blankToNull(@Nullable String value) {
        return value == null || value.isBlank() ? null : value;
    }
}
