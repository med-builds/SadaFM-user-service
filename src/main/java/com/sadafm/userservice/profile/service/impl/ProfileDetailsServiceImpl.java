package com.sadafm.userservice.profile.service.impl;

import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
import com.sadafm.userservice.profile.domain.UserAvailability;
import com.sadafm.userservice.profile.domain.UserInterest;
import com.sadafm.userservice.profile.domain.UserLanguage;
import com.sadafm.userservice.profile.domain.UserLearningObjective;
import com.sadafm.userservice.profile.dto.AvailabilityEntry;
import com.sadafm.userservice.profile.dto.MatchExplanationResponse;
import com.sadafm.userservice.profile.repository.ProfileStore;
import com.sadafm.userservice.profile.service.MatchScorer;
import com.sadafm.userservice.profile.service.ProfileDetailsService;
import io.micronaut.core.annotation.Nullable;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Singleton
@RequiredArgsConstructor
class ProfileDetailsServiceImpl implements ProfileDetailsService {

    private final ProfileStore store;
    private final MatchScorer scorer;

    @Override
    public Details detailsOf(UUID userId) {
        return detailsOf(List.of(userId)).getOrDefault(userId, Details.empty());
    }

    @Override
    public Map<UUID, Details> detailsOf(Collection<UUID> userIds) {
        if (userIds.isEmpty()) {
            return Map.of();
        }
        Map<UUID, List<Interest>> interests = group(store.findInterestsByUserIdIn(userIds),
                UserInterest::userId, row -> row.interestCode());
        Map<UUID, List<LearningObjective>> objectives = group(store.findObjectivesByUserIdIn(userIds),
                UserLearningObjective::userId, row -> row.objectiveCode());
        Map<UUID, List<AvailabilityEntry>> availability = group(store.findAvailabilityByUserIdIn(userIds),
                UserAvailability::userId, row -> new AvailabilityEntry(row.dayOfWeek(), row.slot()));
        Map<UUID, String> timezones = store.findTimezonesByIdIn(userIds);
        Map<UUID, Details> result = new LinkedHashMap<>();
        for (UUID userId : userIds) {
            result.put(userId, new Details(
                    sorted(interests.getOrDefault(userId, List.of())),
                    sorted(objectives.getOrDefault(userId, List.of())),
                    availability.getOrDefault(userId, List.of()).stream()
                            .sorted(Comparator.comparingInt(AvailabilityEntry::dayOfWeek)
                                    .thenComparing(entry -> entry.slot().ordinal()))
                            .toList(),
                    timezones.get(userId)));
        }
        return result;
    }

    @Override
    public void replaceDetails(UUID userId,
                               @Nullable List<Interest> interests,
                               @Nullable List<LearningObjective> objectives,
                               @Nullable List<AvailabilityEntry> availability,
                               @Nullable String timezone) {
        if (interests != null) {
            List<Interest> distinct = distinctCapped(interests, MAX_INTERESTS, "interests");
            store.replaceInterests(userId, distinct.stream().map(code -> UserInterest.of(userId, code)).toList());
        }
        if (objectives != null) {
            List<LearningObjective> distinct = distinctCapped(objectives, MAX_OBJECTIVES, "learning objectives");
            store.replaceObjectives(userId, distinct.stream().map(code -> UserLearningObjective.of(userId, code)).toList());
        }
        if (availability != null) {
            List<AvailabilityEntry> distinct = distinctCapped(availability, MAX_AVAILABILITY_ENTRIES, "availability windows");
            store.replaceAvailability(userId, distinct.stream()
                    .map(entry -> UserAvailability.of(userId, entry.dayOfWeek(), entry.slot())).toList());
        }
        if (timezone != null) {
            store.updateTimezone(userId, validatedTimezone(timezone));
        }
    }

    @Override
    public Map<UUID, MatchExplanationResponse> explainMatches(UUID viewerId, Collection<UUID> candidateIds) {
        return matchDetails(viewerId, candidateIds).explanations();
    }

    @Override
    public MatchDetails matchDetails(UUID viewerId, Collection<UUID> candidateIds) {
        List<UUID> others = candidateIds.stream().filter(id -> !id.equals(viewerId)).distinct().toList();
        if (others.isEmpty()) {
            return new MatchDetails(Map.of(), Map.of());
        }
        List<UUID> ids = new ArrayList<>(others.size() + 1);
        ids.add(viewerId);
        ids.addAll(others);
        ProfileFactsBatch facts = factsOf(ids);
        MatchScorer.ProfileFacts viewer = facts.profiles().get(viewerId);
        Map<UUID, MatchExplanationResponse> result = new LinkedHashMap<>();
        for (UUID candidateId : others) {
            MatchScorer.ProfileFacts candidate = facts.profiles().get(candidateId);
            if (viewer != null && candidate != null) {
                result.put(candidateId, scorer.explain(viewer, candidate));
            }
        }
        return new MatchDetails(result, facts.languages());
    }

    @Override
    public Optional<MatchExplanationResponse> explainMatch(UUID viewerId, UUID candidateId) {
        return Optional.ofNullable(explainMatches(viewerId, List.of(candidateId)).get(candidateId));
    }

    private ProfileFactsBatch factsOf(Collection<UUID> userIds) {
        Map<UUID, Details> details = detailsOf(userIds);
        Map<UUID, List<UserLanguage>> languages = store.findLanguagesByUserIdIn(userIds).stream()
                .collect(Collectors.groupingBy(UserLanguage::userId));
        Map<UUID, MatchScorer.ProfileFacts> result = new LinkedHashMap<>();
        for (UUID userId : userIds) {
            List<UserLanguage> rows = languages.getOrDefault(userId, List.of());
            Details own = details.getOrDefault(userId, Details.empty());
            result.put(userId, new MatchScorer.ProfileFacts(
                    rows.stream().filter(UserLanguage::isNative).map(UserLanguage::languageCode)
                            .collect(Collectors.toCollection(LinkedHashSet::new)),
                    learningLevels(rows),
                    Set.copyOf(own.interests()),
                    Set.copyOf(own.objectives()),
                    own.availability(),
                    own.timezone()));
        }
        return new ProfileFactsBatch(result, languages);
    }

    private record ProfileFactsBatch(Map<UUID, MatchScorer.ProfileFacts> profiles,
                                     Map<UUID, List<UserLanguage>> languages) {
    }

    /** Learning languages with their level; a level may be null when the user never stated one. */
    private static Map<String, com.sadafm.userservice.profile.domain.ProficiencyLevel> learningLevels(
            List<UserLanguage> rows) {
        Map<String, com.sadafm.userservice.profile.domain.ProficiencyLevel> levels = new LinkedHashMap<>();
        for (UserLanguage row : rows) {
            if (!row.isNative()) {
                levels.putIfAbsent(row.languageCode(), row.proficiencyLevel());
            }
        }
        return levels;
    }

    private static <T> List<T> distinctCapped(List<T> values, int max, String label) {
        List<T> distinct = List.copyOf(new LinkedHashSet<>(values));
        if (distinct.size() > max) {
            throw new IllegalArgumentException("You can list at most " + max + " " + label);
        }
        return distinct;
    }

    /** An IANA zone id such as Africa/Casablanca, or null when cleared with an empty string. */
    private static @Nullable String validatedTimezone(String timezone) {
        String trimmed = timezone.strip();
        if (trimmed.isEmpty()) {
            return null;
        }
        try {
            return ZoneId.of(trimmed).getId();
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("timezone must be an IANA zone id such as Africa/Casablanca");
        }
    }

    private static <R, V> Map<UUID, List<V>> group(List<R> rows, Function<R, UUID> owner, Function<R, V> value) {
        return rows.stream().collect(Collectors.groupingBy(owner,
                Collectors.mapping(value, Collectors.toList())));
    }

    private static <E extends Enum<E>> List<E> sorted(List<E> values) {
        return values.stream().sorted(Comparator.comparing(Enum::name)).toList();
    }
}
