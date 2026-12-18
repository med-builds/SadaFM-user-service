package com.sadafm.userservice.profile.repository;

import com.sadafm.userservice.profile.domain.DiscoveredUser;
import com.sadafm.userservice.profile.domain.User;
import com.sadafm.userservice.profile.domain.Gender;
import com.sadafm.userservice.profile.domain.UserAvatar;
import com.sadafm.userservice.profile.domain.UserAvailability;
import com.sadafm.userservice.profile.domain.UserInterest;
import com.sadafm.userservice.profile.domain.LanguageType;
import com.sadafm.userservice.profile.domain.UserLanguage;
import com.sadafm.userservice.profile.domain.UserLearningObjective;
import com.sadafm.userservice.profile.domain.UserTimezone;
import jakarta.inject.Singleton;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Singleton
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
public class ProfileStore {
    private final UserRepository users;
    private final UserLanguageRepository languages;
    private final UserAvatarRepository avatars;
    private final UserInterestRepository interests;
    private final UserLearningObjectiveRepository objectives;
    private final UserAvailabilityRepository availability;
    private final UserRedisRepository cache;

    public boolean existsByUsername(String username) {
        return users.existsByUsername(username);
    }

    public boolean existsByUsernameAndIdNot(String username, UUID id) {
        return users.existsByUsernameAndIdNot(username, id);
    }

    public Optional<User> findByIdForUpdate(UUID id) {
        return users.findByIdForUpdate(id);
    }

    public Optional<Instant> findUsernameChangedAt(UUID userId) {
        return users.findUsernameChangedAt(userId);
    }

    public void markUsernameChanged(UUID userId) {
        users.markUsernameChanged(userId);
    }

    public Map<UUID, Boolean> findActiveStatuses(Collection<UUID> ids) {
        if (ids == null || ids.isEmpty()) {
            return Map.of();
        }
        return users.findActiveStatuses(uuidArray(ids)).stream()
                .collect(java.util.stream.Collectors.toMap(row -> row.id(), row -> row.active()));
    }

    public List<User> findByIdIn(Collection<UUID> ids) {
        if (ids == null || ids.isEmpty()) {
            return List.of();
        }
        return users.findByIds(uuidArray(ids));
    }

    public List<DiscoveredUser> searchByPrefix(UUID viewerId, String rangeStart, String rangeEnd, int limit) {
        return users.searchByPrefix(viewerId, rangeStart, rangeEnd, limit);
    }

    public List<DiscoveredUser> explore(UUID viewerId, String rangeStart, String rangeEnd,
                                        String spokenLanguage, String learningLanguage, int limit) {
        if (spokenLanguage != null && learningLanguage != null) {
            return users.exploreByLanguages(viewerId, rangeStart, rangeEnd, spokenLanguage, learningLanguage, limit);
        }
        if (spokenLanguage != null) {
            return users.exploreBySpokenLanguage(viewerId, rangeStart, rangeEnd, spokenLanguage, limit);
        }
        if (learningLanguage != null) {
            return users.exploreByLearningLanguage(viewerId, rangeStart, rangeEnd, learningLanguage, limit);
        }
        return users.explore(viewerId, rangeStart, rangeEnd, limit);
    }

    public List<DiscoveredUser> exploreAfter(UUID viewerId, String rangeStart, String rangeEnd,
                                            String spokenLanguage, String learningLanguage,
                                            Instant afterCreatedAt, UUID afterId, int limit) {
        if (spokenLanguage != null && learningLanguage != null) {
            return users.exploreByLanguagesAfter(viewerId, rangeStart, rangeEnd, spokenLanguage, learningLanguage,
                    afterCreatedAt, afterId, limit);
        }
        if (spokenLanguage != null) {
            return users.exploreBySpokenLanguageAfter(viewerId, rangeStart, rangeEnd, spokenLanguage,
                    afterCreatedAt, afterId, limit);
        }
        if (learningLanguage != null) {
            return users.exploreByLearningLanguageAfter(viewerId, rangeStart, rangeEnd, learningLanguage,
                    afterCreatedAt, afterId, limit);
        }
        return users.exploreAfter(viewerId, rangeStart, rangeEnd, afterCreatedAt, afterId, limit);
    }

    public List<DiscoveredUser> findMatches(UUID viewerId, Collection<String> partnerNatives, Collection<String> partnerLearns, int limit) {
        return users.findMatches(viewerId, partnerNatives, partnerLearns, limit);
    }

    public List<DiscoveredUser> findMatchesAfter(UUID viewerId, Collection<String> partnerNatives, Collection<String> partnerLearns, Instant afterCreatedAt, UUID afterId, int limit) {
        return users.findMatchesAfter(viewerId, partnerNatives, partnerLearns, afterCreatedAt, afterId, limit);
    }

    public boolean existsById(UUID id) {
        return users.existsById(id);
    }

    public Optional<User> findById(UUID id) {
        return users.findById(id);
    }

    public Optional<Gender> findGender(UUID userId) {
        return users.findGender(userId).map(Gender::valueOf);
    }

    public User save(User entity) {
        return users.save(entity);
    }

    public User update(User entity) {
        return users.update(entity);
    }

    public void deleteById(UUID id) {
        users.deleteById(id);
    }

    public List<UserLanguage> findByUserIdOrderByLanguageCode(UUID userId) {
        return languages.findByUserIdOrderByLanguageCode(userId);
    }

    public Optional<UserLanguage> findByUserIdAndLanguageCode(UUID userId, String languageCode) {
        return languages.findByUserIdAndLanguageCode(userId, languageCode);
    }

    public long countLearningLanguages(UUID userId) {
        return languages.countByUserIdAndLanguageType(userId, LanguageType.LEARNING);
    }

    public long countByUserId(UUID userId) {
        return languages.countByUserId(userId);
    }

    public int deleteByUserIdAndLanguageCode(UUID userId, String languageCode) {
        return languages.deleteByUserIdAndLanguageCode(userId, languageCode);
    }

    public UserLanguage save(UserLanguage entity) {
        return languages.save(entity);
    }

    public UserLanguage update(UserLanguage entity) {
        return languages.update(entity);
    }

    public void saveAvatar(UUID userId, String contentType, byte[] image, long version) {
        avatars.upsert(userId, contentType, image, version);
    }

    public Optional<UserAvatar> findAvatar(UUID id) {
        return avatars.findById(id);
    }

    public void deleteAvatar(UUID id) {
        avatars.deleteById(id);
    }

    public List<UserInterest> findInterestsByUserIdIn(Collection<UUID> userIds) {
        return interests.findByUserIdIn(userIds);
    }

    public List<UserLearningObjective> findObjectivesByUserIdIn(Collection<UUID> userIds) {
        return objectives.findByUserIdIn(userIds);
    }

    public List<UserAvailability> findAvailabilityByUserIdIn(Collection<UUID> userIds) {
        return availability.findByUserIdIn(userIds);
    }

    public void replaceInterests(UUID userId, List<UserInterest> rows) {
        interests.deleteByUserId(userId);
        if (!rows.isEmpty()) {
            String codes = rows.stream()
                    .map(row -> row.interestCode().name())
                    .collect(java.util.stream.Collectors.joining(",", "{", "}"));
            interests.insertAll(userId, codes);
        }
    }

    public void replaceObjectives(UUID userId, List<UserLearningObjective> rows) {
        objectives.deleteByUserId(userId);
        if (!rows.isEmpty()) {
            String codes = rows.stream()
                    .map(row -> row.objectiveCode().name())
                    .collect(java.util.stream.Collectors.joining(",", "{", "}"));
            objectives.insertAll(userId, codes);
        }
    }

    public void replaceAvailability(UUID userId, List<UserAvailability> rows) {
        availability.deleteByUserId(userId);
        if (!rows.isEmpty()) {
            String days = rows.stream()
                    .map(row -> Integer.toString(row.dayOfWeek()))
                    .collect(java.util.stream.Collectors.joining(",", "{", "}"));
            String slots = rows.stream()
                    .map(row -> row.slot().name())
                    .collect(java.util.stream.Collectors.joining(",", "{", "}"));
            availability.insertAll(userId, days, slots);
        }
    }

    /** The stored IANA timezone, read like the private gender: it is not part of the User entity. */
    public Optional<String> findTimezone(UUID userId) {
        return users.findTimezone(userId);
    }

    public Map<UUID, String> findTimezonesByIdIn(Collection<UUID> userIds) {
        if (userIds == null || userIds.isEmpty()) {
            return Map.of();
        }
        Map<UUID, String> result = new java.util.HashMap<>();
        for (UserTimezone row : users.findTimezonesByIds(uuidArray(userIds))) {
            if (row.timezone() != null) {
                result.put(row.id(), row.timezone());
            }
        }
        return result;
    }

    private static String uuidArray(Collection<UUID> ids) {
        return ids.stream().map(UUID::toString).collect(java.util.stream.Collectors.joining(",", "{", "}"));
    }

    public void updateTimezone(UUID userId, @io.micronaut.core.annotation.Nullable String timezone) {
        users.updateTimezone(userId, timezone);
    }

    /** Languages for a whole page of candidates, for match scoring. */
    public List<UserLanguage> findLanguagesByUserIdIn(Collection<UUID> userIds) {
        return languages.findByUserIdIn(userIds);
    }

    public Map<UUID, User> getCachedProfiles(Collection<UUID> userIds) {
        return cache.findAll(userIds);
    }

    public void cacheProfiles(Collection<User> users) {
        cache.putAll(users);
    }
}
