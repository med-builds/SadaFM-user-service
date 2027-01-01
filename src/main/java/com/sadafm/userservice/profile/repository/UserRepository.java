package com.sadafm.userservice.profile.repository;

import com.sadafm.userservice.profile.domain.DiscoveredUser;
import com.sadafm.userservice.profile.domain.User;
import com.sadafm.userservice.profile.domain.UserActiveStatus;
import com.sadafm.userservice.profile.domain.UserTimezone;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.repository.CrudRepository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface UserRepository extends CrudRepository<User, UUID> {

    boolean existsByUsername(String username);

    boolean existsByUsernameAndIdNot(String username, UUID id);

    Optional<User> findByIdForUpdate(UUID id);

    @Query("SELECT gender FROM user_service.users WHERE id = :userId")
    Optional<String> findGender(UUID userId);

    @Query("SELECT timezone FROM user_service.users WHERE id = :userId")
    Optional<String> findTimezone(UUID userId);

    @Query(value = "SELECT id, timezone FROM user_service.users WHERE id = ANY(CAST(:userIds AS uuid[]))", nativeQuery = true)
    List<UserTimezone> findTimezonesByIds(String userIds);

    @Query("UPDATE user_service.users SET timezone = :timezone WHERE id = :userId")
    void updateTimezone(UUID userId, @Nullable String timezone);

    /** When this user last changed their username; empty if they never did. */
    @Query("SELECT username_changed_at FROM user_service.users WHERE id = :userId")
    Optional<Instant> findUsernameChangedAt(UUID userId);

    @Query("UPDATE user_service.users SET username_changed_at = NOW() WHERE id = :userId")
    void markUsernameChanged(UUID userId);

    @Query(value = """
            SELECT id, username, display_name, bio, avatar_url, country_code, native_language, gender, status, created_at, updated_at
            FROM user_service.users
            WHERE id = ANY(CAST(:ids AS uuid[]))
            """, nativeQuery = true)
    List<User> findByIds(String ids);

    @Query(value = "SELECT id, status = 'ACTIVE' AS active FROM user_service.users WHERE id = ANY(CAST(:ids AS uuid[]))", nativeQuery = true)
    List<UserActiveStatus> findActiveStatuses(String ids);

    /** Neither side may have blocked the other: a block hides both users from each other everywhere they are discovered. */
    String NOT_BLOCKED = """
            AND NOT EXISTS (SELECT 1 FROM user_service.social_block_pairs b
                            WHERE (b.blocker_id = :viewerId AND b.blocked_id = u.id)
                               OR (b.blocker_id = u.id AND b.blocked_id = :viewerId))
            """;

    String DISCOVERY_COLUMNS = """
            SELECT u.id, u.username, u.display_name, u.avatar_url, u.country_code, u.native_language, u.created_at,
                   EXISTS (SELECT 1 FROM user_service.social_follow_pairs f
                           WHERE f.follower_id = :viewerId AND f.following_id = u.id) AS followed_by_me,
                   EXISTS (SELECT 1 FROM user_service.social_follow_pairs f
                           WHERE f.follower_id = u.id AND f.following_id = :viewerId) AS follows_me
            """;

    /** Both prefix ranges use the C-collated indexes. Display names fill the slots left after matching handles. */
    @Query(value = """
            WITH handles AS MATERIALIZED (
                SELECT u.*, 0 AS match_rank, u.username COLLATE "C" AS match_name
                FROM user_service.users u
                WHERE u.status = 'ACTIVE' AND u.id <> :viewerId
                  AND u.username COLLATE "C" >= :rangeStart AND u.username COLLATE "C" < :rangeEnd
                """ + NOT_BLOCKED + """
                ORDER BY match_name
                LIMIT :limit
            ), names AS (
                SELECT u.*, 1 AS match_rank, lower(u.display_name) COLLATE "C" AS match_name
                FROM user_service.users u
                WHERE u.status = 'ACTIVE' AND u.id <> :viewerId
                  AND lower(u.display_name) COLLATE "C" >= :rangeStart AND lower(u.display_name) COLLATE "C" < :rangeEnd
                  AND u.id NOT IN (SELECT id FROM handles)
                """ + NOT_BLOCKED + """
                ORDER BY match_name, u.id
                LIMIT (:limit - (SELECT count(*) FROM handles))
            )
            """ + DISCOVERY_COLUMNS + """
            FROM (SELECT * FROM handles UNION ALL SELECT * FROM names) u
            ORDER BY u.match_rank, u.match_name, u.id
            """, nativeQuery = true)
    List<DiscoveredUser> searchByPrefix(UUID viewerId, String rangeStart, String rangeEnd, int limit);

    String EXPLORE_BASE = DISCOVERY_COLUMNS + """
            FROM user_service.users u
            WHERE u.status = 'ACTIVE' AND u.id <> :viewerId
              AND (:rangeStart IS NULL OR (
                    (u.username COLLATE "C" >= :rangeStart AND u.username COLLATE "C" < :rangeEnd)
                 OR (lower(u.display_name) COLLATE "C" >= :rangeStart AND lower(u.display_name) COLLATE "C" < :rangeEnd)))
            """;

    String EXPLORE_SPOKEN = EXPLORE_BASE + """
            AND EXISTS (SELECT 1 FROM user_service.user_languages n
                        WHERE n.user_id = u.id AND n.language_type = 'NATIVE' AND n.language_code = :spokenLanguage)
            """ + NOT_BLOCKED;

    String EXPLORE_LEARNING = EXPLORE_BASE + """
            AND EXISTS (SELECT 1 FROM user_service.user_languages l
                        WHERE l.user_id = u.id AND l.language_type = 'LEARNING' AND l.language_code = :learningLanguage)
            """ + NOT_BLOCKED;

    String EXPLORE_BOTH = EXPLORE_BASE + """
            AND EXISTS (SELECT 1 FROM user_service.user_languages n
                        WHERE n.user_id = u.id AND n.language_type = 'NATIVE' AND n.language_code = :spokenLanguage)
            AND EXISTS (SELECT 1 FROM user_service.user_languages l
                        WHERE l.user_id = u.id AND l.language_type = 'LEARNING' AND l.language_code = :learningLanguage)
            """ + NOT_BLOCKED;

    @Query(value = EXPLORE_BASE + NOT_BLOCKED + """
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> explore(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd, int limit);

    @Query(value = EXPLORE_SPOKEN + """
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> exploreBySpokenLanguage(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd,
                                                String spokenLanguage, int limit);

    @Query(value = EXPLORE_LEARNING + """
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> exploreByLearningLanguage(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd,
                                                  String learningLanguage, int limit);

    @Query(value = EXPLORE_BOTH + """
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> exploreByLanguages(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd,
                                            String spokenLanguage, String learningLanguage, int limit);

    @Query(value = EXPLORE_BASE + NOT_BLOCKED + """
              AND (u.created_at, u.id) < (:afterCreatedAt, :afterId)
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> exploreAfter(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd,
                                      Instant afterCreatedAt, UUID afterId, int limit);

    @Query(value = EXPLORE_SPOKEN + """
              AND (u.created_at, u.id) < (:afterCreatedAt, :afterId)
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> exploreBySpokenLanguageAfter(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd,
                                                      String spokenLanguage, Instant afterCreatedAt, UUID afterId, int limit);

    @Query(value = EXPLORE_LEARNING + """
              AND (u.created_at, u.id) < (:afterCreatedAt, :afterId)
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> exploreByLearningLanguageAfter(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd,
                                                        String learningLanguage, Instant afterCreatedAt, UUID afterId, int limit);

    @Query(value = EXPLORE_BOTH + """
              AND (u.created_at, u.id) < (:afterCreatedAt, :afterId)
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> exploreByLanguagesAfter(UUID viewerId, @Nullable String rangeStart, @Nullable String rangeEnd,
                                                 String spokenLanguage, String learningLanguage,
                                                 Instant afterCreatedAt, UUID afterId, int limit);

    /**
     * Language-exchange partners: users who are native in ANY of {@code :partnerNatives} (what the viewer is learning) AND are learning
     * ANY of {@code :partnerLearns} (what the viewer speaks). The lists are a person's languages, a handful at most. A user is a partner
     * once however many languages they share (EXISTS, not a join). Newest first, with the id as tie-breaker, so a page boundary is stable.
     */
    String MATCH = DISCOVERY_COLUMNS + """
            FROM user_service.users u
            WHERE u.status = 'ACTIVE' AND u.id <> :viewerId
              AND EXISTS (SELECT 1 FROM user_service.user_languages n
                          WHERE n.user_id = u.id AND n.language_type = 'NATIVE' AND n.language_code IN (:partnerNatives))
              AND EXISTS (SELECT 1 FROM user_service.user_languages l
                          WHERE l.user_id = u.id AND l.language_type = 'LEARNING' AND l.language_code IN (:partnerLearns))
            """ + NOT_BLOCKED;

    @Query(value = MATCH + """
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> findMatches(UUID viewerId, Collection<String> partnerNatives, Collection<String> partnerLearns, int limit);

    /** Keyset ("seek") pagination: the next page starts strictly after the last user of the previous one. */
    @Query(value = MATCH + """
              AND (u.created_at, u.id) < (:afterCreatedAt, :afterId)
            ORDER BY u.created_at DESC, u.id DESC
            LIMIT :limit
            """, nativeQuery = true)
    List<DiscoveredUser> findMatchesAfter(UUID viewerId, Collection<String> partnerNatives, Collection<String> partnerLearns, Instant afterCreatedAt, UUID afterId, int limit);
}
