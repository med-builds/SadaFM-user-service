package com.sadafm.userservice.profile.repository;

import com.sadafm.userservice.profile.domain.UserAvailability;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.CrudRepository;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface UserAvailabilityRepository extends CrudRepository<UserAvailability, UUID> {

    List<UserAvailability> findByUserId(UUID userId);

    /** A whole matchmaking page in one query, never one query per person. */
    List<UserAvailability> findByUserIdIn(Collection<UUID> userIds);

    int deleteByUserId(UUID userId);

    @Query(value = """
            INSERT INTO user_service.user_availability (id, user_id, day_of_week, slot)
            SELECT gen_random_uuid(), :userId, day_of_week, slot
            FROM unnest(CAST(:days AS smallint[]), CAST(:slots AS text[])) AS t(day_of_week, slot)
            ON CONFLICT (user_id, day_of_week, slot) DO NOTHING
            """, nativeQuery = true)
    void insertAll(UUID userId, String days, String slots);
}
