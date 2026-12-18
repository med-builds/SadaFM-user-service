package com.sadafm.userservice.profile.repository;

import com.sadafm.userservice.profile.domain.UserInterest;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.CrudRepository;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface UserInterestRepository extends CrudRepository<UserInterest, UUID> {

    List<UserInterest> findByUserId(UUID userId);

    /** A whole matchmaking page in one query, never one query per person. */
    List<UserInterest> findByUserIdIn(Collection<UUID> userIds);

    int deleteByUserId(UUID userId);

    @Query(value = """
            INSERT INTO user_service.user_interests (id, user_id, interest_code)
            SELECT gen_random_uuid(), :userId, code
            FROM unnest(CAST(:codes AS text[])) AS t(code)
            ON CONFLICT (user_id, interest_code) DO NOTHING
            """, nativeQuery = true)
    void insertAll(UUID userId, String codes);
}
