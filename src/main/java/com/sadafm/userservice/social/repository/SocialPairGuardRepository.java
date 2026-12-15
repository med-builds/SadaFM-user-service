package com.sadafm.userservice.social.repository;

import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.GenericRepository;

import java.util.Optional;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface SocialPairGuardRepository extends GenericRepository<SocialPairGuardRow, UUID> {

    @Query(value = """
            INSERT INTO user_service.social_pair_guards (user_low, user_high)
            VALUES (:userLow, :userHigh)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int ensurePair(UUID userLow, UUID userHigh);

    @Query(value = """
            SELECT user_low FROM user_service.social_pair_guards
            WHERE user_low = :userLow AND user_high = :userHigh
            FOR UPDATE
            """, nativeQuery = true)
    Optional<UUID> lockPair(UUID userLow, UUID userHigh);
}
