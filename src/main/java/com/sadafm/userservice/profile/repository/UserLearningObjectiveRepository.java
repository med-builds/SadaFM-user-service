package com.sadafm.userservice.profile.repository;

import com.sadafm.userservice.profile.domain.UserLearningObjective;
import io.micronaut.data.annotation.Query;
import io.micronaut.data.jdbc.annotation.JdbcRepository;
import io.micronaut.data.model.query.builder.sql.Dialect;
import io.micronaut.data.repository.CrudRepository;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

@JdbcRepository(dialect = Dialect.POSTGRES)
interface UserLearningObjectiveRepository extends CrudRepository<UserLearningObjective, UUID> {

    List<UserLearningObjective> findByUserId(UUID userId);

    /** A whole matchmaking page in one query, never one query per person. */
    List<UserLearningObjective> findByUserIdIn(Collection<UUID> userIds);

    int deleteByUserId(UUID userId);

    @Query(value = """
            INSERT INTO user_service.user_learning_objectives (id, user_id, objective_code)
            SELECT gen_random_uuid(), :userId, code
            FROM unnest(CAST(:codes AS text[])) AS t(code)
            ON CONFLICT (user_id, objective_code) DO NOTHING
            """, nativeQuery = true)
    void insertAll(UUID userId, String codes);
}
