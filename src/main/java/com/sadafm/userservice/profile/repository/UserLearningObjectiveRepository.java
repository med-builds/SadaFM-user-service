package com.sadafm.userservice.profile.repository;

import com.sadafm.userservice.profile.domain.UserLearningObjective;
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
}
