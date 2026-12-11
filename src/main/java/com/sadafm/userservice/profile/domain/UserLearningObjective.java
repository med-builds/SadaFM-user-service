package com.sadafm.userservice.profile.domain;

import io.micronaut.data.annotation.AutoPopulated;
import io.micronaut.data.annotation.Id;
import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.data.annotation.MappedEntity;

import java.util.UUID;

/** One chosen objective on a profile; the pair (user, code) is unique in the database. */
@MappedEntity(value = "user_learning_objectives", schema = UserConstants.SCHEMA)
public record UserLearningObjective(
        @Id @AutoPopulated UUID id,
        UUID userId,
        LearningObjective objectiveCode) {

    public static UserLearningObjective of(UUID userId, LearningObjective objectiveCode) {
        return new UserLearningObjective(null, userId, objectiveCode);
    }
}
