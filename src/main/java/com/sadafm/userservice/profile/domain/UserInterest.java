package com.sadafm.userservice.profile.domain;

import io.micronaut.data.annotation.AutoPopulated;
import io.micronaut.data.annotation.Id;
import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.data.annotation.MappedEntity;

import java.util.UUID;

/** One chosen interest on a profile; the pair (user, code) is unique in the database. */
@MappedEntity(value = "user_interests", schema = UserConstants.SCHEMA)
public record UserInterest(
        @Id @AutoPopulated UUID id,
        UUID userId,
        Interest interestCode) {

    public static UserInterest of(UUID userId, Interest interestCode) {
        return new UserInterest(null, userId, interestCode);
    }
}
