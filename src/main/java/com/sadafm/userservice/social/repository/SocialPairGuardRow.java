package com.sadafm.userservice.social.repository;

import com.sadafm.userservice.shared.config.UserConstants;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;

import java.util.UUID;

@MappedEntity(value = "social_pair_guards", schema = UserConstants.SCHEMA)
record SocialPairGuardRow(@Id UUID userLow, @Id UUID userHigh) {
}
