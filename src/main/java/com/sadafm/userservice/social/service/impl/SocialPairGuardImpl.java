package com.sadafm.userservice.social.service.impl;

import com.sadafm.userservice.shared.model.UserPair;
import com.sadafm.userservice.social.repository.SocialPairGuardStore;
import com.sadafm.userservice.social.service.SocialPairGuard;
import io.micronaut.transaction.TransactionDefinition;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.util.UUID;

@Singleton
@RequiredArgsConstructor
class SocialPairGuardImpl implements SocialPairGuard {

    private final SocialPairGuardStore repository;

    @Override
    @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
    public void lockWithinTransaction(UUID firstUserId, UUID secondUserId) {
        UserPair pair = UserPair.of(firstUserId, secondUserId);
        repository.lock(pair);
    }
}
