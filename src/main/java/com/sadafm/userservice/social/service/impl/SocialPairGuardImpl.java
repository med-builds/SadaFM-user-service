package com.sadafm.userservice.social.service.impl;

import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.social.repository.SocialPairGuardRepository;
import com.sadafm.userservice.social.service.SocialPairGuard;
import io.micronaut.transaction.TransactionDefinition;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.util.UUID;

@Singleton
@RequiredArgsConstructor
class SocialPairGuardImpl implements SocialPairGuard {

    private final SocialPairGuardRepository repository;

    @Override
    @Transactional(propagation = TransactionDefinition.Propagation.MANDATORY)
    public void lockWithinTransaction(UUID firstUserId, UUID secondUserId) {
        UUID userLow = firstUserId.compareTo(secondUserId) < 0 ? firstUserId : secondUserId;
        UUID userHigh = firstUserId.compareTo(secondUserId) < 0 ? secondUserId : firstUserId;
        repository.ensurePair(userLow, userHigh);
        repository.lockPair(userLow, userHigh)
                .orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("Profile not found"));
    }
}
