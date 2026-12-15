package com.sadafm.userservice.social.repository;

import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.model.UserPair;
import jakarta.inject.Singleton;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

@Singleton
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
public class SocialPairGuardStore {
    private final SocialPairGuardRepository repository;

    public void lock(UserPair pair) {
        repository.ensurePair(pair.low(), pair.high());
        repository.lockPair(pair.low(), pair.high())
                .orElseThrow(() -> ProblemType.USER_NOT_FOUND.because("Profile not found"));
    }
}
