package com.sadafm.userservice.social.service;

import java.util.UUID;

public interface SocialPairGuard {
    void lockWithinTransaction(UUID firstUserId, UUID secondUserId);
}
