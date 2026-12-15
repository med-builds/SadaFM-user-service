package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.service.MessagingSync;
import com.sadafm.userservice.shared.realtime.SocialRestrictionChanged;
import com.sadafm.userservice.shared.realtime.MessagingPreferenceChanged;
import io.micronaut.context.annotation.Requires;
import io.micronaut.runtime.event.annotation.EventListener;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
class MessagingRestrictionListener {
    private final MessagingSync sync;

    @EventListener
    void messagingPreferenceChanged(MessagingPreferenceChanged event) {
        sync.changed(MessagingSync.Kind.RESTRICTION_CHANGED, event.userId());
    }

    @EventListener
    void onRestrictionChanged(SocialRestrictionChanged event) {
        sync.changed(MessagingSync.Kind.RESTRICTION_CHANGED, event.first(), event.second());
    }
}
