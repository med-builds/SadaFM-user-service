package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.notification.domain.NotificationDeduplication;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.repository.NotificationStore;
import com.sadafm.userservice.notification.dto.RelationshipChangedResponse;
import com.sadafm.userservice.notification.service.NotificationService;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import com.sadafm.userservice.profile.event.UserDeletedEvent;
import com.sadafm.userservice.social.event.FollowRemovedEvent;
import com.sadafm.userservice.social.event.NewFollowerEvent;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.runtime.event.annotation.EventListener;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.Async;
import io.micronaut.transaction.annotation.TransactionalEventListener;
import jakarta.inject.Singleton;
import jakarta.transaction.Transactional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Singleton
@Slf4j
@RequiredArgsConstructor
class NewFollowerNotificationListenerImpl {

    private final NotificationService notifications;
    private final SocialRelationships follows;
    private final NotificationStore store;
    private final NotificationStreamRegistry streams;

    @EventListener
    @Async(TaskExecutors.BLOCKING)
    void onNewFollower(NewFollowerEvent event) {
        try {
            if (!follows.existsFollow(event.followerId(), event.targetId())) {
                return;
            }
            notifications.notifyNewFollower(event.followerId(), event.targetId());
            emitRelationship(event.followerId(), event.targetId(), true);
        } catch (RuntimeException e) {
            log.warn("Could not dispatch NEW_FOLLOWER notification {} -> {}", event.followerId(), event.targetId(), e);
        }
    }

    @TransactionalEventListener
    @Transactional(Transactional.TxType.REQUIRES_NEW)
    void onFollowRemoved(FollowRemovedEvent event) {
        try {
            store.clearDedup(NotificationDeduplication.buildDedupKey(NotificationType.NEW_FOLLOWER,
                    event.followerId(), event.followerId(), event.targetId()));
            emitRelationship(event.followerId(), event.targetId(), false);
        } catch (RuntimeException e) {
            log.warn("Could not clear new-follower dedup key for {} -> {}", event.followerId(), event.targetId(), e);
        }
    }

    /** Push the new follow state to every session of both users (any device). */
    private void emitRelationship(java.util.UUID followerId, java.util.UUID targetId, boolean following) {
        boolean followsBack = follows.existsFollow(targetId, followerId);
        streams.emitRelationship(followerId,
                new RelationshipChangedResponse(targetId, following, followsBack));
        streams.emitRelationship(targetId,
                new RelationshipChangedResponse(followerId, followsBack, following));
    }

    @TransactionalEventListener
    void onUserDeleted(UserDeletedEvent event) {
        try {
            store.deleteDeviceTokens(event.userId());
            store.deleteByRecipientId(event.userId());
        } catch (RuntimeException e) {
            log.warn("Could not clean up notifications for deleted user {}", event.userId(), e);
        }
    }
}
