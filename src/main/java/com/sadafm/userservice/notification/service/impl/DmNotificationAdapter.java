package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.dm.dto.DmStreamEvent;
import com.sadafm.userservice.dm.service.DmService.NotificationFanoutPort;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.Async;
import jakarta.inject.Singleton;

import java.util.UUID;

@Singleton
class DmNotificationAdapter implements NotificationFanoutPort {
    private final NotificationStreamRegistry streams;
    private final FcmPushServiceImpl push;

    DmNotificationAdapter(NotificationStreamRegistry streams, FcmPushServiceImpl push) {
        this.streams = streams;
        this.push = push;
    }

    @Override
    public void emitStream(UUID userId, String eventType, DmStreamEvent payload) {
        streams.emitTransient(userId, eventType, payload);
    }

    @Override
    public boolean isOnline(UUID userId) {
        return streams.isOnline(userId);
    }

    @Override
    @Async(TaskExecutors.BLOCKING)
    public void sendCoalescedPush(UUID recipientId, UUID conversationId, boolean request, String body) {
        push.sendDirectMessage(recipientId, conversationId, request, body);
    }
}
