package com.sadafm.userservice.notification.service;

import com.sadafm.userservice.notification.dto.NotificationResponse;
import io.micronaut.validation.Validated;
import jakarta.validation.constraints.NotNull;

import java.util.Map;
import java.util.UUID;

@Validated
public interface PushService {

    /**
     * Dispatches FCM push messages for offline recipients on Virtual Threads,
     * bounded by the configured concurrency semaphore. Automatically removes
     * tokens FCM reports as unregistered.
     */
    void sendBatch(@NotNull Map<UUID, NotificationResponse> notificationsByRecipient);
}
