package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.dto.MessagingNotificationPreviewResponse;

import java.util.Optional;
import java.util.UUID;

public interface MessagingNotificationPreviewService {
    Optional<MessagingNotificationPreviewResponse> find(UUID userId, UUID conversationId, UUID messageId);
}
