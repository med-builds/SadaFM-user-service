package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationPreviewResponse;
import com.sadafm.userservice.messaging.repository.MessagingNotificationPreviewStore;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;

import java.util.Optional;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
public final class MessagingNotificationPreviewService {
    private final MessagingNoticeEligibility eligibility;
    private final MessagingNotificationPreviewStore previews;

    MessagingNotificationPreviewService(
            MessagingNoticeEligibility eligibility, MessagingNotificationPreviewStore previews) {
        this.eligibility = eligibility;
        this.previews = previews;
    }

    public Optional<MessagingNotificationPreviewResponse> find(
            UUID userId, UUID conversationId, UUID messageId) {
        return eligibility.eligible(userId, messageId)
                .filter(MessagingNotice::previewAllowed)
                .filter(notice -> conversationId.equals(notice.conversationId()))
                .flatMap(notice -> previews.find(userId, conversationId, messageId));
    }
}
