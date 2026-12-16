package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.dto.MessagingNotice;
import com.sadafm.userservice.messaging.dto.MessagingNotificationPreviewResponse;
import com.sadafm.userservice.messaging.repository.MessagingNotificationPreviewStore;
import com.sadafm.userservice.messaging.service.MessagingNoticeEligibility;
import com.sadafm.userservice.messaging.service.MessagingNotificationPreviewService;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;

import java.util.Optional;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
final class MessagingNotificationPreviewServiceImpl implements MessagingNotificationPreviewService {
    private final MessagingNoticeEligibility eligibility;
    private final MessagingNotificationPreviewStore previews;

    MessagingNotificationPreviewServiceImpl(
            MessagingNoticeEligibility eligibility, MessagingNotificationPreviewStore previews) {
        this.eligibility = eligibility;
        this.previews = previews;
    }

    @Override
    public Optional<MessagingNotificationPreviewResponse> find(
            UUID userId, UUID conversationId, UUID messageId) {
        return eligibility.eligible(userId, messageId)
                .filter(MessagingNotice::previewAllowed)
                .filter(notice -> conversationId.equals(notice.conversationId()))
                .flatMap(notice -> previews.find(userId, conversationId, messageId));
    }
}
