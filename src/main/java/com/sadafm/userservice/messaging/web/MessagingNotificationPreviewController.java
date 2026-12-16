package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationPreviewResponse;
import com.sadafm.userservice.messaging.service.MessagingNotificationPreviewService;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.HttpResponse;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;

import java.util.UUID;

@Controller("/api/v1/conversations")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
class MessagingNotificationPreviewController {
    private final MessagingNotificationPreviewService previews;

    MessagingNotificationPreviewController(MessagingNotificationPreviewService previews) {
        this.previews = previews;
    }

    @Get("/{conversationId}/notification-preview/{messageId}")
    HttpResponse<MessagingNotificationPreviewResponse> preview(
            @CurrentUser UUID recipientId, @PathVariable UUID conversationId, @PathVariable UUID messageId) {
        return previews.find(recipientId, conversationId, messageId)
                .map(HttpResponse::ok)
                .orElseGet(HttpResponse::notFound);
    }
}
