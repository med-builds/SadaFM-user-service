package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.MessagingModels.PendingMessageRequestsPage;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.annotation.QueryValue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

import java.time.Instant;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.Put;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.UUID;

@Controller("/api/v1/message-requests")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@RequiredArgsConstructor
class MessageRequestController {

    private final ConversationService conversations;

    @Get
    HttpResponse<List<PendingMessageRequestResponse>> pending(@CurrentUser UUID recipientId) {
        return HttpResponse.ok(conversations.pendingRequests(recipientId));
    }

    @Get("/page")
    HttpResponse<PendingMessageRequestsPage> page(@CurrentUser UUID recipientId,
                                                   @QueryValue(defaultValue = "30") @Min(1) @Max(30) int size,
                                                   @Nullable @QueryValue Instant afterExpiresAt,
                                                   @Nullable @QueryValue UUID afterConversationId) {
        return HttpResponse.ok(
                conversations.pendingRequestsPage(recipientId, size, afterExpiresAt, afterConversationId));
    }

    @Get("/{conversationId}")
    HttpResponse<PendingMessageRequestResponse> request(
            @CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        return HttpResponse.ok(conversations.pendingRequest(recipientId, conversationId));
    }

    @Put("/{conversationId}/seen")
    HttpResponse<?> markSeen(@CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        conversations.markRequestSeen(recipientId, conversationId);
        return HttpResponse.noContent();
    }

    @Post("/{conversationId}/accept")
    HttpResponse<?> accept(@CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        if (!conversations.acceptRequest(recipientId, conversationId)) {
            throw ProblemType.MESSAGE_REQUEST_EXPIRED.because("This message request has expired");
        }
        return HttpResponse.noContent();
    }

    @Post("/{conversationId}/decline")
    HttpResponse<?> decline(@CurrentUser UUID recipientId, @PathVariable UUID conversationId) {
        conversations.declineRequest(recipientId, conversationId);
        return HttpResponse.noContent();
    }

}

