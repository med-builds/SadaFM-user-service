package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationDetailsResponse;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.dto.ConversationReadResponse;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.MessagingPrivacyResponse;
import com.sadafm.userservice.messaging.dto.UpdateMessagingPrivacyRequest;
import com.sadafm.userservice.messaging.dto.ReportMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.messaging.service.MessagingAdmissionLimiter;
import io.micronaut.http.HttpStatus;
import io.lettuce.core.RedisException;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.annotation.Put;
import io.micronaut.http.annotation.QueryValue;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

@Controller("/api/v1/conversations")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
@RequiredArgsConstructor
class ConversationController {

    private final ConversationService conversations;
    private final MessagingAdmissionLimiter limiter;

    @Get
    HttpResponse<ConversationInboxResponse> inbox(
            @CurrentUser UUID userId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @Nullable @QueryValue Instant beforeActivityAt,
            @Nullable @QueryValue UUID beforeConversationId,
            @QueryValue(defaultValue = "false") boolean unreadOnly,
            @Nullable @QueryValue @Size(max = 80) String query) {
        return privateResponse(HttpResponse.ok(conversations.inbox(userId, size, beforeActivityAt,
                beforeConversationId, unreadOnly, query == null ? "" : query)));
    }

    @Get("/{conversationId}")
    HttpResponse<ConversationDetailsResponse> details(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        return privateResponse(HttpResponse.ok(conversations.details(userId, conversationId)));
    }

    @Get("/with/{recipientId}")
    HttpResponse<ConversationDetailsResponse> withRecipient(@CurrentUser UUID userId, @PathVariable UUID recipientId) {
        return privateResponse(HttpResponse.ok(conversations.withRecipient(userId, recipientId)));
    }

    @Get("/privacy")
    HttpResponse<MessagingPrivacyResponse> privacy(@CurrentUser UUID userId) {
        return privateResponse(HttpResponse.ok(conversations.privacy(userId)));
    }

    @Put("/privacy")
    HttpResponse<?> updatePrivacy(@CurrentUser UUID userId, @Body @Valid UpdateMessagingPrivacyRequest request) {
        conversations.updatePrivacy(userId, request);
        return privateResponse(HttpResponse.noContent());
    }

    @Post
    HttpResponse<ConversationMessageResponse> start(
            @CurrentUser UUID userId,
            @Body @Valid StartConversationRequest request) {
        HttpResponse<ConversationMessageResponse> denied = checkAdmission(
                userId, request.recipientId(), null, request.clientMessageId(), request.text());
        return denied != null ? denied : privateResponse(HttpResponse.created(conversations.start(userId, request)));
    }

    @Post("/{conversationId}/messages")
    HttpResponse<ConversationMessageResponse> send(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @Body @Valid SendMessageRequest request) {
        UUID recipient = conversations.recipientForSend(userId, conversationId);
        HttpResponse<ConversationMessageResponse> denied = checkAdmission(
                userId, recipient, conversationId, request.clientMessageId(), request.text());
        return denied != null ? denied : privateResponse(HttpResponse.created(conversations.send(userId, conversationId, request)));
    }

    @Get("/{conversationId}/messages")
    HttpResponse<ChatMessageHistoryResponse> history(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @Nullable @QueryValue @Min(1) Long beforeSequence) {
        return privateResponse(HttpResponse.ok(conversations.history(userId, conversationId, size, beforeSequence)));
    }

    @Post("/{conversationId}/messages/{messageId}/report")
    HttpResponse<?> report(@CurrentUser UUID userId, @PathVariable UUID conversationId,
                           @PathVariable UUID messageId, @Body @Valid ReportMessageRequest request) {
        conversations.reportMessage(userId, conversationId, messageId, request);
        return privateResponse(HttpResponse.noContent());
    }

    @Put("/{conversationId}/read")
    HttpResponse<ConversationReadResponse> advanceRead(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @Body @Valid AdvanceConversationReadRequest request) {
        return privateResponse(HttpResponse.ok(new ConversationReadResponse(
                conversations.advanceRead(userId, conversationId, request))));
    }

    private @Nullable HttpResponse<ConversationMessageResponse> checkAdmission(
            UUID senderId, UUID recipientId, @Nullable UUID conversationId, UUID clientMessageId, String text) {
        if (!limiter.configured()) {
            return privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
        }
        Duration delay;
        try {
            delay = limiter.reserve(senderId, recipientId);
        } catch (RedisException unavailable) {
            return privateResponse(HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE));
        }
        if (delay.isZero() || conversations.isExactRetry(senderId, recipientId, conversationId, clientMessageId, text)) {
            // The command still rechecks membership, current permissions and visibility under the pair lock.
            return null;
        }
        return privateResponse(HttpResponse.<ConversationMessageResponse>status(HttpStatus.TOO_MANY_REQUESTS))
                .header("Retry-After", Long.toString(Math.max(1, delay.toSeconds() + (delay.toMillisPart() > 0 ? 1 : 0))));
    }

    private static <T> MutableHttpResponse<T> privateResponse(MutableHttpResponse<T> response) {
        return response
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store")
                .header(HttpHeaders.VARY, HttpHeaders.AUTHORIZATION);
    }
}
