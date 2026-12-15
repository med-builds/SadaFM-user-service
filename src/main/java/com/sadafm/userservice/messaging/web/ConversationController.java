package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.dto.ConversationReadResponse;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.service.ConversationService;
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
import lombok.RequiredArgsConstructor;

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

    @Get
    HttpResponse<ConversationInboxResponse> inbox(
            @CurrentUser UUID userId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @Nullable @QueryValue Instant beforeActivityAt,
            @Nullable @QueryValue UUID beforeConversationId) {
        return privateResponse(HttpResponse.ok(conversations.inbox(userId, size, beforeActivityAt, beforeConversationId)));
    }

    @Post
    HttpResponse<ConversationMessageResponse> start(
            @CurrentUser UUID userId,
            @Body @Valid StartConversationRequest request) {
        return privateResponse(HttpResponse.created(conversations.start(userId, request)));
    }

    @Post("/{conversationId}/messages")
    HttpResponse<ConversationMessageResponse> send(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @Body @Valid SendMessageRequest request) {
        return privateResponse(HttpResponse.created(conversations.send(userId, conversationId, request)));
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

    @Put("/{conversationId}/read")
    HttpResponse<ConversationReadResponse> advanceRead(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @Body @Valid AdvanceConversationReadRequest request) {
        return privateResponse(HttpResponse.ok(new ConversationReadResponse(
                conversations.advanceRead(userId, conversationId, request))));
    }

    private static <T> MutableHttpResponse<T> privateResponse(MutableHttpResponse<T> response) {
        return response
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store")
                .header(HttpHeaders.VARY, HttpHeaders.AUTHORIZATION);
    }
}
