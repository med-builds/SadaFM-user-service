package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.dto.ConversationMuteResponse;
import com.sadafm.userservice.messaging.dto.ConversationUnreadSummaryResponse;
import com.sadafm.userservice.messaging.dto.UpdateConversationMuteRequest;
import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.domain.MessagePayload;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageUpdatesResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageContextResponse;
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
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpResponse;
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
    private final MessageSendAdmission admission;

    @Get
    HttpResponse<ConversationInboxResponse> inbox(
            @CurrentUser UUID userId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @Nullable @QueryValue Instant beforeActivityAt,
            @Nullable @QueryValue UUID beforeConversationId,
            @QueryValue(defaultValue = "false") boolean unreadOnly,
            @Nullable @QueryValue @Size(max = 80) String query) {
        return HttpResponse.ok(conversations.inbox(userId, size, beforeActivityAt,
                beforeConversationId, unreadOnly, query == null ? "" : query));
    }

    @Get("/unread-summary")
    HttpResponse<ConversationUnreadSummaryResponse> unreadSummary(@CurrentUser UUID userId) {
        return HttpResponse.ok(conversations.unreadSummary(userId));
    }

    @Put("/{conversationId}/mute")
    HttpResponse<ConversationMuteResponse> updateMute(@CurrentUser UUID userId, @PathVariable UUID conversationId,
                                                      @Body @Valid UpdateConversationMuteRequest request) {
        return HttpResponse.ok(conversations.updateMute(userId, conversationId, request));
    }

    @Get("/{conversationId}")
    HttpResponse<ConversationDetailsResponse> details(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        return HttpResponse.ok(conversations.details(userId, conversationId));
    }

    @Get("/with/{recipientId}")
    HttpResponse<ConversationDetailsResponse> withRecipient(@CurrentUser UUID userId, @PathVariable UUID recipientId) {
        return HttpResponse.ok(conversations.withRecipient(userId, recipientId));
    }

    @Get("/privacy")
    HttpResponse<MessagingPrivacyResponse> privacy(@CurrentUser UUID userId) {
        return HttpResponse.ok(conversations.privacy(userId));
    }

    @Put("/privacy")
    HttpResponse<?> updatePrivacy(@CurrentUser UUID userId, @Body @Valid UpdateMessagingPrivacyRequest request) {
        conversations.updatePrivacy(userId, request);
        return HttpResponse.noContent();
    }

    @Post
    HttpResponse<ConversationMessageResponse> start(
            @CurrentUser UUID userId,
            @Body @Valid StartConversationRequest request) {
        var prepared = conversations.prepareStart(userId, request);
        return admission.send(userId, prepared, () -> true,
                () -> HttpResponse.created(conversations.start(userId, request)));
    }

    @Post("/{conversationId}/messages")
    HttpResponse<ConversationMessageResponse> send(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @Body @Valid SendMessageRequest request) {
        var body = MessagePayload.text(request.text()).replyingTo(request.replyToMessageId());
        var prepared = conversations.prepareSend(userId, conversationId, request.clientMessageId(), body);
        return admission.send(userId, prepared, () -> true,
                () -> HttpResponse.created(conversations.send(userId, conversationId, request)));
    }

    @Get("/{conversationId}/messages")
    HttpResponse<ChatMessageHistoryResponse> history(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
            @Nullable @QueryValue @Min(1) Long beforeSequence) {
        return HttpResponse.ok(conversations.history(userId, conversationId, size, beforeSequence));
    }

    @Get("/{conversationId}/messages/after")
    HttpResponse<ChatMessageUpdatesResponse> newerMessages(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @QueryValue @Min(0) long afterSequence,
            @QueryValue(defaultValue = "" + MessagingConstants.DEFAULT_PAGE_SIZE)
            @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size) {
        return HttpResponse.ok(conversations.newerMessages(userId, conversationId, size, afterSequence));
    }

    @Get("/{conversationId}/messages/{messageId}/context")
    HttpResponse<ChatMessageContextResponse> context(
            @CurrentUser UUID userId, @PathVariable UUID conversationId, @PathVariable UUID messageId) {
        return HttpResponse.ok(conversations.context(userId, conversationId, messageId));
    }

    @Post("/{conversationId}/messages/{messageId}/report")
    HttpResponse<?> report(@CurrentUser UUID userId, @PathVariable UUID conversationId,
                           @PathVariable UUID messageId, @Body @Valid ReportMessageRequest request) {
        conversations.reportMessage(userId, conversationId, messageId, request);
        return HttpResponse.noContent();
    }

    @Put("/{conversationId}/read")
    HttpResponse<ConversationReadResponse> advanceRead(
            @CurrentUser UUID userId,
            @PathVariable UUID conversationId,
            @Body @Valid AdvanceConversationReadRequest request) {
        return HttpResponse.ok(conversations.advanceRead(userId, conversationId, request));
    }
}


