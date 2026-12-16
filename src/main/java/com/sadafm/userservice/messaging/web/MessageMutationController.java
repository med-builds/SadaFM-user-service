package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.dto.ChatMessageActionsResponse;
import com.sadafm.userservice.messaging.dto.EditChatMessageRequest;
import com.sadafm.userservice.messaging.dto.EditChatMessageResponse;
import com.sadafm.userservice.messaging.dto.MessageReactionsResponse;
import com.sadafm.userservice.messaging.dto.SetMessageReactionRequest;
import com.sadafm.userservice.messaging.service.MessageMutationService;
import com.sadafm.userservice.messaging.service.MessageReactionService;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Delete;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Patch;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Put;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

import java.util.UUID;

@Controller("/api/v1/conversations/{conversationId}/messages/{messageId}")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
@RequiredArgsConstructor
class MessageMutationController {
    private final MessageMutationService mutations;
    private final MessageReactionService reactions;

    @Get("/actions")
    HttpResponse<ChatMessageActionsResponse> actions(@CurrentUser UUID actor, @PathVariable UUID conversationId,
                                                    @PathVariable UUID messageId) {
        return HttpResponse.ok(mutations.actions(actor, conversationId, messageId));
    }

    @Patch
    HttpResponse<EditChatMessageResponse> edit(@CurrentUser UUID actor, @PathVariable UUID conversationId,
                                              @PathVariable UUID messageId, @Body @Valid EditChatMessageRequest request) {
        return HttpResponse.ok(mutations.edit(actor, conversationId, messageId, request));
    }

    @Delete("/for-me")
    HttpResponse<?> deleteForMe(@CurrentUser UUID actor, @PathVariable UUID conversationId, @PathVariable UUID messageId) {
        mutations.deleteForMe(actor, conversationId, messageId);
        return HttpResponse.noContent();
    }

    @Delete("/for-everyone")
    HttpResponse<?> deleteForEveryone(@CurrentUser UUID actor, @PathVariable UUID conversationId,
                                       @PathVariable UUID messageId) {
        mutations.deleteForEveryone(actor, conversationId, messageId);
        return HttpResponse.noContent();
    }

    @Put("/reaction")
    MessageReactionsResponse put(@CurrentUser UUID actorId, @PathVariable UUID conversationId,
                                 @PathVariable UUID messageId, @Body @Valid SetMessageReactionRequest request) {
        return reactions.put(actorId, conversationId, messageId, request.emoji());
    }

    @Delete("/reaction")
    MessageReactionsResponse remove(@CurrentUser UUID actorId, @PathVariable UUID conversationId,
                                    @PathVariable UUID messageId) {
        return reactions.remove(actorId, conversationId, messageId);
    }
}
