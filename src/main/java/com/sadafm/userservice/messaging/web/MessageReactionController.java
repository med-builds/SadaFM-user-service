package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.dto.MessageReactionsResponse;
import com.sadafm.userservice.messaging.dto.SetMessageReactionRequest;
import com.sadafm.userservice.messaging.service.MessageReactionService;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Delete;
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

@Controller("/api/v1/conversations/{conversationId}/messages/{messageId}/reaction")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
@RequiredArgsConstructor
class MessageReactionController {

    private final MessageReactionService reactions;

    @Put
    MessageReactionsResponse put(@CurrentUser UUID actorId, @PathVariable UUID conversationId,
                                 @PathVariable UUID messageId, @Body @Valid SetMessageReactionRequest request) {
        return reactions.put(actorId, conversationId, messageId, request.emoji());
    }

    @Delete
    MessageReactionsResponse remove(@CurrentUser UUID actorId, @PathVariable UUID conversationId,
                                    @PathVariable UUID messageId) {
        return reactions.remove(actorId, conversationId, messageId);
    }
}
