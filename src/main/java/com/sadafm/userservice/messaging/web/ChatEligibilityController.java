package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.dto.ChatEligibilityResponse;
import com.sadafm.userservice.messaging.service.ChatEligibilityService;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;

import java.util.UUID;

@Controller("/api/v1/users/me/chats")
@Requires(property = "messaging.pilot.enabled", value = "true")
@Secured(SecurityRule.IS_AUTHENTICATED)
@ExecuteOn(TaskExecutors.VIRTUAL)
class ChatEligibilityController {
    private final ChatEligibilityService chat;

    ChatEligibilityController(ChatEligibilityService chat) {
        this.chat = chat;
    }

    @Get("/eligibility/{recipientId}")
    HttpResponse<ChatEligibilityResponse> eligibility(@CurrentUser UUID caller, @PathVariable UUID recipientId) {
        return HttpResponse.ok(new ChatEligibilityResponse(chat.mayStartChat(caller, recipientId)))
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store")
                .header(HttpHeaders.VARY, HttpHeaders.AUTHORIZATION);
    }
}
