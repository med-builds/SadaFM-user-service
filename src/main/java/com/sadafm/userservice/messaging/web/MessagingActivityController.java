package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.dto.MessagingNotificationActivity;
import com.sadafm.userservice.messaging.service.MessagingActivity;
import com.sadafm.userservice.shared.security.CurrentUser;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Put;
import io.micronaut.http.annotation.Status;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import java.util.UUID;

@Validated
@Secured(SecurityRule.IS_AUTHENTICATED)
@Controller("/api/v1/conversations")
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingActivityController {
    private final MessagingActivity activity;

    MessagingActivityController(MessagingActivity activity) {
        this.activity = activity;
    }

    @Put("/notification-activity")
    @Status(HttpStatus.NO_CONTENT)
    @ExecuteOn(TaskExecutors.BLOCKING)
    void update(@CurrentUser UUID userId, @Body @Valid MessagingNotificationActivity request) {
        activity.update(userId, request);
    }
}
