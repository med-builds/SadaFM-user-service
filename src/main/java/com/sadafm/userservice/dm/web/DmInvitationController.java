package com.sadafm.userservice.dm.web;

import com.sadafm.userservice.dm.dto.RoomInvitationRequest;
import com.sadafm.userservice.dm.service.DmService;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.security.InternalServiceAuthorization;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Header;
import io.micronaut.http.annotation.Post;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;

@Validated
@ExecuteOn(TaskExecutors.BLOCKING)
@Secured(SecurityRule.IS_ANONYMOUS)
@Controller("/api/v1/notifications/internal/chat-invitations")
class DmInvitationController {
    private final InternalServiceAuthorization authorization;
    private final DmService dm;

    DmInvitationController(InternalServiceAuthorization authorization, DmService dm) {
        this.authorization = authorization;
        this.dm = dm;
    }

    @Post
    HttpResponse<Void> invite(@Nullable @Header("X-Internal-Service-Secret") String secret,
                             @Valid @Body RoomInvitationRequest request) {
        if (!authorization.authorized(secret)) {
            throw ProblemType.UNAUTHORIZED.because("Missing or invalid internal service secret");
        }
        dm.sendInvitation(request);
        return HttpResponse.noContent();
    }
}
