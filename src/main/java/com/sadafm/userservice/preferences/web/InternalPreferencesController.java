package com.sadafm.userservice.preferences.web;

import com.sadafm.userservice.preferences.service.PresencePreferences;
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
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.UUID;

/**
 * Service-to-service presence visibility endpoint owned by the {@code preferences} feature.
 * Preserves the {@code /api/v1/notifications/internal/presence-visibility} path for {@code live-communication-service}.
 */
@Controller("/api/v1/notifications/internal")
@Secured(SecurityRule.IS_ANONYMOUS)
@ExecuteOn(TaskExecutors.BLOCKING)
@Validated
@RequiredArgsConstructor
class InternalPreferencesController {

    private final PresencePreferences presencePreferences;
    private final InternalServiceAuthorization authorization;

    @Post("/presence-visibility")
    HttpResponse<List<UUID>> visibleUsers(
            @Nullable @Header("X-Internal-Service-Secret") String providedSecret,
            @Body @Size(max = 500) List<@NotNull UUID> userIds) {
        if (!authorization.authorized(providedSecret)) {
            return HttpResponse.unauthorized();
        }
        return HttpResponse.ok(presencePreferences.visibleUsers(userIds));
    }
}
