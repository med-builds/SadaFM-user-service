package com.sadafm.userservice.notification.web;

import com.sadafm.userservice.shared.security.InternalServiceAuthorization;
import com.sadafm.userservice.notification.dto.DispatchNotificationResponse;
import com.sadafm.userservice.notification.dto.InternalDispatchNotificationRequest;
import com.sadafm.userservice.notification.service.NotificationService;
import com.sadafm.userservice.preferences.service.PresencePreferences;
import com.sadafm.userservice.preferences.service.NotificationPreferences;
import io.micronaut.serde.annotation.Serdeable;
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
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.UUID;

/**
 * Service-to-service notification dispatch endpoint called by {@code live-communication-service}.
 * Never exposed via Vercel rewrites; authenticated via {@code X-Internal-Service-Secret} with dual-secret rotation.
 */
@Controller("/api/v1/notifications/internal")
@Secured(SecurityRule.IS_ANONYMOUS)
@ExecuteOn(TaskExecutors.BLOCKING)
@Validated
@RequiredArgsConstructor
class InternalNotificationController {

    private final NotificationService notifications;
    private final InternalServiceAuthorization authorization;
    private final PresencePreferences presencePreferences;
    private final NotificationPreferences preferences;

    @Serdeable.Deserializable
    record RoomInviteCandidates(@NotNull UUID actorId, @NotNull UUID roomId,
                                @NotNull @Size(max = 100) List<@NotNull UUID> recipientIds) {}

    @Post("/room-invite-candidates")
    HttpResponse<List<UUID>> roomInviteCandidates(
            @Nullable @Header("X-Internal-Service-Secret") String secret,
            @Body @Valid RoomInviteCandidates request) {
        if (!authorization.authorized(secret)) return HttpResponse.unauthorized();
        return HttpResponse.ok(preferences.roomInviteCandidates(request.actorId(), request.roomId(), request.recipientIds()));
    }

    @Post("/presence-visibility")
    HttpResponse<List<UUID>> visibleUsers(
            @Nullable @Header("X-Internal-Service-Secret") String providedSecret,
            @Body @Size(max = 500) List<@NotNull UUID> userIds) {
        if (!authorization.authorized(providedSecret)) {
            return HttpResponse.unauthorized();
        }
        return HttpResponse.ok(presencePreferences.visibleUsers(userIds));
    }

    @Post("/dispatch")
    HttpResponse<DispatchNotificationResponse> dispatch(
            @Nullable @Header("X-Internal-Service-Secret") String providedSecret,
            @Body @Valid InternalDispatchNotificationRequest request) {
        if (!authorization.authorized(providedSecret)) {
            return HttpResponse.unauthorized();
        }
        return HttpResponse.ok(notifications.dispatchInternal(request));
    }
}
