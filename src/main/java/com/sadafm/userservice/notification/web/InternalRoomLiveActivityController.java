package com.sadafm.userservice.notification.web;

import com.sadafm.userservice.notification.service.RoomLiveActivities;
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
import io.micronaut.serde.annotation.Serdeable;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;

import java.util.UUID;

/** Internal only; the live service is responsible for current room membership. */
@Controller("/api/v1/notifications/internal/room-live-activities")
@Secured(SecurityRule.IS_ANONYMOUS)
@ExecuteOn(TaskExecutors.BLOCKING)
@Validated
@RequiredArgsConstructor
class InternalRoomLiveActivityController {
    private final RoomLiveActivities activities;
    private final InternalServiceAuthorization authorization;

    @Serdeable.Deserializable
    record Register(@NotNull UUID userId, @NotNull UUID roomId,
                    @NotBlank @Pattern(regexp = "^[0-9a-f]{32}$") String activityId,
                    @NotBlank @Size(min = 10, max = 4096) @Pattern(regexp = "^[A-Za-z0-9_:.-]+$") String fcmToken,
                    @NotBlank @Pattern(regexp = "^(?:[0-9a-f]{2}){16,256}$") String pushToken) {
        @Override public String toString() { return "LiveActivityRegister[redacted]"; }
    }

    @Serdeable.Deserializable
    record Revoke(@NotNull UUID userId, @NotNull UUID roomId,
                  @NotBlank @Pattern(regexp = "^[0-9a-f]{32}$") String activityId) {}

    @Serdeable.Deserializable
    record End(@NotNull UUID roomId, @Nullable UUID userId,
               @Nullable @Pattern(regexp = "^[0-9a-f]{32}$") String activityId) {}

    @Post("/register")
    HttpResponse<Void> register(@Nullable @Header("X-Internal-Service-Secret") String secret,
                                @Body @Valid Register request) {
        if (!authorization.authorized(secret)) return HttpResponse.unauthorized();
        activities.register(request.userId(), request.roomId(), request.activityId(), request.fcmToken(), request.pushToken());
        return HttpResponse.noContent();
    }

    @Post("/revoke")
    HttpResponse<Void> revoke(@Nullable @Header("X-Internal-Service-Secret") String secret,
                              @Body @Valid Revoke request) {
        if (!authorization.authorized(secret)) return HttpResponse.unauthorized();
        activities.revoke(request.userId(), request.roomId(), request.activityId());
        return HttpResponse.noContent();
    }

    @Post("/end")
    HttpResponse<Void> end(@Nullable @Header("X-Internal-Service-Secret") String secret,
                           @Body @Valid End request) {
        if (!authorization.authorized(secret)) return HttpResponse.unauthorized();
        if (request.activityId() != null && request.userId() == null) return HttpResponse.badRequest();
        activities.end(request.roomId(), request.userId(), request.activityId());
        return HttpResponse.noContent();
    }
}
