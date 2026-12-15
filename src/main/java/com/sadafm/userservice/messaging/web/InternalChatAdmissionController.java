package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.dto.ChatAdmissionRequest;
import com.sadafm.userservice.messaging.dto.ChatEligibilityResponse;
import com.sadafm.userservice.messaging.service.ChatEligibilityService;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpHeaders;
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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/** Separate machine-to-machine credential. Never route this path through the public web proxy. */
@Controller("/_sadafm/internal/chat-admission")
@Requires(property = "messaging.pilot.enabled", value = "true")
@Requires(property = "messaging.admission.enabled", value = "true")
@Secured(SecurityRule.IS_ANONYMOUS)
@ExecuteOn(TaskExecutors.VIRTUAL)
@Validated
class InternalChatAdmissionController {
    private static final String SECRET_HEADER = "X-Chat-Admission-Secret";
    private final ChatEligibilityService eligibility;
    private final byte[] secret;

    InternalChatAdmissionController(ChatEligibilityService eligibility, @Value("${messaging.admission.secret:}") String secret) {
        this.eligibility = eligibility;
        this.secret = secret.getBytes(StandardCharsets.UTF_8);
    }

    @Post("/authorize")
    HttpResponse<ChatEligibilityResponse> authorize(@Nullable @Header(SECRET_HEADER) String presented,
                                                   @Body @Valid ChatAdmissionRequest request) {
        if (secret.length < 32 || presented == null || presented.length() > 256
                || !MessageDigest.isEqual(secret, presented.getBytes(StandardCharsets.UTF_8))) {
            return HttpResponse.unauthorized();
        }
        // Every event gets a fresh PostgreSQL decision. This never issues a reusable grant.
        return HttpResponse.ok(new ChatEligibilityResponse(eligibility.mayStartChat(request.sender(), request.recipient())))
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store");
    }
}
