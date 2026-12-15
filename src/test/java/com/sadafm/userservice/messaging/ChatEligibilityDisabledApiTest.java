package com.sadafm.userservice.messaging;

import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpStatus;
import io.micronaut.web.router.Router;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

class ChatEligibilityDisabledApiTest extends ApiTestBase {
    @Inject
    Router router;

    @Test
    void routeIsAbsentByDefault() {
        var path = "/api/v1/users/me/chats/eligibility/" + id("bob");
        assertTrue(router.GET(path).isEmpty(), "the disabled pilot must not register the route");
        register("alice");
        // Security rejects authenticated requests to unregistered routes.
        assertProblem(HttpStatus.FORBIDDEN, null, () -> get(path, "alice"));
    }
}
