package com.sadafm.userservice.messaging.web;

import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.annotation.ResponseFilter;
import io.micronaut.http.annotation.ServerFilter;

@ServerFilter({"/api/v1/conversations", "/api/v1/conversations/**",
        "/api/v1/message-requests", "/api/v1/message-requests/**"})
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingCacheControl {
    @ResponseFilter
    void privateResponse(MutableHttpResponse<?> response) {
        response.getHeaders().set(HttpHeaders.CACHE_CONTROL, "private, no-store");
    }
}
