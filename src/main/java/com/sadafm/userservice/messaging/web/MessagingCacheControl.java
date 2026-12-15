package com.sadafm.userservice.messaging.web;

import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.annotation.ResponseFilter;
import io.micronaut.http.annotation.ServerFilter;

import java.util.Arrays;

@ServerFilter({"/api/v1/conversations", "/api/v1/conversations/**",
        "/api/v1/message-requests", "/api/v1/message-requests/**"})
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingCacheControl {
    @ResponseFilter
    void privateResponse(MutableHttpResponse<?> response) {
        var headers = response.getHeaders();
        headers.set(HttpHeaders.CACHE_CONTROL, "private, no-store");
        boolean variesByAuthorization = headers.getAll(HttpHeaders.VARY).stream()
                .flatMap(value -> Arrays.stream(value.split(",")))
                .map(String::strip)
                .anyMatch(value -> value.equals("*") || value.equalsIgnoreCase(HttpHeaders.AUTHORIZATION));
        if (!variesByAuthorization) headers.add(HttpHeaders.VARY, HttpHeaders.AUTHORIZATION);
    }
}
