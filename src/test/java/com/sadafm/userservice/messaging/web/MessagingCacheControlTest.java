package com.sadafm.userservice.messaging.web;

import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MessagingCacheControlTest {
    private final MessagingCacheControl filter = new MessagingCacheControl();

    @Test
    void keepsCorsVariationAndDoesNotDuplicateAuthorization() {
        var response = HttpResponse.notFound().header(HttpHeaders.VARY, HttpHeaders.ORIGIN);
        filter.privateResponse(response);
        filter.privateResponse(response);
        assertEquals("private, no-store", response.getHeaders().get(HttpHeaders.CACHE_CONTROL));
        assertEquals(List.of(HttpHeaders.ORIGIN, HttpHeaders.AUTHORIZATION),
                response.getHeaders().getAll(HttpHeaders.VARY));
    }

    @Test
    void preservesWildcardVariation() {
        var response = HttpResponse.ok().header(HttpHeaders.VARY, "*");
        filter.privateResponse(response);
        assertEquals(List.of("*"), response.getHeaders().getAll(HttpHeaders.VARY));
    }
}
