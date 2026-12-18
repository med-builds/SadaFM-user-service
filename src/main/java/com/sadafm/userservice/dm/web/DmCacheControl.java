package com.sadafm.userservice.dm.web;

import io.micronaut.http.HttpHeaders;
import io.micronaut.http.MutableHttpResponse;
import io.micronaut.http.annotation.ResponseFilter;
import io.micronaut.http.annotation.ServerFilter;

@ServerFilter({"/api/v1/dm", "/api/v1/dm/**"})
class DmCacheControl {
    @ResponseFilter
    void preventSharedCaching(MutableHttpResponse<?> response) {
        response.getHeaders().set(HttpHeaders.CACHE_CONTROL, "private, no-store");
    }
}
