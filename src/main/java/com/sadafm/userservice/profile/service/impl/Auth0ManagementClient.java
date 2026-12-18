package com.sadafm.userservice.profile.service.impl;

import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Delete;
import io.micronaut.http.annotation.Header;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.client.annotation.Client;

/**
 * Declarative Micronaut HTTP client for Auth0's Management API.
 * Instantiated only when {@code auth0.management.*} credentials are non-empty.
 */
@Client("${auth0.management.scheme:https}://${auth0.management.domain}")
@Requires(property = "auth0.management.domain", notEquals = "")
@Requires(property = "auth0.management.client-id", notEquals = "")
@Requires(property = "auth0.management.client-secret", notEquals = "")
interface Auth0ManagementClient {

    @Post(value = "/oauth/token", processes = MediaType.APPLICATION_JSON)
    Auth0IdentityDeleter.TokenResponse requestToken(@Body Auth0IdentityDeleter.TokenRequest payload);

    @Delete("/api/v2/users/{id}")
    HttpResponse<?> deleteUser(@PathVariable String id, @Header(HttpHeaders.AUTHORIZATION) String authorization);
}
