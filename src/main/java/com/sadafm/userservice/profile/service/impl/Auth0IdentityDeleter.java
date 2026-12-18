package com.sadafm.userservice.profile.service.impl;

import com.sadafm.userservice.profile.config.Auth0ManagementProperties;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.client.HttpClient;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import io.micronaut.http.uri.UriBuilder;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.annotation.PreDestroy;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;

import java.net.MalformedURLException;
import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Deletes the caller's Auth0 user via the Management API using Micronaut's declarative {@link Auth0ManagementClient}
 * when {@code auth0.management.*} credentials are configured. Failures are logged rather than thrown so local account
 * deletion remains idempotent.
 */
@Singleton
@Slf4j
class Auth0IdentityDeleter implements AutoCloseable {

    private static final long EXPIRY_BUFFER_SECONDS = 60;

    private final Auth0ManagementProperties properties;
    @Nullable
    private final Auth0ManagementClient client;
    @Nullable
    private final HttpClient ownedHttpClient;
    private final ReentrantLock tokenLock = new ReentrantLock();
    private volatile CachedToken cachedToken;

    @Inject
    Auth0IdentityDeleter(Auth0ManagementProperties properties, @Nullable Auth0ManagementClient client) {
        this.properties = properties;
        this.client = properties.isConfigured() ? client : null;
        this.ownedHttpClient = null;
    }

    Auth0IdentityDeleter(Auth0ManagementProperties properties) {
        this.properties = properties;
        if (properties.isConfigured()) {
            HttpClient created = createClient(properties);
            this.ownedHttpClient = created;
            this.client = new BlockingHttpAdapter(created);
        } else {
            this.ownedHttpClient = null;
            this.client = null;
        }
    }

    private static HttpClient createClient(Auth0ManagementProperties properties) {
        try {
            return HttpClient.create(URI.create(properties.scheme() + "://" + properties.domain()).toURL());
        } catch (MalformedURLException e) {
            throw new IllegalStateException("Invalid Auth0 management domain: " + properties.domain(), e);
        }
    }

    void deleteUser(@Nullable String auth0Subject) {
        if (client == null || auth0Subject == null || auth0Subject.isBlank()) {
            return;
        }
        try {
            String token = managementToken();
            client.deleteUser(auth0Subject, "Bearer " + token);
            log.info("Deleted Auth0 identity");
        } catch (HttpClientResponseException e) {
            if (e.getStatus() == HttpStatus.NOT_FOUND) {
                log.info("Auth0 identity was already absent");
            } else {
                log.warn("Auth0 identity deletion returned status {}", e.getStatus());
            }
        } catch (RuntimeException e) {
            log.warn("Could not delete Auth0 identity: {}", e.getClass().getSimpleName());
        }
    }

    private String managementToken() {
        Instant now = Instant.now();
        CachedToken current = cachedToken;
        if (current != null && current.isValid(now)) {
            return current.token();
        }
        tokenLock.lock();
        try {
            now = Instant.now();
            current = cachedToken;
            if (current != null && current.isValid(now)) {
                return current.token();
            }
            TokenRequest payload = new TokenRequest(
                    properties.clientId(),
                    properties.clientSecret(),
                    "https://" + properties.domain() + "/api/v2/",
                    "client_credentials");
            TokenResponse response = client.requestToken(payload);
            long ttl = Math.max(0, response.expires_in() - EXPIRY_BUFFER_SECONDS);
            cachedToken = new CachedToken(response.access_token(), now.plusSeconds(ttl));
            return response.access_token();
        } finally {
            tokenLock.unlock();
        }
    }

    @PreDestroy
    @Override
    public void close() {
        if (ownedHttpClient != null) {
            ownedHttpClient.close();
        }
    }

    private record CachedToken(String token, Instant expiresAt) {
        boolean isValid(Instant now) {
            return now.isBefore(expiresAt);
        }
    }

    private record BlockingHttpAdapter(HttpClient http) implements Auth0ManagementClient {
        @Override
        public TokenResponse requestToken(TokenRequest payload) {
            return http.toBlocking().retrieve(
                    HttpRequest.POST("/oauth/token", payload).contentType(MediaType.APPLICATION_JSON_TYPE),
                    TokenResponse.class);
        }

        @Override
        public HttpResponse<?> deleteUser(String id, String authorization) {
            URI uri = UriBuilder.of("/api/v2/users/{id}").expand(Map.of("id", id));
            return http.toBlocking().exchange(HttpRequest.DELETE(uri).header("Authorization", authorization));
        }
    }

    @Serdeable.Serializable
    record TokenRequest(String client_id, String client_secret, String audience, String grant_type) {
    }

    @Serdeable.Deserializable
    record TokenResponse(String access_token, long expires_in) {
    }
}
