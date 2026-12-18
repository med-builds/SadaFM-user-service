package com.sadafm.userservice.shared.security;

import com.sadafm.userservice.shared.observability.BusinessMetrics;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.core.order.Ordered;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.RequestFilter;
import io.micronaut.http.annotation.ServerFilter;
import io.micronaut.http.filter.ServerFilterPhase;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Non-blocking DPoP {@code jti} replay protection filter executed right after {@code SecurityFilter}.
 * Claims the verified {@code jti} in Redis asynchronously ({@code SET NX EX}) so Upstash latency never blocks
 * Netty event-loop threads.
 */
@ServerFilter("/**")
@Requires(property = "dpop.enabled", value = "true")
@RequiredArgsConstructor
class DpopReplayFilter implements Ordered {

    private static final Logger LOG = LoggerFactory.getLogger(DpopReplayFilter.class);
    private static final MediaType PROBLEM_JSON = MediaType.of("application/problem+json");

    private final DpopProperties properties;
    private final StatefulRedisConnection<String, String> redis;
    private final BusinessMetrics metrics;

    @Override
    public int getOrder() {
        return ServerFilterPhase.SECURITY.after();
    }

    @RequestFilter
    CompletableFuture<@Nullable HttpResponse<?>> claimJti(HttpRequest<?> request) {
        String jti = request.getAttribute(DpopProofValidator.DPOP_JTI_ATTRIBUTE, String.class).orElse(null);
        if (jti == null) {
            return CompletableFuture.completedFuture(null);
        }
        request.getAttributes().remove(DpopProofValidator.DPOP_JTI_ATTRIBUTE);

        long ttlSeconds = Math.max(1L, properties.jtiTtl().getSeconds());
        try {
            return redis.async().set(DpopProofValidator.JTI_KEY_PREFIX + jti, "1",
                            SetArgs.Builder.nx().ex(ttlSeconds))
                    .toCompletableFuture()
                    .orTimeout(DpopProofValidator.REDIS_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .handle((result, error) -> {
                        if (error != null) return reject("jti", "DPoP proof rejected: replay-store failure");
                        // Micronaut continues on a completed nullable result, not an empty Publisher.
                        return "OK".equals(result) ? null : reject("jti", "DPoP proof rejected: jti was already claimed");
                    });
        } catch (RuntimeException ex) {
            return CompletableFuture.completedFuture(reject("jti", "DPoP proof rejected: replay-store failure"));
        }
    }

    private HttpResponse<?> reject(String reason, String message) {
        metrics.dpopRejection(reason);
        LOG.warn("{}", message);
        return HttpResponse.status(HttpStatus.UNAUTHORIZED)
                .contentType(PROBLEM_JSON)
                .body(Map.of(
                        "type", "about:blank",
                        "title", "Unauthorized",
                        "status", HttpStatus.UNAUTHORIZED.getCode(),
                        "detail", "DPoP proof rejected"));
    }
}
