package com.sadafm.userservice.messaging;

import io.lettuce.core.api.StatefulRedisConnection;
import io.micronaut.context.annotation.Requires;
import io.micronaut.context.annotation.Value;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Post;
import io.micronaut.http.exceptions.HttpStatusException;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.authentication.Authentication;
import io.micronaut.security.filters.AuthenticationFetcher;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.inject.Singleton;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/** Browser upgrades cannot carry Authorization/DPoP headers. Exchange authenticated HTTP for a
 * single-use, origin-bound socket credential; never expose the access token in a URL. */
@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
class ChatSocketTicket implements AuthenticationFetcher<HttpRequest<?>> {
    static final String PROTOCOL = "sadafm-chat-v1";
    private static final String PREFIX = "sadafm:messaging:socket-ticket:";
    private static final String TICKET_PROTOCOL = "ticket.";
    private static final Duration TICKET_TTL = Duration.ofSeconds(30);
    private static final Duration SESSION_TTL = Duration.ofMinutes(10);
    private static final Duration REDIS_TIMEOUT = Duration.ofSeconds(2);
    private final StatefulRedisConnection<String, String> redis;
    private final Set<String> origins;

    ChatSocketTicket(StatefulRedisConnection<String, String> redis,
                     @Value("${sadafm.messaging.socket-origins}") String origins) {
        this.redis = redis;
        this.origins = Arrays.stream(origins.split(",")).map(String::strip)
                .filter(value -> !value.isEmpty()).collect(Collectors.toUnmodifiableSet());
    }

    Mono<TicketResponse> issue(HttpRequest<?> request, Authentication authentication) {
        String origin = request.getHeaders().get("Origin");
        if (origin == null || !origins.contains(origin))
            return Mono.error(new HttpStatusException(HttpStatus.FORBIDDEN, "Socket origin not permitted"));

        Instant now = Instant.now();
        Instant expiry = ChatWebSocket.expiry(authentication);
        if (!expiry.isAfter(now))
            return Mono.error(new HttpStatusException(HttpStatus.UNAUTHORIZED, "Session expired"));
        long expiresAt = Math.min(expiry.getEpochSecond(), now.plus(SESSION_TTL).getEpochSecond());
        String user = UUID.fromString(authentication.getName()).toString();
        String ticket = UUID.randomUUID().toString();
        String value = user + "\n" + expiresAt + "\n" + origin;
        return Mono.fromCompletionStage(() -> redis.async().setex(PREFIX + ticket, TICKET_TTL.toSeconds(), value))
                .timeout(REDIS_TIMEOUT)
                .filter("OK"::equals)
                .map(ignored -> new TicketResponse(ticket))
                .switchIfEmpty(Mono.error(new HttpStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Socket unavailable")));
    }

    @Override
    public Publisher<Authentication> fetchAuthentication(HttpRequest<?> request) {
        // This credential is valid only for the exact WebSocket upgrade, never for a REST request.
        if (!"/ws/chat".equals(request.getPath())
                || !"GET".equals(request.getMethodName())
                || !"websocket".equalsIgnoreCase(request.getHeaders().get("Upgrade"))
                || request.getHeaders().contains(HttpHeaders.AUTHORIZATION)) return Mono.empty();
        String origin = request.getHeaders().get("Origin");
        if (origin == null || !origins.contains(origin)) return Mono.empty();
        String protocols = request.getHeaders().get("Sec-WebSocket-Protocol");
        if (protocols == null || protocols.length() > 256) return Mono.empty();
        var offered = Arrays.stream(protocols.split(",")).map(String::strip).toList();
        if (!offered.contains(PROTOCOL)) return Mono.empty();
        var tickets = offered.stream().filter(value -> value.startsWith(TICKET_PROTOCOL)).toList();
        if (tickets.size() != 1) return Mono.empty();
        String ticket = tickets.getFirst().substring(TICKET_PROTOCOL.length());
        try {
            if (!UUID.fromString(ticket).toString().equals(ticket)) return Mono.empty();
        } catch (IllegalArgumentException malformed) {
            return Mono.empty();
        }

        // GETDEL consumes the ticket atomically across service instances. A Redis failure fails closed.
        return Mono.fromCompletionStage(() -> redis.async().getdel(PREFIX + ticket))
                .timeout(REDIS_TIMEOUT)
                .flatMap(value -> {
                    var parts = value.split("\n", 3);
                    if (parts.length != 3 || !origin.equals(parts[2])) return Mono.empty();
                    try {
                        String user = UUID.fromString(parts[0]).toString();
                        long expiry = Long.parseLong(parts[1]);
                        return expiry > Instant.now().getEpochSecond()
                                ? Mono.just(Authentication.build(user, Map.of("exp", expiry))) : Mono.empty();
                    } catch (IllegalArgumentException malformed) {
                        return Mono.empty();
                    }
                })
                .onErrorResume(failure -> Mono.empty());
    }

    @Serdeable
    record TicketResponse(String ticket) {}
}

@Controller("/api/v1/conversations")
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
class ChatSocketTicketController {
    private final ChatSocketTicket tickets;

    ChatSocketTicketController(ChatSocketTicket tickets) {
        this.tickets = tickets;
    }

    @Post("/socket-ticket")
    Mono<HttpResponse<ChatSocketTicket.TicketResponse>> ticket(HttpRequest<?> request, Authentication authentication) {
        return tickets.issue(request, authentication).map(ticket -> HttpResponse.ok(ticket)
                .header(HttpHeaders.CACHE_CONTROL, "private, no-store"));
    }
}
