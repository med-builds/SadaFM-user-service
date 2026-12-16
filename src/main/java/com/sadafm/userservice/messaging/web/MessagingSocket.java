package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import com.sadafm.userservice.messaging.dto.MessagingNotificationActivity;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.messaging.service.MessagingActivity;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micronaut.context.annotation.Requires;
import io.micronaut.configuration.lettuce.pubsub.RedisPubSubPublisher;
import io.micronaut.configuration.lettuce.pubsub.annotation.RedisListener;
import io.micronaut.configuration.lettuce.pubsub.annotation.MessageChannel;
import io.micronaut.messaging.annotation.MessageBody;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.MediaType;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.authentication.Authentication;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.serde.annotation.Serdeable;
import io.micronaut.websocket.CloseReason;
import io.micronaut.websocket.WebSocketSession;
import io.micronaut.websocket.WebSocketBroadcaster;
import io.micronaut.websocket.annotation.OnClose;
import io.micronaut.websocket.annotation.OnMessage;
import io.micronaut.websocket.annotation.OnOpen;
import io.micronaut.websocket.annotation.ServerWebSocket;
import jakarta.validation.Validator;
import org.zalando.problem.ThrowableProblem;
import reactor.core.Disposable;

import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** Opt-in, authenticated transport over the same command and recovery paths as REST. */
@ServerWebSocket("/api/v1/messaging/socket")
@RedisListener
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@Requires(property = "sadafm.messaging.socket.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
class MessagingSocket {
    private static final String SUBSCRIPTION = "messaging.subscription";
    private static final String LAST_PING = "messaging.last-ping";
    private static final String LAST_TYPING = "messaging.last-typing";
    private static final String ACCOUNT = "messaging.account";
    private static final String EXPIRY = "messaging.expiry";
    private static final String TYPING_CHANNEL = "sadafm:messaging:typing:v1";
    private final ConversationService conversations;
    private final MessageSendAdmission admission;
    private final MessagingActivity activity;
    private final StatefulRedisConnection<String, String> redis;
    private final UserStreamRefresh revisions;
    private final Validator validator;
    private final RedisPubSubPublisher publisher;
    private final WebSocketBroadcaster broadcaster;

    MessagingSocket(ConversationService conversations, MessageSendAdmission admission, MessagingActivity activity,
                    StatefulRedisConnection<String, String> redis, List<UserStreamRefresh> sources, Validator validator,
                    RedisPubSubPublisher publisher, WebSocketBroadcaster broadcaster) {
        this.conversations = conversations;
        this.admission = admission;
        this.activity = activity;
        this.redis = redis;
        this.revisions = sources.stream().filter(source -> "messaging.refresh".equals(source.eventName()))
                .findFirst().orElseThrow();
        this.validator = validator;
        this.publisher = publisher;
        this.broadcaster = broadcaster;
    }

    @OnOpen
    void open(WebSocketSession session, Authentication authentication) {
        if (!authorized(session, authentication)) return;
        UUID user = UUID.fromString(authentication.getName());
        session.put(ACCOUNT, user);
        session.put(EXPIRY, expiry(authentication));
        presence(user);
        session.put(LAST_PING, System.nanoTime());
        // Subscribe before the baseline. The client treats ready/revision as reconciliation hints,
        // not as a guarantee that every intermediate event has been delivered.
        var subscription = revisions.liveRevisions(user).subscribe(revision -> {
            if (!authorized(session, authentication)) return;
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "revision");
            frame.put("revision", revision.value());
            frame.put("invalidateHistory", revision.invalidateHistory());
            if (revision.conversationId() != null) frame.put("conversationId", revision.conversationId());
            emit(session, frame);
        }, failure -> session.close(CloseReason.INTERNAL_ERROR));
        session.put(SUBSCRIPTION, subscription);
        if (!session.isOpen()) subscription.dispose();
        else emit(session, Map.of("type", "ready", "revision", revisions.revision(user)));
    }

    @OnMessage(maxPayloadLength = 32768)
    void command(WebSocketSession session, Authentication authentication, Command command) {
        if (!authorized(session, authentication)) return;
        if (command == null || command.operation() == null || command.requestId() == null) {
            session.close(CloseReason.POLICY_VIOLATION);
            return;
        }
        UUID user = UUID.fromString(authentication.getName());
        UUID id = command.requestId();
        try {
            switch (command.operation()) {
                case START -> reply(session, id, admission.startText(user, validate(command.start())));
                case SEND -> reply(session, id, admission.sendText(user, thread(command), validate(command.send())));
                case READ -> ack(session, id, conversations.advanceRead(user, thread(command), validate(command.read())));
                case CATCH_UP -> {
                    if (command.afterSequence() == null || command.afterSequence() < 0) throw invalid();
                    ack(session, id, conversations.newerMessages(user, thread(command),
                            MessagingConstants.MAX_PAGE_SIZE, command.afterSequence()));
                }
                case TYPING -> typing(session, user, thread(command));
                case ACTIVITY -> {
                    activity.update(user, validate(command.activity()));
                    ack(session, id, Map.of());
                }
                case PING -> {
                    long now = System.nanoTime();
                    long previous = session.get(LAST_PING, Long.class).orElse(0L);
                    if (now - previous < 20_000_000_000L) {
                        emit(session, Map.of("type", "ack", "requestId", id, "status", 429));
                        return;
                    }
                    session.put(LAST_PING, now);
                    presence(user);
                    ack(session, id, Map.of("revision", revisions.revision(user)));
                }
            }
        } catch (ThrowableProblem problem) {
            emit(session, Map.of("type", "ack", "requestId", id, "status", problem.getStatus().getStatusCode(),
                    "problem", problem.getType().toString()));
        } catch (RuntimeException unavailable) {
            // A failed response never proves that a write did not commit. Retry with the same client ID.
            emit(session, Map.of("type", "ack", "requestId", id, "status", 503));
        }
    }

    private void typing(WebSocketSession session, UUID user, UUID conversation) {
        long now = System.nanoTime();
        var previous = session.get(LAST_TYPING, Long.class);
        if (previous.isPresent() && now - previous.get() < 3_000_000_000L) return;
        session.put(LAST_TYPING, now);
        var recipient = conversations.typingRecipient(user, conversation);
        publisher.publish(TYPING_CHANNEL, new Typing(recipient, user, conversation,
                Instant.now().plusSeconds(5).getEpochSecond()));
    }

    @MessageChannel(TYPING_CHANNEL)
    void receiveTyping(@MessageBody Typing event) {
        if (event == null || event.recipientId() == null || event.senderId() == null || event.conversationId() == null
                || event.expiresAt() <= Instant.now().getEpochSecond()) return;
        broadcaster.broadcastAsync(Map.of("type", "typing", "conversationId", event.conversationId(),
                "senderId", event.senderId(), "expiresAt", event.expiresAt()), MediaType.APPLICATION_JSON_TYPE,
                session -> session.isOpen() && session.isWritable()
                        && "/api/v1/messaging/socket".equals(session.getRequestURI().getPath())
                        && session.get(ACCOUNT, UUID.class).filter(event.recipientId()::equals).isPresent()
                        && session.get(EXPIRY, Instant.class).filter(exp -> exp.isAfter(Instant.now())).isPresent());
    }

    @OnClose
    void close(WebSocketSession session) {
        session.get(SUBSCRIPTION, Disposable.class).ifPresent(Disposable::dispose);
        // A user may have other active tabs or devices. Let presence expire naturally.
    }

    private void presence(UUID user) {
        redis.sync().setex("sadafm:messaging:presence:" + user, 60, "1");
    }

    private <T> T validate(@Nullable T payload) {
        if (payload == null || !validator.validate(payload).isEmpty()) throw invalid();
        return payload;
    }

    private static UUID thread(Command command) {
        if (command.conversationId() == null) throw invalid();
        return command.conversationId();
    }

    private static ThrowableProblem invalid() {
        return ProblemType.INVALID_INPUT.because("Invalid messaging command");
    }

    private static boolean authorized(WebSocketSession session, Authentication authentication) {
        if (!session.isOpen()) return false;
        if (expiry(authentication).isAfter(Instant.now())) return true;
        session.close(CloseReason.POLICY_VIOLATION);
        return false;
    }

    static Instant expiry(Authentication authentication) {
        var claim = authentication == null ? null : authentication.getAttributes().get("exp");
        return switch (claim) {
            case Number seconds -> Instant.ofEpochSecond(seconds.longValue());
            case Date date -> date.toInstant();
            case Instant instant -> instant;
            case null, default -> Instant.EPOCH;
        };
    }

    private static void reply(WebSocketSession session, UUID id, HttpResponse<?> response) {
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "ack");
        frame.put("requestId", id);
        frame.put("status", response.getStatus().getCode());
        response.getBody().ifPresent(body -> frame.put("body", body));
        var retry = response.getHeaders().get(HttpHeaders.RETRY_AFTER);
        if (retry != null) frame.put("retryAfter", retry);
        emit(session, frame);
    }

    private static void ack(WebSocketSession session, UUID id, Object body) {
        emit(session, Map.of("type", "ack", "requestId", id, "status", 200, "body", body));
    }

    private static void emit(WebSocketSession session, Map<String, Object> frame) {
        if (!session.isOpen()) return;
        if (!session.isWritable()) {
            session.close(CloseReason.INTERNAL_ERROR);
            return;
        }
        session.sendAsync(frame, MediaType.APPLICATION_JSON_TYPE).whenComplete((sent, failure) -> {
            if (failure != null) session.close(CloseReason.INTERNAL_ERROR);
        });
    }

    enum Operation { START, SEND, READ, CATCH_UP, ACTIVITY, PING, TYPING }

    @Serdeable
    record Typing(UUID recipientId, UUID senderId, UUID conversationId, long expiresAt) {}

    @Serdeable
    record Command(UUID requestId, Operation operation, @Nullable UUID conversationId,
                   @Nullable StartConversationRequest start, @Nullable SendMessageRequest send,
                   @Nullable AdvanceConversationReadRequest read, @Nullable Long afterSequence,
                   @Nullable MessagingNotificationActivity activity) {}
}
