package com.sadafm.userservice.messaging;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.sadafm.userservice.messaging.MessagingModels.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageUpdatesResponse;
import com.sadafm.userservice.messaging.MessagingModels.ChatMessageResponse;
import com.sadafm.userservice.messaging.MessagingModels.EditChatMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.MessagingConstants;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationActivity;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.SetMessageReactionRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessagingService.MessagingActivity;
import com.sadafm.userservice.messaging.MessagingService.MessagingSync.LiveRevision;
import com.sadafm.userservice.messaging.MessagingService.MessagingSync;
import com.sadafm.userservice.shared.config.ProblemType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.micrometer.core.instrument.MeterRegistry;
import io.micronaut.configuration.lettuce.pubsub.annotation.MessageChannel;
import io.micronaut.configuration.lettuce.pubsub.annotation.RedisListener;
import io.micronaut.configuration.lettuce.pubsub.annotation.RedisPubSubClient;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Consumes;
import io.micronaut.http.annotation.Produces;
import io.micronaut.messaging.annotation.MessageBody;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.authentication.Authentication;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.serde.ObjectMapper;
import io.micronaut.serde.annotation.Serdeable;
import io.micronaut.websocket.CloseReason;
import io.micronaut.websocket.WebSocketSession;
import io.micronaut.websocket.annotation.OnClose;
import io.micronaut.websocket.annotation.OnMessage;
import io.micronaut.websocket.annotation.OnOpen;
import io.micronaut.websocket.annotation.ServerWebSocket;
import jakarta.inject.Named;
import jakarta.validation.Validator;
import lombok.extern.slf4j.Slf4j;
import org.zalando.problem.ThrowableProblem;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/** Authenticated, account-scoped messaging transport. */
@ServerWebSocket(value = "/ws/chat", subprotocols = ChatSocketTicket.PROTOCOL)
@Secured(SecurityRule.IS_AUTHENTICATED)
@Requires(property = "sadafm.messaging.enabled", value = "true")
@ExecuteOn(TaskExecutors.VIRTUAL)
@Slf4j
class ChatWebSocket {
    private static final String SUBSCRIPTION = "messaging.subscription";
    private static final String LAST_PING = "messaging.last-ping";
    private static final String LAST_TYPING = "messaging.last-typing";
    private static final String WATCH = "messaging.watch";
    private static final Duration PING_INTERVAL = Duration.ofSeconds(20);
    private static final Duration TYPING_INTERVAL = Duration.ofSeconds(3);
    private static final Duration TYPING_TTL = Duration.ofSeconds(5);
    private static final long PRESENCE_TTL_SECONDS = 60;
    private final MessagingService conversations;
    private final MessageSendAdmission admission;
    private final MessagingActivity activity;
    private final StatefulRedisConnection<String, String> redis;
    private final MessagingSync revisions;
    private final Validator validator;
    private final MessagingRedisSignals signals;
    private final Scheduler worker;
    private final ConcurrentHashMap<DeliveryKey, FutureTask<ChatMessageUpdatesResponse>> inFlight = new ConcurrentHashMap<>();

    ChatWebSocket(MessagingService conversations, MessageSendAdmission admission, MessagingActivity activity,
                    StatefulRedisConnection<String, String> redis, MessagingSync revisions, Validator validator,
                    MessagingRedisSignals signals,
                    @Named(TaskExecutors.VIRTUAL) ExecutorService executor) {
        this.conversations = conversations;
        this.admission = admission;
        this.activity = activity;
        this.redis = redis;
        this.revisions = revisions;
        this.validator = validator;
        this.signals = signals;
        this.worker = Schedulers.fromExecutor(executor);
    }

    @OnOpen
    void open(WebSocketSession session, Authentication authentication) {
        if (!authorized(session, authentication)) return;
        UUID user = UUID.fromString(authentication.getName());
        presence(user);
        session.put(LAST_PING, System.nanoTime());
        var watch = new WatchState();
        session.put(WATCH, watch);
        // Never do database work on the broker listener. A single buffered revision bounds
        // slow consumers; the durable revision in PING detects a dropped final hint.
        var subscription = Disposables.composite();
        session.put(SUBSCRIPTION, subscription);
        subscription.add(signals.liveRevisions(user).publishOn(worker, 1)
                .subscribe(revision -> deliverRevision(session, authentication, user, watch, revision),
                        failure -> session.close(CloseReason.INTERNAL_ERROR)));
        subscription.add(signals.liveEphemeral(user).subscribe(event -> {
            if (!authorized(session, authentication)) return;
            switch (event) {
                case MessagingRedisSignals.Notice notice -> emit(session, Map.of("type", "notice", "body", notice.value()));
                case MessagingRedisSignals.Typing typing -> {
                    if (typing.expiresAt() > Instant.now().getEpochSecond()) {
                        emit(session, Map.of("type", "typing", "conversationId", typing.conversationId(),
                                "senderId", typing.senderId(), "expiresAt", typing.expiresAt()));
                    }
                }
            }
        }, failure -> session.close(CloseReason.INTERNAL_ERROR)));
        if (!session.isOpen()) {
            subscription.dispose();
            return;
        }
        try {
            var state = conversations.readyInboxState(user);
            if (authorized(session, authentication))
                emit(session, new ReadyFrame("ready", state.revision(), true, state));
        } catch (RuntimeException unavailable) {
            // Older clients and transient snapshot failures retain revision-based recovery.
            if (authorized(session, authentication))
                emit(session, new ReadyFrame("ready", revisions.revision(user)));
        }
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
                case SEND -> {
                    var response = admission.sendText(user, conversationId(command), validate(command.send()));
                    if (response.getStatus().getCode() >= 400)
                        log.warn("Chat SEND rejected: requestId={} status={} retryAfter={}",
                                id, response.getStatus().getCode(), response.getHeaders().get(HttpHeaders.RETRY_AFTER));
                    reply(session, id, response);
                }
                case READ -> ack(session, id, conversations.advanceRead(user, conversationId(command), validate(command.read())));
                case EDIT -> ack(session, id, conversations.edit(user, conversationId(command), messageId(command), validate(command.edit())));
                case REACT -> ack(session, id, conversations.putReaction(user, conversationId(command), messageId(command), validate(command.reaction()).emoji()));
                case UNREACT -> ack(session, id, conversations.removeReaction(user, conversationId(command), messageId(command)));
                case DELETE_FOR_ME -> {
                    conversations.deleteForMe(user, conversationId(command), messageId(command));
                    reply(session, id, HttpResponse.noContent());
                }
                case DELETE_FOR_EVERYONE -> {
                    conversations.deleteForEveryone(user, conversationId(command), messageId(command));
                    reply(session, id, HttpResponse.noContent());
                }
                case CATCH_UP, WATCH -> catchUp(session, user, id, command);
                case UNWATCH -> {
                    session.get(WATCH, WatchState.class).ifPresent(watch -> watch.cursor.set(null));
                    ack(session, id, Map.of());
                }
                case INBOX -> ack(session, id, conversations.inbox(user, MessagingConstants.DEFAULT_PAGE_SIZE, null, null));
                case TYPING -> typing(session, user, conversationId(command));
                case ACTIVITY -> {
                    activity.update(user, validate(command.activity()));
                    ack(session, id, Map.of());
                }
                case PING -> ping(session, user, id);
            }
        } catch (ThrowableProblem problem) {
            log.warn("Chat command rejected: operation={} requestId={} status={} problem={}",
                    command.operation(), id, problem.getStatus().getStatusCode(), problem.getType());
            emit(session, new AckFrame("ack", id, problem.getStatus().getStatusCode(),
                    null, null, problem.getType().toString()));
        } catch (RuntimeException unavailable) {
            // Do not log request content, tokens, SQL parameters or exception messages.
            Throwable cause = unavailable;
            while (cause.getCause() != null && cause.getCause() != cause) cause = cause.getCause();
            String sqlState = cause instanceof java.sql.SQLException sql ? sql.getSQLState() : null;
            log.error("Chat command failed: operation={} requestId={} exception={} rootCause={} sqlState={}",
                    command.operation(), id, unavailable.getClass().getName(), cause.getClass().getName(), sqlState);
            // A failed response never proves that a write did not commit. Retry with the same client ID.
            emit(session, new AckFrame("ack", id, 503, null, null, null));
        }
    }

    private void ping(WebSocketSession session, UUID user, UUID id) {
        long now = System.nanoTime();
        long previous = session.get(LAST_PING, Long.class).orElse(0L);
        if (now - previous < PING_INTERVAL.toNanos()) {
            emit(session, new AckFrame("ack", id, 429, null, null, null));
            return;
        }
        session.put(LAST_PING, now);
        presence(user);
        ack(session, id, Map.of("revision", revisions.revision(user)));
    }

    private void catchUp(WebSocketSession session, UUID user, UUID id, Command command) {
        if (command.afterSequence() == null || command.afterSequence() < 0) throw invalid();
        UUID conversation = conversationId(command);
        var watch = session.get(WATCH, WatchState.class).orElseThrow();
        var cursor = new WatchCursor(conversation, command.afterSequence());
        boolean watching = command.operation() == Operation.WATCH;
        // Register before the read, so a concurrent commit cannot fall between
        // the initial page and subscription. Overlap is harmless: sequence IDs deduplicate it.
        if (watching) watch.cursor.set(cursor);
        try {
            var page = conversations.newerMessages(user, conversation,
                    MessagingConstants.MAX_PAGE_SIZE, command.afterSequence());
            if (watching && !page.hasMore()) watch.cursor.compareAndSet(cursor,
                    new WatchCursor(conversation, lastSequence(page, cursor.sequence())));
            ack(session, id, page);
        } catch (RuntimeException failure) {
            if (watching) watch.cursor.compareAndSet(cursor, null);
            throw failure;
        }
    }

    private void deliverRevision(WebSocketSession session, Authentication authentication, UUID user,
                                 WatchState watch, MessagingSync.LiveRevision revision) {
        if (!authorized(session, authentication)) return;
        boolean invalidateHistory = revision.invalidateHistory();
        ChatMessageUpdatesResponse includedUpdates = null;

        var cursor = watch.cursor.get();
        if (cursor != null && !revision.invalidateHistory() && cursor.conversationId().equals(revision.conversationId())) {
            try {
                // The sender's acknowledgement may contain a reply preview hidden from this viewer.
                // Use the existing viewer-authorized history query instead of broadcasting that DTO.
                var updates = sharedUpdates(new DeliveryKey(user, cursor, revision.value()));
                if (watch.cursor.get() == cursor) {
                    includedUpdates = updates;
                    if (!updates.hasMore()) watch.cursor.compareAndSet(cursor,
                            new WatchCursor(cursor.conversationId(), lastSequence(updates, cursor.sequence())));
                }
            } catch (ThrowableProblem denied) {
                watch.cursor.compareAndSet(cursor, null);
                invalidateHistory = true;
            } catch (RuntimeException unavailable) {
                // Still deliver the hint, allowing a client to reconcile via CATCH_UP.
            }
        }
        MessagingService.LiveInboxState inboxState = null;
        MessagingService.LiveMutation mutation = null;
        try {
            if (revision.mutationMessageId() != null) {
                mutation = conversations.liveMutation(user, revision.value(), revision.mutationMessageId());
                if (mutation != null) inboxState = mutation.inboxState();
            } else {
                UUID scope = revision.readConversationId() != null ? revision.readConversationId() : revision.conversationId();
                inboxState = conversations.liveInboxState(user, revision.value(), scope);
            }
        } catch (RuntimeException unavailable) {
            // The durable revision still reaches the client; missing state uses normal recovery.
        }
        if (authorized(session, authentication)) {
            emit(session, new RevisionFrame("revision", revision.value(), invalidateHistory,
                    revision.conversationId(), includedUpdates, inboxState, revision.readConversationId(),
                    mutation == null ? null : new MutationFrame(mutation.conversationId(), mutation.messageId(),
                            mutation.message() == null, mutation.message())));
        }
    }

    // Share only overlapping requests for the same authorized viewer, cursor and revision.
    // Never cache completed private history or use a result for a different account.
    private ChatMessageUpdatesResponse sharedUpdates(DeliveryKey key) {
        var task = inFlight.computeIfAbsent(key, request -> new FutureTask<>(() ->
                conversations.newerMessages(request.userId(), request.cursor().conversationId(),
                        MessagingConstants.MAX_PAGE_SIZE, request.cursor().sequence())));
        task.run();
        try {
            return task.get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while loading live messages", interrupted);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof RuntimeException cause) throw cause;
            if (failed.getCause() instanceof Error cause) throw cause;
            throw new IllegalStateException(failed.getCause());
        } finally {
            if (task.isDone()) inFlight.remove(key, task);
        }
    }

    private record DeliveryKey(UUID userId, WatchCursor cursor, long revision) {}

    private static long lastSequence(ChatMessageUpdatesResponse updates, long fallback) {
        return updates.messages().isEmpty() ? fallback : updates.messages().getLast().sequence();
    }

    private record WatchCursor(UUID conversationId, long sequence) {}

    private static final class WatchState {
        private final AtomicReference<WatchCursor> cursor = new AtomicReference<>();
    }

    private void typing(WebSocketSession session, UUID user, UUID conversation) {
        long now = System.nanoTime();
        var previous = session.get(LAST_TYPING, Long.class);
        if (previous.isPresent() && now - previous.get() < TYPING_INTERVAL.toNanos()) return;
        session.put(LAST_TYPING, now);
        var recipient = conversations.typingRecipient(user, conversation);
        signals.publishTyping(new MessagingRedisSignals.Typing(recipient, user, conversation,
                Instant.now().plus(TYPING_TTL).getEpochSecond()));
    }

    @OnClose
    void close(WebSocketSession session) {
        session.get(SUBSCRIPTION, Disposable.class).ifPresent(Disposable::dispose);
        // A user may have other active tabs or devices. Let presence expire naturally.
    }

    private void presence(UUID user) {
        redis.sync().setex("sadafm:messaging:presence:" + user, PRESENCE_TTL_SECONDS, "1");
    }

    private <T> T validate(@Nullable T payload) {
        if (payload == null || !validator.validate(payload).isEmpty()) throw invalid();
        return payload;
    }

    private static UUID conversationId(Command command) {
        if (command.conversationId() == null) throw invalid();
        return command.conversationId();
    }

    private static UUID messageId(Command command) {
        if (command.messageId() == null) throw invalid();
        return command.messageId();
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
        emit(session, new AckFrame("ack", id, response.getStatus().getCode(),
                response.getBody().orElse(null), response.getHeaders().get(HttpHeaders.RETRY_AFTER), null));
    }

    private static void ack(WebSocketSession session, UUID id, Object body) {
        emit(session, new AckFrame("ack", id, 200, body, null, null));
    }

    private static void emit(WebSocketSession session, Object frame) {
        if (!session.isOpen()) return;
        if (!session.isWritable()) {
            session.close(CloseReason.INTERNAL_ERROR);
            return;
        }
        session.sendAsync(frame, MediaType.APPLICATION_JSON_TYPE).whenComplete((sent, failure) -> {
            if (failure != null) session.close(CloseReason.INTERNAL_ERROR);
        });
    }

    @Serdeable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record ReadyFrame(String type, long revision, boolean mutationUpdates,
                      @Nullable MessagingService.LiveInboxState inboxState) {
        ReadyFrame(String type, long revision) { this(type, revision, true, null); }
    }

    @Serdeable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record MutationFrame(UUID conversationId, UUID messageId, boolean hidden, @Nullable ChatMessageResponse message) {}

    @Serdeable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record RevisionFrame(String type, long revision, boolean invalidateHistory,
                         @Nullable UUID conversationId, @Nullable ChatMessageUpdatesResponse updates,
                         @Nullable MessagingService.LiveInboxState inboxState, @Nullable UUID readConversationId,
                         @Nullable MutationFrame mutation) {
        RevisionFrame(String type, long revision, boolean invalidateHistory,
                      @Nullable UUID conversationId, @Nullable ChatMessageUpdatesResponse updates) {
            this(type, revision, invalidateHistory, conversationId, updates, null, null, null);
        }
    }

    @Serdeable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record AckFrame(String type, UUID requestId, int status, @Nullable Object body,
                    @Nullable String retryAfter, @Nullable String problem) {}

    enum Operation { START, SEND, EDIT, REACT, UNREACT, DELETE_FOR_ME, DELETE_FOR_EVERYONE, READ, CATCH_UP, WATCH, UNWATCH, INBOX, ACTIVITY, PING, TYPING }

    @Serdeable
    record Command(UUID requestId, Operation operation, @Nullable UUID conversationId,
                   @Nullable StartConversationRequest start, @Nullable SendMessageRequest send,
                   @Nullable AdvanceConversationReadRequest read, @Nullable Long afterSequence,
                   @Nullable MessagingNotificationActivity activity, @Nullable UUID messageId,
                   @Nullable EditChatMessageRequest edit, @Nullable SetMessageReactionRequest reaction) {}
}

/** Internal broker hints contain a recipient, monotonic revision and optional conversation route. */
@RedisListener
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingRedisSignals {
    private static final String CHANNEL = "sadafm:messaging:revision:v1";
    private static final String NOTICE_CHANNEL = "sadafm:messaging:notice:v1";
    private static final String TYPING_CHANNEL = "sadafm:messaging:typing:v1";
    private static final String OUTCOMES = "sadafm.messaging.redis.hint.outcomes";
    private final ObjectMapper mapper;
    private final MeterRegistry metrics;
    private final UserSignals<Ephemeral> ephemeral = new UserSignals<>("ephemeral");
    private final MessagingBroker publisher;
    private final UserSignals<LiveRevision> revisions = new UserSignals<>("revision");
    MessagingRedisSignals(MessagingBroker publisher, ObjectMapper mapper, MeterRegistry metrics) {
        this.mapper = mapper;
        this.metrics = metrics;
        this.publisher = publisher;
    }

    void publishRevisions(List<MessagingOutboxPublisher.Pending> events) {
        String payload = events.stream().map(event -> {
            // Legacy consumers treat the read-specific suffix as an unscoped revision.
            String suffix = event.mutationMessageId() != null ? ":" + event.mutationMessageId() + "!"
                    : event.invalidateHistory() ? "!"
                    : event.readConversationId() != null ? ":" + event.readConversationId() + "~"
                    : event.conversationId() == null ? "" : ":" + event.conversationId();
            return event.userId() + ":" + event.revision() + suffix;
        }).collect(Collectors.joining("\n"));
        publish("revision", () -> publisher.revisions(payload));
    }

    Flux<LiveRevision> liveRevisions(UUID userId) {
        return revisions.stream(userId);
    }

    void publishNotice(UUID userId, MessagingNotice notice) {
        try {
            var payload = userId + ":" + mapper.writeValueAsString(notice);
            publish("notice", () -> publisher.notice(payload));
        } catch (IOException failure) {
            record("notice", "encode_failed");
            throw new UncheckedIOException(failure);
        }
    }

    private void publish(String kind, LongSupplier send) {
        try {
            if (send.getAsLong() == 0) record(kind, "no_redis_subscriber");
        } catch (RuntimeException failure) {
            record(kind, "publish_failed");
            throw failure;
        }
    }

    @Consumes(MediaType.TEXT_PLAIN)
    @MessageChannel(CHANNEL)
    void receiveRevision(@MessageBody String payload) {
        if (payload == null || payload.length() > 64 * 94) return;
        // A bounded batch contains one or more revision hints.
        var frames = payload.split("\\n", -1);
        if (frames.length > 64) return;
        for (String frame : frames) receiveRevisionFrame(frame);
    }

    private void receiveRevisionFrame(String payload) {
        if (payload.length() < 38 || payload.length() > 94 || payload.charAt(36) != ':') return;
        try {
            UUID userId = UUID.fromString(payload.substring(0, 36));
            boolean invalidateHistory = payload.endsWith("!");
            int separator = payload.indexOf(':', 37);
            int end = separator >= 0 ? separator : payload.length() - (invalidateHistory ? 1 : 0);
            long revision = Long.parseLong(payload.substring(37, end));
            UUID conversationId = null;
            UUID readConversationId = null;
            UUID mutationMessageId = null;
            if (separator >= 0) {
                int suffixLength = payload.length() - separator;
                if (suffixLength == 37 && !invalidateHistory) conversationId = UUID.fromString(payload.substring(separator + 1));
                else if (suffixLength == 38 && payload.endsWith("~"))
                    readConversationId = UUID.fromString(payload.substring(separator + 1, payload.length() - 1));
                else if (suffixLength == 38 && invalidateHistory)
                    mutationMessageId = UUID.fromString(payload.substring(separator + 1, payload.length() - 1));
            }
            if (revision > 0) revisions.emit(userId, new LiveRevision(revision, invalidateHistory, conversationId, readConversationId, mutationMessageId));
        } catch (IllegalArgumentException ignored) {
            // Malformed hints never contribute to a user's durable stream position.
        }
    }

    @Consumes(MediaType.TEXT_PLAIN)
    @MessageChannel(NOTICE_CHANNEL)
    void receiveNotice(@MessageBody String payload) {
        if (payload == null || payload.length() > 512 || payload.length() < 38 || payload.charAt(36) != ':') return;
        try {
            var userId = UUID.fromString(payload.substring(0, 36));
            var notice = mapper.readValue(payload.substring(37), MessagingNotice.class);
            if (notice != null) ephemeral.emit(userId, new Notice(notice));
        } catch (IOException | IllegalArgumentException ignored) {
            // Non-durable interruption hints are safe to drop.
        }
    }

    sealed interface Ephemeral permits Notice, Typing {}
    record Notice(MessagingNotice value) implements Ephemeral {}
    @Serdeable
    record Typing(UUID recipientId, UUID senderId, UUID conversationId, long expiresAt) implements Ephemeral {}

    void publishTyping(Typing event) {
        publisher.typing(event);
    }

    @MessageChannel(TYPING_CHANNEL)
    void receiveTyping(@MessageBody Typing event) {
        if (event == null || event.recipientId() == null || event.senderId() == null || event.conversationId() == null
                || event.expiresAt() <= Instant.now().getEpochSecond()) return;
        ephemeral.emit(event.recipientId(), event);
    }

    Flux<Ephemeral> liveEphemeral(UUID userId) {
        return ephemeral.stream(userId);
    }

    private void observe(String kind, Sinks.EmitResult result) {
        if (result.isFailure()) record(kind, result.name().toLowerCase(Locale.ROOT));
    }

    private void record(String kind, String result) {
        metrics.counter(OUTCOMES, "kind", kind, "result", result).increment();
    }

    /** Route only to the recipient's local sessions; remove idle groups when the last session leaves. */
    private final class UserSignals<T> {
        private final String kind;
        private final ConcurrentHashMap<UUID, Group<T>> groups = new ConcurrentHashMap<>();

        private UserSignals(String kind) {
            this.kind = kind;
        }

        Flux<T> stream(UUID userId) {
            return Flux.using(() -> groups.compute(userId, (id, existing) -> {
                        var group = existing == null ? new Group<T>() : existing;
                        group.subscribers++;
                        return group;
                    }),
                    group -> group.sink.asFlux().onBackpressureDrop(ignored -> record(kind, "backpressure")),
                    group -> groups.computeIfPresent(userId, (id, current) ->
                            current == group && --current.subscribers == 0 ? null : current));
        }

        void emit(UUID userId, T value) {
            var group = groups.get(userId);
            if (group == null) {
                observe(kind, Sinks.EmitResult.FAIL_ZERO_SUBSCRIBER);
                return;
            }
            // Native listeners can execute concurrently. Serialize emissions only for this account.
            synchronized (group) {
                observe(kind, group.sink.tryEmitNext(value));
            }
        }
    }

    private static final class Group<T> {
        private final Sinks.Many<T> sink = Sinks.many().multicast().directBestEffort();
        // Accessed only inside ConcurrentHashMap.compute for the account.
        private int subscribers;
    }
}

@RedisPubSubClient
@Requires(property = "sadafm.messaging.enabled", value = "true")
interface MessagingBroker {
    @MessageChannel("sadafm:messaging:revision:v1")
    @Produces(MediaType.TEXT_PLAIN)
    long revisions(String payload);

    @MessageChannel("sadafm:messaging:notice:v1")
    @Produces(MediaType.TEXT_PLAIN)
    long notice(String payload);

    @MessageChannel("sadafm:messaging:typing:v1")
    @Produces(MediaType.APPLICATION_JSON)
    void typing(MessagingRedisSignals.Typing event);
}
