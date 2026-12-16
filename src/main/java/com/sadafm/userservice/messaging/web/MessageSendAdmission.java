package com.sadafm.userservice.messaging.web;

import com.sadafm.userservice.messaging.MessagingModels.ConversationMessageResponse;
import com.sadafm.userservice.messaging.MessagingModels.SendMessageRequest;
import com.sadafm.userservice.messaging.MessagingModels.StartConversationRequest;
import com.sadafm.userservice.messaging.MessagingModels.MessagePayload;
import com.sadafm.userservice.messaging.service.ConversationService;
import com.sadafm.userservice.messaging.service.ConversationService.PreparedSend;
import com.sadafm.userservice.messaging.service.MessagingAdmissionLimiter;
import io.lettuce.core.RedisException;
import io.micronaut.context.annotation.Requires;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import jakarta.inject.Singleton;

import java.time.Duration;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Apply the same admission rules to text, GIF and voice after service authorization. */
@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
final class MessageSendAdmission {
    private final MessagingAdmissionLimiter limiter;
    private final ConversationService conversations;

    MessageSendAdmission(MessagingAdmissionLimiter limiter, ConversationService conversations) {
        this.limiter = limiter;
        this.conversations = conversations;
    }

    HttpResponse<ConversationMessageResponse> startText(UUID userId, StartConversationRequest request) {
        return send(userId, conversations.prepareStart(userId, request), () -> true,
                () -> HttpResponse.created(conversations.start(userId, request)));
    }

    HttpResponse<ConversationMessageResponse> sendText(UUID userId, UUID conversationId, SendMessageRequest request) {
        var body = MessagePayload.text(request.text()).replyingTo(request.replyToMessageId());
        return send(userId, conversations.prepareSend(userId, conversationId, request.clientMessageId(), body), () -> true,
                () -> HttpResponse.created(conversations.send(userId, conversationId, request)));
    }

    HttpResponse<ConversationMessageResponse> send(UUID senderId, PreparedSend prepared,
            BooleanSupplier available, Supplier<HttpResponse<ConversationMessageResponse>> execute) {
        if (prepared.committed().isPresent()) return HttpResponse.created(prepared.committed().get());
        if (!available.getAsBoolean() || !limiter.configured()) {
            return HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE);
        }
        Duration delay;
        try {
            delay = limiter.reserve(senderId, prepared.recipientId());
        } catch (RedisException unavailable) {
            return HttpResponse.status(HttpStatus.SERVICE_UNAVAILABLE);
        }
        if (delay.isZero()) return execute.get();
        long retryAfter = Math.max(1, delay.getSeconds() + (delay.getNano() > 0 ? 1 : 0));
        return HttpResponse.<ConversationMessageResponse>status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, Long.toString(retryAfter));
    }
}

