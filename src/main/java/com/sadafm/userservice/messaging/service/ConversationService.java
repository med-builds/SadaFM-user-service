package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.config.MessagingConstants;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.dto.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import io.micronaut.core.annotation.Nullable;
import io.micronaut.validation.Validated;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Validated
public interface ConversationService {
    ConversationMessageResponse start(UUID senderId, StartConversationRequest request);
    ConversationMessageResponse send(UUID senderId, UUID conversationId, SendMessageRequest request);
    ConversationInboxResponse inbox(UUID userId, @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
                                     @Nullable Instant beforeActivityAt, @Nullable UUID beforeConversationId);
    ChatMessageHistoryResponse history(UUID userId, UUID conversationId,
                                       @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
                                       @Nullable Long beforeSequence);
    List<PendingMessageRequestResponse> pendingRequests(UUID recipientId);
    boolean acceptRequest(UUID recipientId, UUID conversationId);
    void declineRequest(UUID recipientId, UUID conversationId);
    long advanceRead(UUID userId, UUID conversationId, AdvanceConversationReadRequest request);
}
