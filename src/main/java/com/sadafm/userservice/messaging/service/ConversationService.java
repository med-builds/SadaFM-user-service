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
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Validated
public interface ConversationService {
    ConversationMessageResponse start(@NotNull UUID senderId, @Valid @NotNull StartConversationRequest request);
    ConversationMessageResponse send(@NotNull UUID senderId, @NotNull UUID conversationId,
                                     @Valid @NotNull SendMessageRequest request);
    ConversationInboxResponse inbox(@NotNull UUID userId, @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
                                     @Nullable Instant beforeActivityAt, @Nullable UUID beforeConversationId);
    ChatMessageHistoryResponse history(@NotNull UUID userId, @NotNull UUID conversationId,
                                       @Min(1) @Max(MessagingConstants.MAX_PAGE_SIZE) int size,
                                       @Nullable @Min(1) Long beforeSequence);
    List<PendingMessageRequestResponse> pendingRequests(@NotNull UUID recipientId);
    boolean acceptRequest(@NotNull UUID recipientId, @NotNull UUID conversationId);
    void declineRequest(@NotNull UUID recipientId, @NotNull UUID conversationId);
    long advanceRead(@NotNull UUID userId, @NotNull UUID conversationId,
                     @Valid @NotNull AdvanceConversationReadRequest request);
}
