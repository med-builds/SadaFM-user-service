package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationMessageResponse;
import com.sadafm.userservice.messaging.dto.PendingMessageRequestResponse;
import com.sadafm.userservice.messaging.dto.MessagingPrivacyResponse;
import com.sadafm.userservice.messaging.dto.UpdateMessagingPrivacyRequest;
import com.sadafm.userservice.messaging.dto.PendingMessageRequestsPage;
import com.sadafm.userservice.messaging.dto.SendMessageRequest;
import com.sadafm.userservice.messaging.dto.ReportMessageRequest;
import com.sadafm.userservice.messaging.dto.StartConversationRequest;
import io.micronaut.core.annotation.Nullable;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface ConversationService {
    MessagingPrivacyResponse privacy(UUID userId);
    void updatePrivacy(UUID userId, UpdateMessagingPrivacyRequest request);
    ConversationMessageResponse start(UUID senderId, StartConversationRequest request);
    UUID recipientForSend(UUID senderId, UUID conversationId);
    boolean isExactRetry(UUID senderId, UUID recipientId, @Nullable UUID conversationId, UUID clientMessageId, String text);
    ConversationMessageResponse send(UUID senderId, UUID conversationId, SendMessageRequest request);
    ConversationInboxResponse inbox(UUID userId, int size,
                                    @Nullable Instant beforeActivityAt, @Nullable UUID beforeConversationId);
    ChatMessageHistoryResponse history(UUID userId, UUID conversationId, int size, @Nullable Long beforeSequence);
    List<PendingMessageRequestResponse> pendingRequests(UUID recipientId);
    PendingMessageRequestsPage pendingRequestsPage(UUID recipientId, int size,
                                                   @Nullable Instant afterExpiresAt, @Nullable UUID afterConversationId);
    boolean acceptRequest(UUID recipientId, UUID conversationId);
    void declineRequest(UUID recipientId, UUID conversationId);
    void reportMessage(UUID reporterId, UUID conversationId, UUID messageId, ReportMessageRequest request);
    long advanceRead(UUID userId, UUID conversationId, AdvanceConversationReadRequest request);
}
