package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.dto.ConversationMuteResponse;
import com.sadafm.userservice.messaging.dto.ConversationUnreadSummaryResponse;
import com.sadafm.userservice.messaging.dto.UpdateConversationMuteRequest;
import com.sadafm.userservice.messaging.dto.AdvanceConversationReadRequest;
import com.sadafm.userservice.messaging.dto.ConversationReadResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageHistoryResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageUpdatesResponse;
import com.sadafm.userservice.messaging.dto.ChatMessageContextResponse;
import com.sadafm.userservice.messaging.dto.ConversationInboxResponse;
import com.sadafm.userservice.messaging.dto.ConversationDetailsResponse;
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
import java.util.Optional;
import java.util.UUID;
import com.sadafm.userservice.messaging.domain.MessagePayload;
import com.sadafm.userservice.messaging.domain.VoiceMedia;

public interface ConversationService {
    MessagingPrivacyResponse privacy(UUID userId);
    void updatePrivacy(UUID userId, UpdateMessagingPrivacyRequest request);
    ConversationMessageResponse start(UUID senderId, StartConversationRequest request);
    record PreparedSend(UUID recipientId, Optional<ConversationMessageResponse> committed) {}

    /** Checks authorization before admission; any committed retry is revalidated under the pair lock. */
    PreparedSend prepareStart(UUID senderId, StartConversationRequest request);
    PreparedSend prepareSend(UUID senderId, UUID conversationId, UUID clientMessageId, MessagePayload body);
    ConversationMessageResponse sendMedia(UUID senderId, UUID conversationId, UUID clientMessageId,
                                          MessagePayload body, @Nullable byte[] bytes);


    VoiceMedia readVoice(UUID actorId, UUID conversationId, UUID messageId);

    ConversationMessageResponse send(UUID senderId, UUID conversationId, SendMessageRequest request);
    ConversationDetailsResponse details(UUID userId, UUID conversationId);

    ConversationUnreadSummaryResponse unreadSummary(UUID userId);
    ConversationMuteResponse updateMute(UUID userId, UUID conversationId, UpdateConversationMuteRequest request);

    ConversationDetailsResponse withRecipient(UUID userId, UUID recipientId);

    ConversationInboxResponse inbox(UUID userId, int size, @Nullable Instant beforeActivityAt,
                                    @Nullable UUID beforeConversationId, boolean unreadOnly, String query);

    ConversationInboxResponse inbox(UUID userId, int size,
                                    @Nullable Instant beforeActivityAt, @Nullable UUID beforeConversationId);
    ChatMessageContextResponse context(UUID userId, UUID conversationId, UUID messageId);

    ChatMessageHistoryResponse history(UUID userId, UUID conversationId, int size, @Nullable Long beforeSequence);
    ChatMessageUpdatesResponse newerMessages(UUID userId, UUID conversationId, int size, long afterSequence);
    List<PendingMessageRequestResponse> pendingRequests(UUID recipientId);
    PendingMessageRequestsPage pendingRequestsPage(UUID recipientId, int size,
                                                   @Nullable Instant afterExpiresAt, @Nullable UUID afterConversationId);
    PendingMessageRequestResponse pendingRequest(UUID recipientId, UUID conversationId);
    void markRequestSeen(UUID recipientId, UUID conversationId);
    boolean acceptRequest(UUID recipientId, UUID conversationId);
    void declineRequest(UUID recipientId, UUID conversationId);
    void reportMessage(UUID reporterId, UUID conversationId, UUID messageId, ReportMessageRequest request);
    ConversationReadResponse advanceRead(UUID userId, UUID conversationId, AdvanceConversationReadRequest request);
}


