package com.sadafm.userservice.dm.service;

import com.sadafm.userservice.dm.domain.DeleteScope;
import com.sadafm.userservice.dm.domain.InboxTab;
import com.sadafm.userservice.dm.domain.PageDirection;
import com.sadafm.userservice.dm.dto.ConversationSummary;
import com.sadafm.userservice.dm.dto.CursorSlice;
import com.sadafm.userservice.dm.dto.DmStreamEvent;
import com.sadafm.userservice.dm.dto.EditMessageRequest;
import com.sadafm.userservice.dm.dto.MessageResponse;
import com.sadafm.userservice.dm.dto.MessageContextResponse;
import com.sadafm.userservice.dm.dto.ReactionEntry;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.dm.dto.ReadReceiptRequest;
import com.sadafm.userservice.dm.dto.ReportMessageRequest;
import com.sadafm.userservice.dm.dto.RoomInvitationRequest;
import com.sadafm.userservice.dm.dto.ThreadChangesResponse;
import com.sadafm.userservice.dm.dto.SendMessageRequest;
import com.sadafm.userservice.dm.dto.UnreadCountResponse;
import com.sadafm.userservice.dm.dto.VoicePlaybackGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadRequest;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface DmService {
    public interface UserPreferencesQueryPort {
        String allowDirectMessages(UUID userId); // EVERYONE | FOLLOWING | MUTUAL | NOBODY
        boolean shareReadReceipts(UUID viewer, UUID peer);
        PushDelivery pushDelivery(UUID userId, DmPushKind kind);
        boolean allowsRoomInvitation(UUID recipientId, UUID actorId, boolean lockPreferences);
    }

    public enum DmPushKind { MESSAGE, REQUEST, ROOM_INVITE }

    public enum PushDelivery { OFF, GENERIC, PREVIEW }

    public record DmPushPreview(String senderName, String text) {}

    public record DmPush(UUID recipientId, UUID conversationId, DmPushKind kind, @Nullable DmPushPreview preview) {
        public DmPush {
            if (kind == DmPushKind.REQUEST) preview = null;
        }

        public DmPush(UUID recipientId, UUID conversationId, DmPushKind kind) {
            this(recipientId, conversationId, kind, null);
        }
    }

    public interface NotificationFanoutPort {
        void emitStream(UUID userId, String eventType, DmStreamEvent payload);
        boolean isOnline(UUID userId);
        void sendPush(DmPush push);
    }

    ConversationSummary getConversation(UUID actorId, UUID conversationId);

    ConversationSummary getOrCreateConversation(UUID actorId, UUID peerId);

    CursorSlice<ConversationSummary> listConversations(
        UUID userId, InboxTab tab, String cursor, int size
    );

    UnreadCountResponse getUnreadCount(UUID userId);

    void acceptRequest(UUID userId, UUID conversationId);

    void declineRequest(UUID userId, UUID conversationId);

    void sendInvitation(RoomInvitationRequest request);

    ThreadChangesResponse threadChanges(UUID userId, UUID conversationId, long afterSequence, int size);

    MessageContextResponse messageContext(UUID userId, UUID conversationId, UUID messageId, int limitPerSide);

    List<ReactionEntry> setReaction(UUID userId, UUID conversationId, UUID messageId, @Nullable String emoji);
    List<ReactionEntry> toggleReaction(UUID userId, UUID messageId, @Nullable String emoji);

    CursorSlice<MessageResponse> listMessages(
        UUID userId, UUID conversationId, String cursor, int size, PageDirection direction
    );

    VoiceUploadGrant requestVoiceUpload(UUID userId, UUID conversationId, VoiceUploadRequest req);

    VoicePlaybackGrant requestVoicePlayback(UUID userId, UUID messageId);

    MessageResponse sendMessage(UUID senderId, UUID conversationId, SendMessageRequest req);

    MessageResponse editMessage(UUID userId, UUID messageId, EditMessageRequest req);

    void deleteMessage(UUID userId, UUID messageId, DeleteScope scope);

    void reportMessage(UUID reporterId, UUID messageId, ReportMessageRequest req);

    void markRead(UUID userId, UUID conversationId, ReadReceiptRequest req);

    void setMute(UUID userId, UUID conversationId, Instant mutedUntil);

    void setArchived(UUID userId, UUID conversationId, boolean archived);

    void emitTyping(UUID userId, UUID conversationId);

}
