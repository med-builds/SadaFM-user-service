package com.sadafm.userservice.dm.web;

import com.sadafm.userservice.dm.domain.DeleteScope;
import com.sadafm.userservice.dm.domain.InboxTab;
import com.sadafm.userservice.dm.domain.PageDirection;
import com.sadafm.userservice.dm.dto.ConversationSummary;
import com.sadafm.userservice.dm.dto.CursorSlice;
import com.sadafm.userservice.dm.dto.EditMessageRequest;
import com.sadafm.userservice.dm.dto.MessageResponse;
import com.sadafm.userservice.dm.dto.MessageContextResponse;
import com.sadafm.userservice.dm.dto.ReactionEntry;
import com.sadafm.userservice.dm.dto.SetReactionRequest;
import com.sadafm.userservice.dm.dto.ThreadChangesResponse;
import com.sadafm.userservice.dm.dto.MuteConversationRequest;
import com.sadafm.userservice.dm.dto.ReadReceiptRequest;
import com.sadafm.userservice.dm.dto.ReportMessageRequest;
import com.sadafm.userservice.dm.dto.SendMessageRequest;
import com.sadafm.userservice.dm.dto.UnreadCountResponse;
import com.sadafm.userservice.dm.dto.VoicePlaybackGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadGrant;
import com.sadafm.userservice.dm.dto.VoiceUploadRequest;
import com.sadafm.userservice.dm.service.DmService;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.annotation.*;
import io.micronaut.scheduling.TaskExecutors;
import io.micronaut.scheduling.annotation.ExecuteOn;
import io.micronaut.security.annotation.Secured;
import io.micronaut.security.rules.SecurityRule;
import io.micronaut.validation.Validated;
import jakarta.validation.Valid;
import com.sadafm.userservice.shared.security.CurrentUser;
import java.util.List;
import java.util.UUID;

@Validated
@Secured(SecurityRule.IS_AUTHENTICATED)
@ExecuteOn(TaskExecutors.BLOCKING)
@Controller("/api/v1/dm")
class DmController {
    private final DmService dmService;

    DmController(DmService dmService) { this.dmService = dmService; }

    @Get("/unread-count")
    public UnreadCountResponse unreadCount(@CurrentUser UUID userId) {
        return dmService.getUnreadCount(userId);
    }

    @Get("/conversations")
    public CursorSlice<ConversationSummary> listConversations(
        @CurrentUser UUID userId,
        @QueryValue(defaultValue = "PRIMARY") InboxTab tab,
        @Nullable @QueryValue String cursor,
        @QueryValue(defaultValue = "20") int size
    ) {
        return dmService.listConversations(userId, tab, cursor, size);
    }

    @Get("/conversations/{conversationId}")
    public ConversationSummary conversation(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        return dmService.getConversation(userId, conversationId);
    }

    @Post("/conversations/{peerUserId}")
    @Status(HttpStatus.CREATED)
    public ConversationSummary openConversation(@CurrentUser UUID userId, @PathVariable UUID peerUserId) {
        return dmService.getOrCreateConversation(userId, peerUserId);
    }

    @Post("/conversations/{conversationId}/accept")
    @Status(HttpStatus.NO_CONTENT)
    public void acceptRequest(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        dmService.acceptRequest(userId, conversationId);
    }

    @Post("/conversations/{conversationId}/decline")
    @Status(HttpStatus.NO_CONTENT)
    public void declineRequest(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        dmService.declineRequest(userId, conversationId);
    }

    @Get("/conversations/{conversationId}/changes")
    public ThreadChangesResponse threadChanges(@CurrentUser UUID userId, @PathVariable UUID conversationId,
        @QueryValue(defaultValue = "0") long afterSequence, @QueryValue(defaultValue = "50") int size) {
        return dmService.threadChanges(userId, conversationId, afterSequence, size);
    }

    @Get("/conversations/{conversationId}/messages/{messageId}/context")
    public MessageContextResponse messageContext(@CurrentUser UUID userId, @PathVariable UUID conversationId,
        @PathVariable UUID messageId, @QueryValue(defaultValue = "15") int limitPerSide) {
        return dmService.messageContext(userId, conversationId, messageId, limitPerSide);
    }

    @Put("/conversations/{conversationId}/messages/{messageId}/reaction")
    public List<ReactionEntry> setReaction(@CurrentUser UUID userId, @PathVariable UUID conversationId,
        @PathVariable UUID messageId, @Valid @Body SetReactionRequest request) {
        return dmService.setReaction(userId, conversationId, messageId, request.emoji());
    }

    @Delete("/conversations/{conversationId}/messages/{messageId}/reaction")
    public List<ReactionEntry> removeReaction(@CurrentUser UUID userId, @PathVariable UUID conversationId,
        @PathVariable UUID messageId) {
        return dmService.setReaction(userId, conversationId, messageId, null);
    }

    @Put("/messages/{messageId}/reaction")
    public List<ReactionEntry> toggleReaction(@CurrentUser UUID userId, @PathVariable UUID messageId,
        @Valid @Body SetReactionRequest request) {
        return dmService.toggleReaction(userId, messageId, request.emoji());
    }

    @Get("/conversations/{conversationId}/messages")
    public CursorSlice<MessageResponse> listMessages(
        @CurrentUser UUID userId,
        @PathVariable UUID conversationId,
        @Nullable @QueryValue String cursor,
        @QueryValue(defaultValue = "30") int size,
        @QueryValue(defaultValue = "OLDER") PageDirection direction
    ) {
        return dmService.listMessages(userId, conversationId, cursor, size, direction);
    }

    @Post("/conversations/{conversationId}/voice-notes/upload-url")
    public VoiceUploadGrant voiceUploadUrl(
        @CurrentUser UUID userId, @PathVariable UUID conversationId, @Valid @Body VoiceUploadRequest req
    ) {
        return dmService.requestVoiceUpload(userId, conversationId, req);
    }

    @Get("/messages/{messageId}/media-url")
    public VoicePlaybackGrant voicePlaybackUrl(@CurrentUser UUID userId, @PathVariable UUID messageId) {
        return dmService.requestVoicePlayback(userId, messageId);
    }

    @Post("/conversations/{conversationId}/messages")
    @Status(HttpStatus.CREATED)
    public MessageResponse sendMessage(
        @CurrentUser UUID userId, @PathVariable UUID conversationId, @Valid @Body SendMessageRequest req
    ) {
        return dmService.sendMessage(userId, conversationId, req);
    }

    @Patch("/messages/{messageId}")
    public MessageResponse editMessage(
        @CurrentUser UUID userId, @PathVariable UUID messageId, @Valid @Body EditMessageRequest req
    ) {
        return dmService.editMessage(userId, messageId, req);
    }

    @Delete("/messages/{messageId}")
    @Status(HttpStatus.NO_CONTENT)
    public void deleteMessage(
        @CurrentUser UUID userId, @PathVariable UUID messageId, @QueryValue(defaultValue = "SELF") DeleteScope scope
    ) {
        dmService.deleteMessage(userId, messageId, scope);
    }

    @Post("/messages/{messageId}/report")
    @Status(HttpStatus.ACCEPTED)
    public void reportMessage(
        @CurrentUser UUID userId, @PathVariable UUID messageId, @Valid @Body ReportMessageRequest req
    ) {
        dmService.reportMessage(userId, messageId, req);
    }

    @Post("/conversations/{conversationId}/read")
    @Status(HttpStatus.NO_CONTENT)
    public void markRead(
        @CurrentUser UUID userId, @PathVariable UUID conversationId, @Valid @Body ReadReceiptRequest req
    ) {
        dmService.markRead(userId, conversationId, req);
    }

    @Patch("/conversations/{conversationId}/mute")
    @Status(HttpStatus.NO_CONTENT)
    public void mute(
        @CurrentUser UUID userId, @PathVariable UUID conversationId, @Nullable @Body MuteConversationRequest req
    ) {
        dmService.setMute(userId, conversationId, req != null ? req.mutedUntil() : null);
    }

    @Post("/conversations/{conversationId}/archive")
    @Status(HttpStatus.NO_CONTENT)
    public void archive(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        dmService.setArchived(userId, conversationId, true);
    }

    @Delete("/conversations/{conversationId}/archive")
    @Status(HttpStatus.NO_CONTENT)
    public void unarchive(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        dmService.setArchived(userId, conversationId, false);
    }

    @Post("/conversations/{conversationId}/typing")
    @Status(HttpStatus.NO_CONTENT)
    public void typing(@CurrentUser UUID userId, @PathVariable UUID conversationId) {
        dmService.emitTyping(userId, conversationId);
    }
}
