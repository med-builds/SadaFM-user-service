package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.domain.ConversationStatus;
import com.sadafm.userservice.messaging.dto.MessageReactionsResponse;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.repository.MessageReactionStore;
import com.sadafm.userservice.messaging.service.MessageReactionService;
import com.sadafm.userservice.messaging.service.MessagingSync;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.social.service.SocialPairGuard;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.context.annotation.Requires;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.util.List;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
class MessageReactionServiceImpl implements MessageReactionService {

    private final ConversationStore conversations;
    private final MessageReactionStore reactions;
    private final ProfileDirectory profiles;
    private final SocialRelationships relationships;
    private final SocialPairGuard pairGuard;
    private final MessagingSync sync;

    @Override
    @Transactional
    public MessageReactionsResponse put(UUID actorId, UUID conversationId, UUID messageId, String emoji) {
        UUID peer = authorize(actorId, conversationId, messageId);
        return finish(actorId, peer, conversationId, messageId,
                reactions.put(conversationId, messageId, actorId, emoji));
    }

    @Override
    @Transactional
    public MessageReactionsResponse remove(UUID actorId, UUID conversationId, UUID messageId) {
        UUID peer = authorize(actorId, conversationId, messageId);
        return finish(actorId, peer, conversationId, messageId,
                reactions.remove(conversationId, messageId, actorId));
    }

    private UUID authorize(UUID actorId, UUID conversationId, UUID messageId) {
        var before = conversations.findForMember(conversationId, actorId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Message not found"));
        UUID peer = before.otherParticipant(actorId);
        pairGuard.lockWithinTransaction(actorId, peer);
        var current = conversations.findForMember(conversationId, actorId)
                .orElseThrow(() -> ProblemType.CONVERSATION_NOT_FOUND.because("Message not found"));
        var active = profiles.activeStatusesFromDatabase(List.of(actorId, peer));
        if (current.status() != ConversationStatus.ACTIVE
                || !Boolean.TRUE.equals(active.get(actorId))
                || !Boolean.TRUE.equals(active.get(peer))
                || relationships.blockedBetween(actorId, peer)
                || !conversations.isMessageVisible(conversationId, actorId, messageId)) {
            throw ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
        }
        return peer;
    }

    private MessageReactionsResponse finish(UUID actorId, UUID peer, UUID conversationId, UUID messageId,
                                             boolean changed) {
        if (changed) {
            if (conversations.isMessageVisible(conversationId, peer, messageId)) {
                sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actorId, peer);
            } else {
                sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actorId);
            }
        }
        return new MessageReactionsResponse(reactions.summaries(List.of(messageId), actorId)
                .getOrDefault(messageId, List.of()));
    }
}
