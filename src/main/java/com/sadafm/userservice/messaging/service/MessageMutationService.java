package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.domain.MessageMutationTarget;
import com.sadafm.userservice.messaging.domain.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.dto.ChatMessageActionsResponse;
import com.sadafm.userservice.messaging.dto.EditChatMessageRequest;
import com.sadafm.userservice.messaging.dto.EditChatMessageResponse;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.repository.MessageReactionStore;
import com.sadafm.userservice.messaging.dto.MessageReactionsResponse;
import com.sadafm.userservice.messaging.domain.MessagingContactPolicy;
import com.sadafm.userservice.shared.config.ProblemType;
import com.sadafm.userservice.social.service.SocialPairGuard;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.context.annotation.Requires;
import io.micronaut.transaction.annotation.Transactional;
import jakarta.inject.Singleton;
import lombok.RequiredArgsConstructor;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
@RequiredArgsConstructor
public class MessageMutationService {
    private static final long EDIT_WINDOW_MINUTES = 15;

    private final ConversationStore conversations;
    private final MessageReactionStore reactions;
    private final SocialRelationships relationships;
    private final SocialPairGuard pairGuard;
    private final MessagingSync sync;
    private final Clock clock;

    public ChatMessageActionsResponse actions(UUID actor, UUID conversation, UUID message) {
        UUID peer = requireActiveConversation(actor, conversation);
        var target = findTarget(actor, conversation, message);
        if (target.hidden()) throw notFound();
        boolean own = actor.equals(target.senderId());
        return new ChatMessageActionsResponse(own && canEdit(target, clock.instant()) && canSend(actor, peer, false),
                true, own && !target.deleted(), target.editedAt());
    }

    @Transactional
    public EditChatMessageResponse edit(UUID actor, UUID conversation, UUID message, EditChatMessageRequest request) {
        UUID peer = lockActiveConversation(actor, conversation);
        var target = findTarget(actor, conversation, message);
        if (!actor.equals(target.senderId()) || target.hidden() || target.deleted()) throw notFound();
        Instant now = clock.instant();
        if (!canEdit(target, now) || !canSend(actor, peer, true)) {
            throw ProblemType.MESSAGE_EDIT_NOT_ALLOWED.because("This message can no longer be edited");
        }
        if (!Objects.equals(target.editedAt(), request.expectedEditedAt())) {
            throw ProblemType.MESSAGE_EDIT_CONFLICT.because("This message changed. Refresh it before editing again.");
        }
        if (target.editedAt() != null && target.text().equals(request.text())) {
            return new EditChatMessageResponse(target.editedAt());
        }
        Instant editedAt = now.truncatedTo(ChronoUnit.MICROS);
        if (target.editedAt() != null && !editedAt.isAfter(target.editedAt())) {
            editedAt = target.editedAt().plus(1, ChronoUnit.MICROS);
        }
        if (!conversations.updateMessageText(conversation, message, actor, request.text(), editedAt)) throw notFound();
        sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actor, peer);
        return new EditChatMessageResponse(editedAt);
    }

    @Transactional
    public void deleteForMe(UUID actor, UUID conversation, UUID message) {
        lockActiveConversation(actor, conversation);
        findTarget(actor, conversation, message);
        if (conversations.hideMessage(message, actor)) {
            conversations.refreshUnreadCount(conversation, actor);
            sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actor);
        }
    }

    @Transactional
    public void deleteForEveryone(UUID actor, UUID conversation, UUID message) {
        UUID peer = lockActiveConversation(actor, conversation);
        var target = findTarget(actor, conversation, message);
        if (!actor.equals(target.senderId())) throw notFound();
        if (target.deleted()) return;
        if (target.hidden()) throw notFound();
        if (conversations.tombstoneMessage(conversation, message, actor, clock.instant())) {
            if ("VOICE".equals(target.kind())) conversations.removePrivateVoice(message);
            conversations.refreshUnreadCount(conversation, peer);
            sync.changed(MessagingSync.Kind.MESSAGE_CHANGED, actor, peer);
        }
    }

    private UUID lockActiveConversation(UUID actor, UUID conversation) {
        var before = conversations.findForMember(conversation, actor).orElseThrow(MessageMutationService::notFound);
        pairGuard.lockWithinTransaction(actor, before.otherParticipant(actor));
        return requireActiveConversation(actor, conversation);
    }

    private UUID requireActiveConversation(UUID actor, UUID conversation) {
        return conversations.findActivePeer(conversation, actor).orElseThrow(MessageMutationService::notFound);
    }

    private boolean canSend(UUID actor, UUID peer, boolean locked) {
        var accountPolicy = locked ? conversations.lockRecipientPolicy(peer) : conversations.findPolicy(peer);
        var policy = accountPolicy.map(MessagingAccountPolicy::contactPolicy).orElse(MessagingContactPolicy.OFF);
        return policy == MessagingContactPolicy.ALLOW_REQUESTS ||
                (policy == MessagingContactPolicy.MUTUALS && relationships.followsBoth(actor, peer));
    }

    private MessageMutationTarget findTarget(UUID actor, UUID conversation, UUID message) {
        return conversations.findMutationTarget(conversation, message, actor).orElseThrow(MessageMutationService::notFound);
    }

    private static boolean canEdit(MessageMutationTarget target, Instant now) {
        return !target.deleted() && "TEXT".equals(target.kind())
                && now.isBefore(target.createdAt().plus(EDIT_WINDOW_MINUTES, ChronoUnit.MINUTES));
    }

    private static RuntimeException notFound() {
        return ProblemType.CONVERSATION_NOT_FOUND.because("Message not found");
    }

    @Transactional
    public MessageReactionsResponse putReaction(UUID actorId, UUID conversationId, UUID messageId, String emoji) {
        UUID peer = authorizeReaction(actorId, conversationId, messageId);
        return finishReaction(actorId, peer, conversationId, messageId,
                reactions.put(conversationId, messageId, actorId, emoji));
    }

    @Transactional
    public MessageReactionsResponse removeReaction(UUID actorId, UUID conversationId, UUID messageId) {
        UUID peer = authorizeReaction(actorId, conversationId, messageId);
        return finishReaction(actorId, peer, conversationId, messageId,
                reactions.remove(conversationId, messageId, actorId));
    }

    private UUID authorizeReaction(UUID actor, UUID conversation, UUID message) {
        UUID peer = lockActiveConversation(actor, conversation);
        if (!conversations.isMessageVisible(conversation, actor, message)) throw notFound();
        return peer;
    }

    private MessageReactionsResponse finishReaction(UUID actorId, UUID peer, UUID conversationId, UUID messageId,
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
