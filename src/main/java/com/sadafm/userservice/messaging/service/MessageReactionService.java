package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.dto.MessageReactionsResponse;

import java.util.UUID;

public interface MessageReactionService {
    MessageReactionsResponse put(UUID actorId, UUID conversationId, UUID messageId, String emoji);

    MessageReactionsResponse remove(UUID actorId, UUID conversationId, UUID messageId);
}
