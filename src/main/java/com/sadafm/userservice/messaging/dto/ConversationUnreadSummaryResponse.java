package com.sadafm.userservice.messaging.dto;

import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public record ConversationUnreadSummaryResponse(long unreadMessages, long unreadConversations, long pendingRequests,
                                                long unseenRequests) {}
