package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public record UnreadCountResponse(
    long unreadConversations
) {}
