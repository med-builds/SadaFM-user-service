package com.sadafm.userservice.dm.dto;

import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

@Serdeable
public record RoomInvitationRequest(@NotNull UUID senderId, @NotNull UUID targetUserId,
    @NotNull UUID conversationId, @NotNull UUID clientMessageId, @NotNull @Valid RoomInvitation invitation) {}
