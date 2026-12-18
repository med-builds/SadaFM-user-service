package com.sadafm.userservice.dm.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.dm.domain.MessageKind;
import io.micronaut.serde.annotation.Serdeable;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Serdeable
public record MessageResponse(
    UUID id,
    UUID conversationId,
    UUID senderId,
    UUID clientMsgId,
    MessageKind kind,
    @Nullable String body,
    @Nullable String correctedBody,
    @Nullable String mediaUrl,
    boolean hasVoiceNote,
    @Nullable Integer voiceDurationMs,
    @Nullable String voiceCodec,
    List<Integer> voiceWaveform,
    boolean deleted,
    @Nullable Instant editedAt,
    Instant createdAt,
    @Nullable ReplyPreview reply,
    @JsonInclude(JsonInclude.Include.ALWAYS) List<ReactionEntry> reactions,
    @Nullable RoomInvitation invitation
) {}
