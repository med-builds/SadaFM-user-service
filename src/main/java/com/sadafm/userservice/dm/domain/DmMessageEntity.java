package com.sadafm.userservice.dm.domain;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.data.annotation.Id;
import io.micronaut.data.annotation.MappedEntity;
import java.time.Instant;
import java.util.UUID;

@MappedEntity(value = "dm_messages", schema = "dm_schema")
public record DmMessageEntity(
    @Id UUID id,
    UUID conversationId,
    UUID senderId,
    UUID clientMsgId,
    String kind,
    @Nullable String body,
    @Nullable String correctedBody,
    @Nullable String mediaUrl,
    @Nullable String mediaObjectKey,
    @Nullable Integer voiceDurationMs,
    @Nullable String voiceCodec,
    @Nullable String voiceWaveformJson,
    UUID[] hiddenForUserIds,
    @Nullable Instant editedAt,
    @Nullable Instant deletedAt,
    Instant createdAt,
    @Nullable UUID replyToMessageId,
    @Nullable String roomInvitationJson,
    @Nullable String clientPayloadHash,
    @Nullable String reactionLow,
    @Nullable String reactionHigh
) {}
