package com.sadafm.userservice.dm.dto;

import io.micronaut.core.annotation.Nullable;
import com.sadafm.userservice.dm.domain.MessageKind;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

@Serdeable
public record SendMessageRequest(
    @NotNull UUID clientMsgId,
    @NotNull MessageKind kind,
    @Nullable @Size(max = 1000) String body,
    @Nullable @Size(max = 300) String correctedBody,
    @Nullable String mediaUrl,
    @Nullable String mediaObjectKey,
    @Nullable Integer voiceDurationMs,
    @Nullable @Size(max = 32) String voiceCodec,
    @Nullable List<Integer> voiceWaveform,
    @Nullable UUID replyToMessageId
) {}
