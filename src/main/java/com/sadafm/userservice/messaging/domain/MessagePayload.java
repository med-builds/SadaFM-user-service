package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Nullable;

/** Validated message metadata; raw private audio is persisted separately. */
public record MessagePayload(String kind, @Nullable String text, @Nullable String reference,
    @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
    @Nullable Integer durationMs, @Nullable String mediaType) {

    public static MessagePayload text(String text) {
        return new MessagePayload("TEXT", text, null, null, null, null, null, null);
    }

    public boolean matches(ChatMessageRow row) {
        return kind.equals(row.kind()) && java.util.Objects.equals(text, row.text())
            && java.util.Objects.equals(reference, row.mediaReference())
            && java.util.Objects.equals(durationMs, row.durationMs())
            && java.util.Objects.equals(mediaType, row.mediaType());
    }
}
