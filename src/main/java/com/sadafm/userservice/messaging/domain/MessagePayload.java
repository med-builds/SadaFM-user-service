package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Nullable;

import java.util.List;

/** Validated message metadata; raw private audio is persisted separately. */
public record MessagePayload(String kind, @Nullable String text, @Nullable String reference,
    @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
    @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform,
    @Nullable GifSize gifSize, @Nullable GifSize previewSize) {

    public record GifSize(int width, int height) {
        public static final int MAX_DIMENSION = 8192;

        public GifSize {
            if (width < 1 || height < 1 || width > MAX_DIMENSION || height > MAX_DIMENSION) {
                throw new IllegalArgumentException("Invalid GIF dimensions");
            }
        }
    }

    public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                          @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                          @Nullable Integer durationMs, @Nullable String mediaType, List<Double> waveform) {
        this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, waveform, null, null);
    }

    public MessagePayload {
        waveform = List.copyOf(waveform);
    }

    public MessagePayload(String kind, @Nullable String text, @Nullable String reference,
                          @Nullable String url, @Nullable String previewUrl, @Nullable String altText,
                          @Nullable Integer durationMs, @Nullable String mediaType) {
        this(kind, text, reference, url, previewUrl, altText, durationMs, mediaType, List.of());
    }

    public static MessagePayload text(String text) {
        return new MessagePayload("TEXT", text, null, null, null, null, null, null);
    }

    public boolean matches(ChatMessageRow row, List<Double> storedWaveform) {
        return kind.equals(row.kind()) && java.util.Objects.equals(text, row.text())
            && java.util.Objects.equals(reference, row.mediaReference())
            && java.util.Objects.equals(durationMs, row.durationMs())
            && java.util.Objects.equals(mediaType, row.mediaType())
            && waveform.equals(storedWaveform);
    }
}


