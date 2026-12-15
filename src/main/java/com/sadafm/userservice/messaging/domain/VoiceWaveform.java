package com.sadafm.userservice.messaging.domain;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/** Bounded, presentation-only metadata. This does not validate recorded audio. */
public final class VoiceWaveform {
    public static final int MAX_SAMPLES = 32;
    private static final int MAX_JSON_LENGTH = 1024;
    private static final Pattern NUMBER = Pattern.compile("-?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?(?:[eE][+-]?[0-9]+)?");

    private VoiceWaveform() {}

    public static List<Double> parse(String json) {
        if (json == null) return List.of();
        if (json.length() > MAX_JSON_LENGTH) throw invalid();
        String value = json.strip();
        if (!value.startsWith("[") || !value.endsWith("]")) throw invalid();
        String body = value.substring(1, value.length() - 1).strip();
        if (body.isEmpty()) return List.of();
        String[] parts = body.split(",", MAX_SAMPLES + 1);
        if (parts.length > MAX_SAMPLES) throw invalid();
        var result = new ArrayList<Double>(parts.length);
        for (String part : parts) {
            String number = part.strip();
            if (number.length() > 32 || !NUMBER.matcher(number).matches()) throw invalid();
            BigDecimal sample = new BigDecimal(number);
            if (sample.signum() < 0 || sample.compareTo(BigDecimal.ONE) > 0) throw invalid();
            result.add(Math.round(sample.doubleValue() * 10_000) / 10_000d);
        }
        return List.copyOf(result);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid voice waveform");
    }
}
