package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Nullable;
import jakarta.inject.Singleton;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonToken;
import tools.jackson.core.ObjectReadContext;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.json.JsonFactory;

import java.io.StringWriter;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/** Bounded, presentation-only metadata. This does not validate recorded audio. */
@Singleton
public final class VoiceWaveform {
    public static final int MAX_SAMPLES = 32;
    private static final int MAX_JSON_LENGTH = 1024;
    private static final int MAX_NUMBER_LENGTH = 32;
    private static final JsonFactory JSON = new JsonFactory();

    public List<Double> parse(@Nullable String value) {
        if (value == null) return List.of();
        if (value.length() > MAX_JSON_LENGTH) throw invalid();

        try (var parser = JSON.createParser(ObjectReadContext.empty(), value)) {
            if (parser.nextToken() != JsonToken.START_ARRAY) throw invalid();

            var samples = new ArrayList<Double>();
            JsonToken token;
            while ((token = parser.nextToken()) != JsonToken.END_ARRAY) {
                if (token == null || !token.isNumeric() || samples.size() >= MAX_SAMPLES
                        || parser.getStringLength() > MAX_NUMBER_LENGTH) throw invalid();
                BigDecimal sample = parser.getDecimalValue();
                if (sample.signum() < 0 || sample.compareTo(BigDecimal.ONE) > 0) throw invalid();
                samples.add(Math.round(sample.doubleValue() * 10_000) / 10_000d);
            }
            if (parser.nextToken() != null) throw invalid();
            return List.copyOf(samples);
        } catch (JacksonException | NumberFormatException badJson) {
            throw invalid();
        }
    }

    /** Empty and omitted waveforms use the same JSONB representation. */
    @Nullable
    public String serialize(List<Double> samples) {
        if (samples.isEmpty()) return null;

        var buffer = new StringWriter();
        try (var generator = JSON.createGenerator(ObjectWriteContext.empty(), buffer)) {
            double[] values = samples.stream().mapToDouble(Double::doubleValue).toArray();
            generator.writeArray(values, 0, values.length);
        } catch (JacksonException invalidData) {
            throw new IllegalStateException("Could not serialize voice waveform", invalidData);
        }
        return buffer.toString();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid voice waveform");
    }
}
