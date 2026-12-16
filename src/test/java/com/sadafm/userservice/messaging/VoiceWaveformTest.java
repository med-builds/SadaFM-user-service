package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.MessagingService.VoiceWaveform;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNull;

class VoiceWaveformTest {
    private final VoiceWaveform waveform = new VoiceWaveform();

    @Test
    void roundTripsCanonicalSamplesAndStoresNoEmptyArray() {
        var samples = waveform.parse("[0, 0.00006, 0.60000, 1]");
        assertEquals(samples, waveform.parse(waveform.serialize(samples)));
        assertNull(waveform.serialize(waveform.parse("[]")));
    }

    @Test
    void acceptsOptionalBoundedPresentationSamples() {
        assertEquals(List.of(), waveform.parse(null));
        assertEquals(List.of(), waveform.parse("[]"));
        assertEquals(List.of(0d, 0.1235d, 1d), waveform.parse("[-0, 0.12346, 1e0]"));
        assertEquals(32, waveform.parse("[" + String.join(",", Collections.nCopies(32, "1")) + "]").size());
    }

    @Test
    void rejectsMalformedOrOutOfRangeSamples() {
        for (String invalid : List.of("1", "[NaN]", "[1e400]", "[-0.1]", "[1.000000000000001]",
                "[1,]", "[0] [1]", "[1.0000000000000000000001]", "[\"0.2\"]", "[null]", "[[1]]",
                "[" + String.join(",", Collections.nCopies(33, "1")) + "]", " ".repeat(1025))) {
            assertThrows(IllegalArgumentException.class, () -> waveform.parse(invalid), invalid);
        }
    }
}

