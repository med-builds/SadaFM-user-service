package com.sadafm.userservice.messaging.domain;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VoiceWaveformTest {
    @Test
    void acceptsOptionalBoundedPresentationSamples() {
        assertEquals(List.of(), VoiceWaveform.parse(null));
        assertEquals(List.of(), VoiceWaveform.parse("[]"));
        assertEquals(List.of(0d, 0.1235d, 1d), VoiceWaveform.parse("[-0, 0.12346, 1e0]"));
        assertEquals(32, VoiceWaveform.parse("[" + String.join(",", Collections.nCopies(32, "1")) + "]").size());
    }

    @Test
    void rejectsMalformedOrOutOfRangeSamples() {
        for (String invalid : List.of("1", "[NaN]", "[1e400]", "[-0.1]", "[1.000000000000001]",
                "[1,]", "[\"0.2\"]", "[null]", "[[1]]",
                "[" + String.join(",", Collections.nCopies(33, "1")) + "]", " ".repeat(1025))) {
            assertThrows(IllegalArgumentException.class, () -> VoiceWaveform.parse(invalid), invalid);
        }
    }
}
