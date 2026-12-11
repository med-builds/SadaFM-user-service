package com.sadafm.userservice.profile.service;

import com.sadafm.userservice.profile.domain.AvailabilitySlot;
import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.dto.AvailabilityEntry;
import com.sadafm.userservice.profile.dto.MatchExplanationResponse;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MatchScorerTest {

    private final MatchScorer scorer = new MatchScorer();

    private static MatchScorer.ProfileFacts viewer() {
        return new MatchScorer.ProfileFacts(
                Set.of("ar"),
                Map.of("es", ProficiencyLevel.INTERMEDIATE),
                Set.of(Interest.MUSIC, Interest.RUNNING, Interest.COOKING),
                Set.of(LearningObjective.TRAVEL),
                List.of(new AvailabilityEntry(6, AvailabilitySlot.EVENING)),
                "Africa/Casablanca");
    }

    @Test
    void fullComplementScoresHighWithEveryReason() {
        MatchScorer.ProfileFacts candidate = new MatchScorer.ProfileFacts(
                Set.of("es"),
                Map.of("ar", ProficiencyLevel.BEGINNER),
                Set.of(Interest.MUSIC, Interest.RUNNING, Interest.TRAVEL),
                Set.of(LearningObjective.TRAVEL, LearningObjective.JUST_FOR_FUN),
                List.of(new AvailabilityEntry(6, AvailabilitySlot.EVENING)),
                "Europe/Madrid");
        MatchExplanationResponse result = scorer.explain(viewer(), candidate);
        // 40 language + 15 level + 10 interests (2 shared) + 10 objectives + 7 availability (5h overlap)
        assertTrue(result.score() >= 80, "score was " + result.score());
        assertEquals(List.of("NATIVE_TARGET_MATCH", "TARGET_NATIVE_MATCH", "SIMILAR_LEVEL",
                        "SHARED_INTERESTS", "SHARED_OBJECTIVES", "AVAILABILITY_OVERLAP"),
                result.reasons().stream().map(r -> r.code()).toList());
    }

    @Test
    void oneWayLanguageMatchStillExplainsItself() {
        MatchScorer.ProfileFacts candidate = new MatchScorer.ProfileFacts(
                Set.of("es"), Map.of("fr", ProficiencyLevel.FLUENT),
                Set.of(), Set.of(), List.of(), null);
        MatchExplanationResponse result = scorer.explain(viewer(), candidate);
        assertEquals(20, result.score());
        assertEquals("NATIVE_TARGET_MATCH", result.reasons().getFirst().code());
        assertEquals(List.of("es"), result.reasons().getFirst().values());
    }

    @Test
    void emptyProfilesScoreZeroWithoutReasons() {
        MatchScorer.ProfileFacts empty = new MatchScorer.ProfileFacts(
                Set.of(), Map.of(), Set.of(), Set.of(), List.of(), null);
        MatchExplanationResponse result = scorer.explain(empty, empty);
        assertEquals(0, result.score());
        assertTrue(result.reasons().isEmpty());
    }

    @Test
    void scoringIsDeterministic() {
        MatchScorer.ProfileFacts candidate = new MatchScorer.ProfileFacts(
                Set.of("es"), Map.of("ar", ProficiencyLevel.ADVANCED),
                Set.of(Interest.COOKING), Set.of(LearningObjective.TRAVEL),
                List.of(new AvailabilityEntry(1, AvailabilitySlot.MORNING)), "UTC");
        assertEquals(scorer.explain(viewer(), candidate), scorer.explain(viewer(), candidate));
    }
}
