package com.sadafm.userservice.profile.service;

import com.sadafm.userservice.profile.domain.AvailabilitySlot;
import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.dto.AvailabilityEntry;
import com.sadafm.userservice.profile.dto.MatchExplanationResponse;
import com.sadafm.userservice.profile.dto.MatchReasonResponse;
import jakarta.inject.Singleton;

import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Deterministic partner scoring: the same two profiles always produce the same score and reasons.
 * Weights (100 total): language complement 40, level fit 15, shared interests 20,
 * shared objectives 10, availability overlap 15. Missing data scores neutrally where a person
 * simply has not filled that part in yet, so an empty profile is not punished as a bad match.
 */
@Singleton
public class MatchScorer {

    /** Everything scoring needs about one person, already loaded; the scorer itself touches no database. */
    public record ProfileFacts(
            Set<String> nativeLanguages,
            Map<String, ProficiencyLevel> learningLanguages,
            Set<Interest> interests,
            Set<LearningObjective> objectives,
            List<AvailabilityEntry> availability,
            String timezone) {
    }

    private record ScoredReason(int points, MatchReasonResponse reason) {
    }

    public MatchExplanationResponse explain(ProfileFacts viewer, ProfileFacts candidate) {
        List<ScoredReason> reasons = new ArrayList<>();
        int score = 0;

        // They speak what you are learning (20), and they are learning what you speak (20).
        List<String> theySpeakYouLearn = sortedIntersection(candidate.nativeLanguages(), viewer.learningLanguages().keySet());
        if (!theySpeakYouLearn.isEmpty()) {
            score += 20;
            reasons.add(new ScoredReason(20, new MatchReasonResponse("NATIVE_TARGET_MATCH", theySpeakYouLearn)));
        }
        List<String> youSpeakTheyLearn = sortedIntersection(viewer.nativeLanguages(), candidate.learningLanguages().keySet());
        if (!youSpeakTheyLearn.isEmpty()) {
            score += 20;
            reasons.add(new ScoredReason(20, new MatchReasonResponse("TARGET_NATIVE_MATCH", youSpeakTheyLearn)));
        }

        int levelPoints = levelPoints(viewer, candidate, theySpeakYouLearn, youSpeakTheyLearn);
        score += levelPoints;
        if (levelPoints >= 9) {
            reasons.add(new ScoredReason(levelPoints, new MatchReasonResponse("SIMILAR_LEVEL", List.of())));
        }

        List<String> sharedInterests = viewer.interests().stream()
                .filter(candidate.interests()::contains).map(Enum::name).sorted().toList();
        int interestPoints = Math.min(sharedInterests.size(), 4) * 5;
        score += interestPoints;
        if (!sharedInterests.isEmpty()) {
            reasons.add(new ScoredReason(interestPoints, new MatchReasonResponse("SHARED_INTERESTS", sharedInterests)));
        }

        List<String> sharedObjectives = viewer.objectives().stream()
                .filter(candidate.objectives()::contains).map(Enum::name).sorted().toList();
        int objectivePoints = sharedObjectives.isEmpty() ? 0
                : Math.max(4, 10 * sharedObjectives.size() / Math.max(1, Math.min(viewer.objectives().size(), candidate.objectives().size())));
        score += Math.min(objectivePoints, 10);
        if (!sharedObjectives.isEmpty()) {
            reasons.add(new ScoredReason(Math.min(objectivePoints, 10),
                    new MatchReasonResponse("SHARED_OBJECTIVES", sharedObjectives)));
        }

        int overlapMinutes = overlapMinutes(viewer, candidate);
        int availabilityPoints = Math.min(overlapMinutes, 600) * 15 / 600;
        score += availabilityPoints;
        if (overlapMinutes >= 60) {
            reasons.add(new ScoredReason(availabilityPoints, new MatchReasonResponse(
                    "AVAILABILITY_OVERLAP", List.of(String.valueOf(overlapMinutes / 60)))));
        }

        reasons.sort(Comparator.comparingInt(ScoredReason::points).reversed()
                .thenComparing(r -> r.reason().code()));
        return new MatchExplanationResponse(Math.min(score, 100),
                reasons.stream().map(ScoredReason::reason).toList());
    }

    /**
     * How evenly matched the exchange is: the level at which you learn their language against the level
     * at which they learn yours. Close levels mean neither side carries the whole conversation.
     */
    private int levelPoints(ProfileFacts viewer, ProfileFacts candidate,
                            List<String> theySpeakYouLearn, List<String> youSpeakTheyLearn) {
        if (theySpeakYouLearn.isEmpty() || youSpeakTheyLearn.isEmpty()) {
            return 0;
        }
        ProficiencyLevel mine = viewer.learningLanguages().get(theySpeakYouLearn.getFirst());
        ProficiencyLevel theirs = candidate.learningLanguages().get(youSpeakTheyLearn.getFirst());
        if (mine == null || theirs == null) {
            return 7; // a level was never stated; neutral, not a mismatch
        }
        return switch (Math.abs(mine.ordinal() - theirs.ordinal())) {
            case 0, 1 -> 15;
            case 2 -> 9;
            default -> 4;
        };
    }

    /**
     * Weekly overlap in minutes. Each local window is placed on a fixed reference week (the Monday of
     * 2026-01-05) using each timezone's offset that week, so the result is stable and DST changes do
     * not reshuffle matches week to week; it is an approximation around DST transitions.
     */
    static int overlapMinutes(ProfileFacts a, ProfileFacts b) {
        boolean[] mine = weeklyMinutes(a);
        boolean[] theirs = weeklyMinutes(b);
        int overlap = 0;
        for (int minute = 0; minute < mine.length; minute++) {
            if (mine[minute] && theirs[minute]) {
                overlap++;
            }
        }
        return overlap;
    }

    private static boolean[] weeklyMinutes(ProfileFacts facts) {
        boolean[] week = new boolean[7 * 24 * 60];
        ZoneOffset offset = offsetOf(facts.timezone());
        for (AvailabilityEntry entry : facts.availability()) {
            AvailabilitySlot slot = entry.slot();
            int startUtcMinute = (entry.dayOfWeek() - 1) * 24 * 60 + slot.startHour() * 60
                    - offset.getTotalSeconds() / 60;
            int length = (slot.endHour() - slot.startHour()) * 60;
            for (int i = 0; i < length; i++) {
                week[Math.floorMod(startUtcMinute + i, week.length)] = true;
            }
        }
        return week;
    }

    private static ZoneOffset offsetOf(String timezone) {
        if (timezone == null || timezone.isBlank()) {
            return ZoneOffset.UTC;
        }
        try {
            LocalDate referenceMonday = LocalDate.of(2026, 1, 5);
            return ZoneId.of(timezone).getRules()
                    .getOffset(referenceMonday.atTime(12, 0));
        } catch (RuntimeException invalid) {
            return ZoneOffset.UTC;
        }
    }

    private static List<String> sortedIntersection(Set<String> a, Set<String> b) {
        Set<String> shared = new TreeSet<>(a);
        shared.retainAll(b);
        return List.copyOf(shared);
    }
}
