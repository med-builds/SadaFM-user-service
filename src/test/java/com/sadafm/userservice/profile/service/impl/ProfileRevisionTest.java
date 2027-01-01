package com.sadafm.userservice.profile.service.impl;

import com.sadafm.userservice.profile.domain.AvailabilitySlot;
import com.sadafm.userservice.profile.domain.Gender;
import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.dto.AvailabilityEntry;
import com.sadafm.userservice.profile.dto.DailyDiscoveryResponse;
import com.sadafm.userservice.profile.dto.LanguageEntryResponse;
import com.sadafm.userservice.profile.dto.UserProfileResponse;
import com.sadafm.userservice.social.dto.SocialStatsResponse;
import org.junit.jupiter.api.Test;
import org.zalando.problem.ThrowableProblem;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ProfileRevisionTest {
    private final UUID id = UUID.randomUUID();

    private UserProfileResponse profile(String bio, ProficiencyLevel level, List<Interest> interests,
                                        List<AvailabilityEntry> availability, String timezone) {
        return new UserProfileResponse(id, "mina", "Mina", bio, null, "MA", "ar",
                List.of("ar"), List.of(new LanguageEntryResponse("fr", level)),
                Instant.parse("2026-01-01T00:00:00Z"), null, Gender.FEMALE,
                interests, List.of(LearningObjective.TRAVEL), availability, timezone, null, null, null);
    }

    @Test
    void dynamicSummaryAndOrderingDoNotChangeTheRevision() {
        var morning = new AvailabilityEntry(1, AvailabilitySlot.MORNING);
        var evening = new AvailabilityEntry(3, AvailabilitySlot.EVENING);
        var first = profile("Hello", ProficiencyLevel.BEGINNER, List.of(Interest.MUSIC, Interest.TRAVEL),
                List.of(morning, evening), "Africa/Casablanca");
        var reordered = profile("Hello", ProficiencyLevel.BEGINNER, List.of(Interest.TRAVEL, Interest.MUSIC),
                List.of(evening, morning), "Africa/Casablanca")
                .withSocialStats(new SocialStatsResponse(3, 5, false, false))
                .withDailyDiscovery(new DailyDiscoveryResponse("2026-12-28", "fr", "starter", Map.of()));
        var revision = ProfileRevision.of(first);
        assertEquals(64, revision.length());
        assertEquals(revision, ProfileRevision.of(reordered));
        assertEquals(revision, ProfileRevision.stamp(reordered).profileRevision());
    }

    @Test
    void mutableProfileFieldsAndLanguageLevelChangeTheRevision() {
        var first = profile("Hello", ProficiencyLevel.BEGINNER, List.of(Interest.MUSIC), List.of(), "UTC");
        var revision = ProfileRevision.of(first);
        assertNotEquals(revision, ProfileRevision.of(profile("Edited", ProficiencyLevel.BEGINNER, List.of(Interest.MUSIC), List.of(), "UTC")));
        assertNotEquals(revision, ProfileRevision.of(profile("Hello", ProficiencyLevel.ADVANCED, List.of(Interest.MUSIC), List.of(), "UTC")));
        assertNotEquals(revision, ProfileRevision.of(profile("Hello", ProficiencyLevel.BEGINNER, List.of(Interest.TRAVEL), List.of(), "UTC")));
        assertNotEquals(revision, ProfileRevision.of(profile("Hello", ProficiencyLevel.BEGINNER, List.of(Interest.MUSIC), List.of(), "Europe/Paris")));
        var problem = assertThrows(ThrowableProblem.class, () -> ProfileRevision.require(first, "old"));
        assertTrue(problem.getType().toString().endsWith("profile-changed"));
        assertDoesNotThrow(() -> ProfileRevision.require(first, revision));
    }
}
