package com.sadafm.userservice.profile.service;

import com.sadafm.userservice.profile.domain.Interest;
import com.sadafm.userservice.profile.domain.LearningObjective;
import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.dto.LanguageEntryResponse;
import com.sadafm.userservice.profile.dto.UserProfileResponse;
import io.micronaut.json.JsonMapper;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class DailyDiscoveryTest {
    private static final Instant LAST_MINUTE = Instant.parse("2026-12-14T22:59:00Z");
    private final DailyDiscovery discovery = new DailyDiscovery(JsonMapper.createDefault());

    DailyDiscoveryTest() throws IOException {}

    @Test
    void keepsContentStableUntilLocalMidnightAndRotatesLanguages() {
        var profile = profile(List.of("fr-FR", "en", "fr"), List.of(), List.of());
        var evening = discovery.forProfile(profile, LAST_MINUTE, 60);
        var earlier = discovery.forProfile(profile, LAST_MINUTE.minusSeconds(60), 60);
        var tomorrow = discovery.forProfile(profile, LAST_MINUTE.plusSeconds(60), 60);
        assertEquals(earlier, evening);
        assertEquals("2026-12-14", evening.localDate());
        assertEquals("2026-12-15", tomorrow.localDate());
        assertNotEquals(evening.primaryLanguage(), tomorrow.primaryLanguage());
    }

    @Test
    void ranksSavedInterestsAndGoalsAndKeepsBeginnerPromptsEligible() {
        var technology = profile(List.of("fr"), List.of(Interest.TECHNOLOGY), List.of());
        var work = profile(List.of("fr"), List.of(), List.of(LearningObjective.WORK));
        for (int day = 0; day < 10; day++) {
            Instant now = LAST_MINUTE.plusSeconds(day * 86_400L);
            var tech = discovery.forProfile(technology, now, 0).byLanguage().get("fr").conversation();
            var career = discovery.forProfile(work, now, 0).byLanguage().get("fr").conversation();
            assertEquals("technology", tech.category());
            assertEquals("career", career.category());
            assertEquals("BEGINNER", tech.difficulty());
            assertEquals("BEGINNER", career.difficulty());
        }
    }

    @Test
    void usesNativeLanguageForGlossesAndLabelsFallbackWithoutChangingTheRoomLanguage() {
        var profile = profile(List.of("ja"), List.of(), List.of());
        var cards = discovery.forProfile(profile, LAST_MINUTE, -300).byLanguage();
        assertEquals("ar", cards.get("fr").expression().descriptionLanguage());
        assertEquals("en", cards.get("ja").conversation().language());
        assertEquals("ja", cards.get("ja").conversation().action().payload().language());
        assertEquals("CREATE_ROOM", cards.get("ja").conversation().action().type());
        assertNull(cards.get("ja").expression());
    }

    private static UserProfileResponse profile(List<String> learning, List<Interest> interests,
                                               List<LearningObjective> objectives) {
        var entries = learning.stream().map(code -> new LanguageEntryResponse(code, ProficiencyLevel.BEGINNER)).toList();
        return new UserProfileResponse(UUID.randomUUID(), "mina", "Mina", null, null, "MA", "ar",
                List.of("ar"), entries, LAST_MINUTE, null, null, interests, objectives, List.of(),
                null, null, null, null);
    }
}
