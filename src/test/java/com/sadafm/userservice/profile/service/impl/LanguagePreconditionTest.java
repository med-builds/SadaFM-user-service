package com.sadafm.userservice.profile.service.impl;

import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.domain.UserLanguage;
import com.sadafm.userservice.profile.dto.ExpectedLanguageRole;
import org.junit.jupiter.api.Test;
import org.zalando.problem.ThrowableProblem;

import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class LanguagePreconditionTest {
    private final UUID user = UUID.randomUUID();

    @Test
    void expectedRoleAndLevelMatchOnlyTheObservedState() {
        var beginner = Optional.of(UserLanguage.learning(user, "fr", ProficiencyLevel.BEGINNER));
        assertDoesNotThrow(() -> LanguagePrecondition.require(beginner, ExpectedLanguageRole.LEARNING, ProficiencyLevel.BEGINNER));
        assertDoesNotThrow(() -> LanguagePrecondition.require(Optional.empty(), ExpectedLanguageRole.ABSENT, null));
        var nativeLanguage = Optional.of(UserLanguage.nativeOf(user, "fr"));
        assertDoesNotThrow(() -> LanguagePrecondition.require(nativeLanguage, ExpectedLanguageRole.NATIVE, null));
        var changed = assertThrows(ThrowableProblem.class, () ->
                LanguagePrecondition.require(nativeLanguage, ExpectedLanguageRole.LEARNING, ProficiencyLevel.BEGINNER));
        assertTrue(changed.getType().toString().endsWith("language-changed"));
        assertThrows(ThrowableProblem.class, () ->
                LanguagePrecondition.require(beginner, ExpectedLanguageRole.LEARNING, ProficiencyLevel.ADVANCED));
        assertThrows(ThrowableProblem.class, () ->
                LanguagePrecondition.require(beginner, ExpectedLanguageRole.ABSENT, null));
    }

    @Test
    void legacyRequestsAreUnconditionalButMalformedExpectationsFail() {
        var row = Optional.of(UserLanguage.nativeOf(user, "fr"));
        assertDoesNotThrow(() -> LanguagePrecondition.require(row, null, null));
        assertThrows(ThrowableProblem.class, () -> LanguagePrecondition.require(row, null, ProficiencyLevel.BEGINNER));
        assertThrows(ThrowableProblem.class, () -> LanguagePrecondition.require(row, ExpectedLanguageRole.LEARNING, null));
        assertThrows(ThrowableProblem.class, () -> LanguagePrecondition.require(row, ExpectedLanguageRole.NATIVE, ProficiencyLevel.BEGINNER));
    }
}
