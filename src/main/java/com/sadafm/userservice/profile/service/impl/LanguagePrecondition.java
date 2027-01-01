package com.sadafm.userservice.profile.service.impl;

import com.sadafm.userservice.profile.domain.LanguageType;
import com.sadafm.userservice.profile.domain.ProficiencyLevel;
import com.sadafm.userservice.profile.domain.UserLanguage;
import com.sadafm.userservice.profile.dto.ExpectedLanguageRole;
import com.sadafm.userservice.shared.config.ProblemType;
import io.micronaut.core.annotation.Nullable;

import java.util.Optional;

/** Checked inside the profile-row transaction, before any language write. */
final class LanguagePrecondition {
    private LanguagePrecondition() {}

    static void require(Optional<UserLanguage> current, @Nullable ExpectedLanguageRole role,
                        @Nullable ProficiencyLevel level) {
        if (role == null) {
            if (level != null) throw ProblemType.INVALID_INPUT.because("expectedLevel requires expectedRole");
            return; // Existing clients retain their unconditional contract.
        }
        if ((role == ExpectedLanguageRole.LEARNING) != (level != null)) {
            throw ProblemType.INVALID_INPUT.because("expectedLevel is required only for an observed learning language");
        }
        boolean matches = switch (role) {
            case ABSENT -> current.isEmpty();
            case NATIVE -> current.filter(UserLanguage::isNative).isPresent();
            case LEARNING -> current.filter(row -> row.languageType() == LanguageType.LEARNING
                    && row.proficiencyLevel() == level).isPresent();
        };
        if (!matches) throw ProblemType.LANGUAGE_CHANGED.because("The language changed since it was read");
    }
}
