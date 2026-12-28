package com.sadafm.userservice.profile.dto;

import io.micronaut.serde.annotation.Serdeable;

/** An optional caller-observed state for a conditional language mutation. */
@Serdeable
public enum ExpectedLanguageRole {
    ABSENT, NATIVE, LEARNING
}
