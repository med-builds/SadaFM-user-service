package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;
import io.micronaut.core.annotation.Nullable;

import java.time.Instant;

@Introspected
public record ConversationMemberState(long lastReadSequence, @Nullable Instant mutedUntil, boolean mutedIndefinitely) {}
