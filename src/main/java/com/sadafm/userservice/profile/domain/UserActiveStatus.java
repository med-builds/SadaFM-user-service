package com.sadafm.userservice.profile.domain;

import io.micronaut.core.annotation.Introspected;

import java.util.UUID;

@Introspected
public record UserActiveStatus(UUID id, boolean active) {}
