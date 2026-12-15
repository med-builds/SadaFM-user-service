package com.sadafm.userservice.preferences.service;

import io.micronaut.serde.annotation.Serdeable;

@Serdeable
public enum MessagingContactPolicy { OFF, MUTUALS, ALLOW_REQUESTS }
