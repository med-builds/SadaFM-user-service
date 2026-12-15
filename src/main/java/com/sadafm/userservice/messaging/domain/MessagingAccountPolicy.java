package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;

@Introspected
public record MessagingAccountPolicy(boolean adultVerified, MessagingContactPolicy contactPolicy) {}
