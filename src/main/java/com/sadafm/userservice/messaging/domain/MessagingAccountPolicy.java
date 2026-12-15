package com.sadafm.userservice.messaging.domain;

import io.micronaut.core.annotation.Introspected;

@Introspected
public record MessagingAccountPolicy(MessagingContactPolicy contactPolicy) {}
