package com.sadafm.userservice.messaging.config;

import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;

import java.time.Clock;

@Factory
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingClockFactory {
    @Singleton
    @Requires(missingBeans = Clock.class)
    Clock utcClock() {
        return Clock.systemUTC();
    }
}
