package com.sadafm.userservice.messaging.config;

import java.time.Duration;

public final class MessagingConstants {

    public static final int DEFAULT_PAGE_SIZE = 30;
    public static final int MAX_PAGE_SIZE = 50;
    public static final int MAX_PENDING_REQUESTS = DEFAULT_PAGE_SIZE;
    public static final int MAX_TEXT_LENGTH = 4000;
    public static final Duration REQUEST_LIFETIME = Duration.ofDays(7);

    private MessagingConstants() {
    }
}
