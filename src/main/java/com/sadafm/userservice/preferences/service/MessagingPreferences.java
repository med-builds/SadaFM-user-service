package com.sadafm.userservice.preferences.service;

import java.util.UUID;

/** The recipient's opt-in settings, independent from message transport and eligibility checks. */
public interface MessagingPreferences {
    MessagingContactPolicy contactPolicy(UUID userId);
    MessagingContactPolicy lockContactPolicy(UUID userId);
    void updateContactPolicy(UUID userId, MessagingContactPolicy policy);
}
