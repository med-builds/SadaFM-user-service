package com.sadafm.userservice.shared.realtime;

import java.util.function.BooleanSupplier;

/** Outbound private push without depending on the notification feature internals. */
public interface MessagingPushDispatcher {
    void sendMessagingNotice(MessagingPushNotice notice, BooleanSupplier stillEligible);
}
