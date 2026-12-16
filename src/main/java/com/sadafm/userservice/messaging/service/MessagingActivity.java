package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotificationActivity;
import java.util.UUID;

public interface MessagingActivity {
    void update(UUID userId, MessagingNotificationActivity activity);
}
