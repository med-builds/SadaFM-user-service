package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.dto.MessagingNotificationActivity;
import java.util.UUID;

public interface MessagingActivity {
    void update(UUID userId, MessagingNotificationActivity activity);
}
