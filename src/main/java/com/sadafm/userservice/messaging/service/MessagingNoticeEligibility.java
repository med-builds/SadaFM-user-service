package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import java.util.Optional;
import java.util.UUID;

public interface MessagingNoticeEligibility {
    Optional<MessagingNotice> eligible(UUID recipientId, UUID messageId);

    default Optional<MessagingNotice> eligible(UUID recipientId, UUID messageId, MessagingNotice.Kind kind) {
        return eligible(recipientId, messageId).filter(notice -> notice.kind() == kind);
    }
}
