package com.sadafm.userservice.messaging.dto;

import io.micronaut.core.annotation.Nullable;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

@Serdeable
public record MessagingNotificationActivity(@NotNull UUID clientId, @NotNull Boolean foreground,
                                            @Nullable UUID conversationId, @NotNull Surface surface,
                                            @NotNull Voice voice) {
    public enum Surface { CHAT, INBOX, OTHER }
    public enum Voice { NONE, LISTENING, SPEAKING }
}
