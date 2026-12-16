package com.sadafm.userservice.messaging.service.impl;

import com.sadafm.userservice.messaging.domain.MessagingAccountPolicy;
import com.sadafm.userservice.messaging.domain.MessagingContactPolicy;
import com.sadafm.userservice.messaging.dto.MessagingNotice;
import com.sadafm.userservice.messaging.repository.ConversationStore;
import com.sadafm.userservice.messaging.service.MessagingNoticeEligibility;
import com.sadafm.userservice.preferences.service.NotificationPreferences;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.context.annotation.Requires;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Singleton
@Requires(property = "sadafm.messaging.enabled", value = "true")
class MessagingNoticeEligibilityImpl implements MessagingNoticeEligibility {
    private static final String CANDIDATE = """
            SELECT c.id, m.sender_id, m.type, c.status
              FROM user_service.message m
              JOIN user_service.conversation c ON c.id = m.conversation_id
              JOIN user_service.conversation_member me ON me.conversation_id = c.id AND me.user_id = ?
             WHERE m.id = ?
               AND m.sender_id <> me.user_id
               AND m.type IN ('TEXT', 'GIF', 'VOICE')
               AND m.deleted_at IS NULL
               AND m.created_at > CURRENT_TIMESTAMP - INTERVAL '2 minutes'
               AND m.sequence > GREATEST(me.last_read_sequence, me.cleared_before_sequence)
               AND NOT me.muted_indefinitely
               AND (me.muted_until IS NULL OR me.muted_until <= CURRENT_TIMESTAMP)
               AND NOT EXISTS (
                 SELECT 1 FROM user_service.message_visibility visibility
                 WHERE visibility.message_id = m.id AND visibility.user_id = me.user_id
               )
               AND (c.status = 'ACTIVE' OR (c.status = 'PENDING' AND EXISTS (
                 SELECT 1 FROM user_service.message_request r
                 WHERE r.conversation_id = c.id AND r.requester_id = m.sender_id
                   AND r.recipient_id = me.user_id AND r.status = 'PENDING'
                   AND r.seen_at IS NULL
                   AND r.expires_at > CURRENT_TIMESTAMP
               )))
            """;

    private final JdbcOperations jdbc;
    private final ProfileDirectory profiles;
    private final SocialRelationships relationships;
    private final ConversationStore conversations;
    private final NotificationPreferences notificationPreferences;

    MessagingNoticeEligibilityImpl(JdbcOperations jdbc, ProfileDirectory profiles, SocialRelationships relationships,
                                   ConversationStore conversations, NotificationPreferences notificationPreferences) {
        this.jdbc = jdbc;
        this.profiles = profiles;
        this.relationships = relationships;
        this.conversations = conversations;
        this.notificationPreferences = notificationPreferences;
    }

    @Override
    public Optional<MessagingNotice> eligible(UUID recipientId, UUID messageId) {
        return candidate(recipientId, messageId).flatMap(candidate -> {
            var senderId = candidate.senderId();
            var active = profiles.activeStatusesFromDatabase(List.of(recipientId, senderId));
            if (!Boolean.TRUE.equals(active.get(recipientId)) || !Boolean.TRUE.equals(active.get(senderId))
                    || relationships.blockedBetween(recipientId, senderId)) {
                return Optional.empty();
            }
            var policy = conversations.findPolicy(recipientId)
                    .map(MessagingAccountPolicy::contactPolicy).orElse(MessagingContactPolicy.OFF);
            if (policy == MessagingContactPolicy.OFF
                    || (policy == MessagingContactPolicy.MUTUALS && !relationships.followsBoth(recipientId, senderId))) {
                return Optional.empty();
            }
            var flag = candidate.kind() == MessagingNotice.Kind.REQUEST
                    ? NotificationPreferences.Kind.MESSAGE_REQUEST : NotificationPreferences.Kind.PRIVATE_MESSAGE;
            if (notificationPreferences.filterAllowedRecipients(List.of(recipientId), flag, senderId).isEmpty()) {
                return Optional.empty();
            }
            var notificationSettings = notificationPreferences.messageAppearance(recipientId);
            return Optional.of(new MessagingNotice(messageId, candidate.conversationId(), messageId, candidate.kind(),
                    candidate.mediaType(), notificationSettings.previews(), notificationSettings.sounds()));
        });
    }

    private Optional<Candidate> candidate(UUID userId, UUID messageId) {
        return jdbc.execute(connection -> {
            try (var stmt = connection.prepareStatement(CANDIDATE)) {
                stmt.setObject(1, userId);
                stmt.setObject(2, messageId);
                try (var rows = stmt.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    return Optional.of(new Candidate(rows.getObject(1, UUID.class), rows.getObject(2, UUID.class),
                            MessagingNotice.MediaType.valueOf(rows.getString(3)),
                            "PENDING".equals(rows.getString(4)) ? MessagingNotice.Kind.REQUEST : MessagingNotice.Kind.MESSAGE));
                }
            }
        });
    }

    private record Candidate(UUID conversationId, UUID senderId, MessagingNotice.MediaType mediaType,
                             MessagingNotice.Kind kind) {}
}
