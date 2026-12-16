package com.sadafm.userservice.notification.domain;

import com.sadafm.userservice.preferences.dto.UserPreferences;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NotificationDeduplicationTest {

    private final UUID actor = UUID.randomUUID();
    private final UUID recipient = UUID.randomUUID();

    @Test
    void hostLiveDedupIsPerHostNotPerRoom() {
        String first = NotificationDeduplication.buildDedupKey(
                NotificationType.HOST_WENT_LIVE, actor, UUID.randomUUID(), null);
        String restartedRoom = NotificationDeduplication.buildDedupKey(
                NotificationType.HOST_WENT_LIVE, actor, UUID.randomUUID(), null);
        assertEquals(first, restartedRoom);
    }

    @Test
    void commentDedupIsPerActorRoomAndRecipient() {
        UUID room = UUID.randomUUID();
        String reply = NotificationDeduplication.buildDedupKey(
                NotificationType.COMMENT_REPLY, actor, room, recipient);
        assertEquals(reply, NotificationDeduplication.buildDedupKey(
                NotificationType.COMMENT_REPLY, actor, room, recipient));
        assertNotEquals(reply, NotificationDeduplication.buildDedupKey(
                NotificationType.COMMENT_REPLY, actor, UUID.randomUUID(), recipient));
        assertNotEquals(reply, NotificationDeduplication.buildDedupKey(
                NotificationType.COMMENT_REPLY, actor, room, UUID.randomUUID()));
        assertNotEquals(reply, NotificationDeduplication.buildDedupKey(
                NotificationType.COMMENT_MENTION, actor, room, recipient));
    }

    @Test
    void commentReplyPreferenceInheritsOldCombinedToggle() {
        var mentionsOff = new UserPreferences.Notifications(
                null, null, false, null, null, null, null, null, null, null, null, null);
        assertFalse(mentionsOff.commentReply());

        var defaults = new UserPreferences.Notifications(
                null, null, null, null, null, null, null, null, null, null, null, null);
        assertTrue(defaults.commentMentions());
        assertTrue(defaults.commentReply());

        var explicit = new UserPreferences.Notifications(
                null, null, false, true, null, null, null, null, null, null, null, null);
        assertFalse(explicit.commentMentions());
        assertTrue(explicit.commentReply());
    }
}
