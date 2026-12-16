package com.sadafm.userservice.notification.web;

import com.sadafm.userservice.notification.web.NotificationController.RefreshHint;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class MessagingRefreshHintTest {
    @Test
    void scopeIsOnlyKeptWhenALiveRevisionIsContiguous() {
        var destination = UUID.randomUUID();
        var baseline = new RefreshHint(8, false, false);
        var contiguous = new RefreshHint(9, true, false, destination);
        assertSame(contiguous, baseline.advance(contiguous));
        var gap = baseline.advance(new RefreshHint(10, true, false, destination));
        assertFalse(gap.live());
        assertNull(gap.conversationId());
        assertSame(gap, gap.advance(contiguous));
    }

    @Test
    void liveGapDoesNotLosePriorDeletionOrEditInvalidation() {
        var baseline = new RefreshHint(8, false, false);
        var newer = baseline.advance(new RefreshHint(10, true, false));
        assertEquals(new RefreshHint(10, false, false), newer);
        assertSame(newer, newer.advance(new RefreshHint(9, true, true)));
        assertSame(newer, newer.advance(new RefreshHint(10, true, false)));
        assertEquals(new RefreshHint(11, true, false), newer.advance(new RefreshHint(11, true, false)));
    }

    @Test
    void reconnectSnapshotStaysSilentAndFirstLiveHintReconcilesHistory() {
        var unset = new RefreshHint(-1, false, false);
        assertEquals(new RefreshHint(12, false, false), unset.advance(new RefreshHint(12, false, false)));
        assertEquals(new RefreshHint(12, false, false), unset.advance(new RefreshHint(12, true, false)));
        var baseline = unset.advance(new RefreshHint(12, false, false));
        assertEquals(new RefreshHint(13, true, true), baseline.advance(new RefreshHint(13, true, true)));
    }
}
