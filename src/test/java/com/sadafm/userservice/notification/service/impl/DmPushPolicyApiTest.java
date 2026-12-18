package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.dm.dto.DmStreamEvent;
import com.sadafm.userservice.dm.service.DmService.DmPush;
import com.sadafm.userservice.dm.service.DmService.DmPushKind;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.test.annotation.MockBean;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DmPushPolicyApiTest extends ApiTestBase {
    private String sender;
    private String recipient;
    private static final String CONVERSATIONS = "/api/v1/dm/conversations";
    private static final String PREFERENCES = "/api/v1/users/me/preferences";
    private final List<DmPush> notices = new CopyOnWriteArrayList<>();

    @Inject NotificationStreamRegistry streams;

    @MockBean(DmNotificationAdapter.class)
    DmNotificationAdapter capturePush(NotificationStreamRegistry registry) {
        return new DmNotificationAdapter(registry, null) {
            @Override
            public void sendPush(DmPush push) {
                notices.add(push);
            }
        };
    }

    @Override
    public Map<String, String> getProperties() {
        var settings = new LinkedHashMap<>(super.getProperties());
        settings.put("jtalk.dm.max-burst-per-five-seconds", "100");
        settings.put("jtalk.dm.max-messages-per-minute", "100");
        return settings;
    }

    @BeforeEach
    void registerPair() {
        notices.clear();
        var suffix = UUID.randomUUID().toString().substring(0, 8);
        sender = "push_sender_" + suffix;
        recipient = "push_recipient_" + suffix;
        register(sender);
        register(recipient);
    }

    @Test
    void onlyFirstPendingMessageCanPushAndBellStaysSeparate() {
        patch(PREFERENCES, recipient, Map.of("notifications", Map.of("messagePreviews", true)));
        String thread = open();
        for (int i = 0; i < 3; i++) message(thread);
        assertEquals(List.of(new DmPush(id(recipient), threadId(thread), DmPushKind.REQUEST)), notices);
        assertEquals(1, unreadDm());
        assertEquals(0, ((Number) get("/api/v1/notifications/unread-count", recipient).get("count")).intValue());
        assertEquals(List.of(), get("/api/v1/notifications", recipient).get("content"));
    }

    @Test
    void firstRequestSeenOnlineDoesNotTurnLaterMessagesIntoPushes() throws Exception {
        String thread = open();
        var frames = new LinkedBlockingQueue<DmStreamEvent>();
        var sink = streams.register(id(recipient));
        var subscription = sink.asFlux().subscribe(event -> {
            if (event.getData() instanceof DmStreamEvent dm) frames.add(dm);
        });
        try {
            message(thread);
            DmStreamEvent first = frames.poll(2, TimeUnit.SECONDS);
            assertNotNull(first);
            assertEquals("DM_MESSAGE_CREATED", first.type());
            assertEquals(Boolean.TRUE, first.request());
            assertTrue(notices.isEmpty());
        } finally {
            subscription.dispose();
            streams.unregister(id(recipient), sink);
        }
        message(thread);
        message(thread);
        assertTrue(notices.isEmpty());
    }

    @Test
    void activeBurstCoalescesAndMutedArchiveDoesNotResurface() {
        String thread = active();
        for (int i = 0; i < 6; i++) message(thread);
        assertEquals(List.of(new DmPush(id(recipient), threadId(thread), DmPushKind.MESSAGE)), notices);

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(thread + "/archive", ""), recipient).getStatus());
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PATCH(thread + "/mute",
                Map.of("mutedUntil", Instant.now().plusSeconds(3600))), recipient).getStatus());
        redis.sync().flushall(); // Remove the previous cooldown so it cannot mask a mute regression.
        message(thread);
        assertEquals(1, notices.size());
        assertEquals(0, unreadDm());
        assertTrue((Boolean) get(thread, recipient).get("archived"));

        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.PATCH(thread + "/mute", "{}"), recipient).getStatus());
        message(thread);
        assertEquals(2, notices.size());
        assertEquals(1, unreadDm());
        assertFalse((Boolean) get(thread, recipient).get("archived"));
    }

    @Test
    void globalOptOutAndLocalQuietHoursRemainServerSide() {
        String thread = active();
        patch(PREFERENCES, recipient, Map.of("notifications", Map.of("privateMessages", false)));
        message(thread);
        assertTrue(notices.isEmpty());
        var timezone = ZoneId.of("Pacific/Auckland");
        var now = LocalTime.now(timezone).withNano(0);
        patch(PREFERENCES, recipient, Map.of("notifications", Map.of(
            "privateMessages", true,
            "quietHours", Map.of("start", now.minusHours(1).toString(), "end", now.plusHours(1).toString(),
                "timezone", timezone.getId()))));
        message(thread);
        assertTrue(notices.isEmpty());
        assertEquals(1, unreadDm());
    }

    @Test
    void acceptedThreadPreviewRequiresOptInAndIsBounded() {
        String thread = active();
        patch(PREFERENCES, recipient, Map.of("notifications", Map.of("messagePreviews", true)));
        post(thread + "/messages", sender, Map.of("kind", "TEXT", "body", "x".repeat(180),
                "clientMsgId", UUID.randomUUID()));
        assertEquals(1, notices.size());
        var notice = notices.getFirst();
        assertEquals(DmPushKind.MESSAGE, notice.kind());
        assertEquals(sender, notice.preview().senderName());
        assertEquals(120, notice.preview().text().length());
    }

    private String open() {
        return CONVERSATIONS + "/" + post(CONVERSATIONS + "/" + id(recipient), sender, Map.of()).get("id");
    }

    private String active() {
        String thread = open();
        message(thread);
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(thread + "/accept", ""), recipient).getStatus());
        notices.clear();
        return thread;
    }

    private void message(String thread) {
        post(thread + "/messages", sender,
            Map.of("kind", "TEXT", "body", "never part of a push", "clientMsgId", UUID.randomUUID()));
    }

    private static UUID threadId(String threadPath) {
        return UUID.fromString(threadPath.substring(CONVERSATIONS.length() + 1));
    }

    private int unreadDm() {
        return ((Number) get("/api/v1/dm/unread-count", recipient).get("unreadConversations")).intValue();
    }
}
