package com.sadafm.userservice;

import com.sadafm.userservice.dm.dto.DmStreamEvent;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DmReadReceiptApiTest extends ApiTestBase {
    private static final String DM = "/api/v1/dm";
    private static final String SETTINGS = "/api/v1/users/me/preferences";
    private static final String ALICE = "receipt_alice";
    private static final String BOB = "receipt_bob";

    @Inject NotificationStreamRegistry streams;

    @Override
    public Map<String, String> getProperties() {
        var properties = new LinkedHashMap<>(super.getProperties());
        properties.put("jtalk.dm.max-burst-per-five-seconds", "100");
        return properties;
    }

    @Test
    void defaultsOffAndCanRevokeWithoutLosingOtherSettings() {
        register(ALICE);
        assertEquals(false, privacy(get(SETTINGS, ALICE)).get("showReadReceipts"));
        assertEquals(true, privacy(patch(SETTINGS, ALICE,
            Map.of("privacy", Map.of("showReadReceipts", true, "showOnlineStatus", false))))
            .get("showReadReceipts"));
        assertEquals(Map.of("showReadReceipts", false, "showOnlineStatus", false,
                "allowRoomInvites", "EVERYONE", "messagingContactPolicy", "ALLOW_REQUESTS"),
            privacy(patch(SETTINGS, ALICE, Map.of("privacy", Map.of("showReadReceipts", false)))));
    }

    @Test
    void emitsOnlyFreshExplicitlyViewedPeerMessagesInActiveMutuallyOptedInUnblockedChats() throws Exception {
        register(ALICE);
        register(BOB);
        setSharing(ALICE, true);
        setSharing(BOB, true);
        String conversation = DM + "/conversations/" +
            post(DM + "/conversations/" + id(BOB), ALICE, "").get("id");
        var events = new LinkedBlockingQueue<DmStreamEvent>();
        var sink = streams.register(id(ALICE));
        var subscription = sink.asFlux().subscribe(event -> {
            if (event.getData() instanceof DmStreamEvent dm && "DM_READ".equals(dm.type())) events.add(dm);
        });
        try {
            read(conversation, message(conversation, "Pending request"), true);
            assertNull(events.poll(100, TimeUnit.MILLISECONDS));
            assertEquals(HttpStatus.NO_CONTENT,
                send(HttpRequest.POST(conversation + "/accept", ""), BOB).getStatus());
            setSharing(ALICE, false);
            read(conversation, message(conversation, "Only one opt-in"), true);
            assertNull(events.poll(100, TimeUnit.MILLISECONDS));
            assertEquals(0, ((Number) get(DM + "/unread-count", BOB).get("unreadConversations")).intValue());

            setSharing(ALICE, true);
            String privateMessage = message(conversation, "Private read");
            read(conversation, privateMessage, null);
            assertNull(events.poll(100, TimeUnit.MILLISECONDS));
            read(conversation, privateMessage, true);
            assertNull(events.poll(100, TimeUnit.MILLISECONDS));

            String eligible = message(conversation, "Actually viewed");
            read(conversation, eligible, true);
            var receipt = events.poll(2, TimeUnit.SECONDS);
            assertNotNull(receipt);
            assertEquals(UUID.fromString(eligible), receipt.lastReadMessageId());
            assertEquals(id(BOB), receipt.actorId());
            assertNull(receipt.message(), "Receipt events must not include message bodies");
            read(conversation, eligible, true);
            assertNull(events.poll(100, TimeUnit.MILLISECONDS));

            String blocked = message(conversation, "Before block");
            assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(userPath(ALICE, "/block"), ""), BOB).getStatus());
            read(conversation, blocked, true);
            assertNull(events.poll(100, TimeUnit.MILLISECONDS));
        } finally {
            subscription.dispose();
            streams.unregister(id(ALICE), sink);
        }
    }

    private Map<?, ?> privacy(Map<String, Object> preferences) {
        return (Map<?, ?>) preferences.get("privacy");
    }

    private void setSharing(String user, boolean allowed) {
        patch(SETTINGS, user, Map.of("privacy", Map.of("showReadReceipts", allowed)));
    }

    private String message(String conversation, String body) {
        return (String) post(conversation + "/messages", ALICE,
            Map.of("clientMsgId", UUID.randomUUID(), "kind", "TEXT", "body", body)).get("id");
    }

    private void read(String conversation, String message, Boolean shareReceipt) {
        Map<String, ?> payload = shareReceipt == null ? Map.of("lastReadMessageId", message)
            : Map.of("lastReadMessageId", message, "shareReceipt", shareReceipt);
        assertEquals(HttpStatus.NO_CONTENT, send(HttpRequest.POST(conversation + "/read", payload), BOB).getStatus());
    }
}
