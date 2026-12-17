package com.sadafm.userservice.notification.service.impl;

import com.sadafm.userservice.notification.config.NotificationProperties;
import com.sadafm.userservice.notification.domain.NotificationType;
import com.sadafm.userservice.notification.dto.DispatchNotificationResponse;
import com.sadafm.userservice.notification.dto.InternalDispatchNotificationRequest;
import com.sadafm.userservice.notification.dto.PushDeviceTokenRequest;
import com.sadafm.userservice.notification.repository.TestNotificationStore;
import com.sadafm.userservice.notification.service.NotificationStreamRegistry;
import com.sadafm.userservice.notification.service.PushService;
import com.sadafm.userservice.preferences.service.NotificationPreferences;
import com.sadafm.userservice.profile.service.ProfileDirectory;
import com.sadafm.userservice.shared.observability.BusinessMetrics;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.zalando.problem.ThrowableProblem;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class NotificationServiceSecurityTest {

    @Test
    void rejectsMalformedDeviceTokens() {
        NotificationServiceImpl service = createService(List.of(), null, null, null);
        // FCM registration tokens are opaque strings (letters, digits, _ : - .).
        // Anything else — blanks, whitespace, URL characters, emoji, overlong
        // values — is rejected before it can be stored or sent to FCM.
        for (String badToken : List.of(
                "",
                "   ",
                "short",
                "has space",
                "has/slash",
                "has?query=1",
                "has<angle>",
                "has\"quote",
                "has'apos",
                "has\\backslash",
                "émoji-token",
                "x".repeat(5000))) {
            PushDeviceTokenRequest req = new PushDeviceTokenRequest(badToken, "web");
            ThrowableProblem ex = assertThrows(
                    ThrowableProblem.class,
                    () -> service.registerPushDeviceToken(UUID.randomUUID(), req),
                    () -> "Expected rejection for token: " + badToken);
            assertEquals(400, ex.getStatus().getStatusCode());
        }
    }

    @Test
    void acceptsValidDeviceTokens() {
        AtomicReference<String> persisted = new AtomicReference<>();
        NotificationServiceImpl service = createService(List.of(), null, persisted, null);
        for (String goodToken : List.of(
                "dQw4_test_token:APA91bHk-abcDEF123_456",
                "eXaMpLeToKeN-with-dashes_and_underscores:APA91b123",
                "c".repeat(150),
                "f".repeat(164))) {
            PushDeviceTokenRequest req = new PushDeviceTokenRequest(goodToken, "web");
            service.registerPushDeviceToken(UUID.randomUUID(), req);
            assertEquals(goodToken, persisted.get());
        }
    }

    @Test
    void filtersBlockedUsersAndSanitizesUnsafeActorAvatarsOnDispatch() {
        UUID actorId = UUID.randomUUID();
        UUID allowedRecipient = UUID.randomUUID();
        UUID blockedRecipient = UUID.randomUUID();
        AtomicReference<List<UUID>> insertedRecipients = new AtomicReference<>(List.of());
        AtomicReference<String> insertedAvatar = new AtomicReference<>("UNSET");

        NotificationServiceImpl service = createService(
                List.of(blockedRecipient),
                insertedRecipients::set,
                null,
                insertedAvatar);

        DispatchNotificationResponse res = service.dispatchInternal(new InternalDispatchNotificationRequest(
                NotificationType.ROOM_DIRECT_INVITE,
                actorId,
                "Alice",
                "javascript:alert(1)",
                UUID.randomUUID(),
                null,
                "Come join",
                List.of(allowedRecipient, blockedRecipient)));

        assertEquals(1, res.delivered());
        assertEquals(List.of(allowedRecipient), insertedRecipients.get());
        assertNull(insertedAvatar.get());

        service.dispatchInternal(new InternalDispatchNotificationRequest(
                NotificationType.COMMENT_MENTION,
                actorId,
                "Alice",
                "/avatars/avatar-03.svg",
                UUID.randomUUID(),
                null,
                "Hi",
                List.of(allowedRecipient)));
        assertEquals("/avatars/avatar-03.svg", insertedAvatar.get());

        // notifyNewFollower routes through dispatchInternal so block filtering and title formatting share one path.
        service.notifyNewFollower(actorId, blockedRecipient);
        assertEquals(List.of(allowedRecipient), insertedRecipients.get());
        service.notifyNewFollower(actorId, allowedRecipient);
        assertEquals(List.of(allowedRecipient), insertedRecipients.get());
    }

    private static NotificationServiceImpl createService(
            List<UUID> blockedIds,
            java.util.function.Consumer<List<UUID>> onInsertRecipients,
            AtomicReference<String> persistedToken,
            AtomicReference<String> insertedAvatar) {
        SocialRelationships relationships = (SocialRelationships) Proxy.newProxyInstance(
                SocialRelationships.class.getClassLoader(), new Class<?>[]{SocialRelationships.class},
                (p, m, a) -> "findBlockedBetween".equals(m.getName()) ? blockedIds : List.of());
        ProfileDirectory userSvc = (ProfileDirectory) Proxy.newProxyInstance(
                ProfileDirectory.class.getClassLoader(),
                new Class<?>[]{ProfileDirectory.class},
                (p, m, a) -> List.of());
        NotificationStreamRegistry registry = (NotificationStreamRegistry) Proxy.newProxyInstance(
                NotificationStreamRegistry.class.getClassLoader(),
                new Class<?>[]{NotificationStreamRegistry.class},
                (p, m, a) -> "isOnline".equals(m.getName()) ? false : null);
        PushService push = (PushService) Proxy.newProxyInstance(
                PushService.class.getClassLoader(),
                new Class<?>[]{PushService.class},
                (p, m, a) -> null);

        TestNotificationStore store = new TestNotificationStore() {
            @Override
            public void saveDeviceToken(UUID id, UUID userId, String token,
                                        String platform, Instant createdAt) {
                if (persistedToken != null) {
                    persistedToken.set(token);
                }
            }

            @Override
            public BatchInsertResult insertBatch(
                    List<UUID> recipientIds,
                    UUID actorId,
                    String actorName,
                    String actorAvatar,
                    NotificationType type,
                    UUID referenceId,
                    String title,
                    String body,
                    Instant createdAt, Duration dedupTtl) {
                if (onInsertRecipients != null) {
                    onInsertRecipients.accept(new ArrayList<>(recipientIds));
                }
                if (insertedAvatar != null) {
                    insertedAvatar.set(actorAvatar);
                }
                Map<UUID, UUID> out = new LinkedHashMap<>();
                for (UUID r : recipientIds) {
                    out.put(r, UUID.randomUUID());
                }
                return new BatchInsertResult(out, false);
            }

        };

        NotificationPreferences preferences = new NotificationPreferences() {
            @Override
            public boolean allowsRoomInvitation(UUID recipientId, UUID actorId, boolean lockPreferences) {
                throw new AssertionError("This test exercises notification dispatch only");
            }

            @Override
            public List<UUID> roomInviteCandidates(UUID actorId, UUID roomId, List<UUID> recipients) {
                throw new AssertionError("This test exercises notification dispatch only");
            }

            @Override
            public List<UUID> hostLiveRecipients(UUID actorId) {
                return List.of();
            }

            @Override
            public List<UUID> filterAllowedRecipients(List<UUID> recipients, Kind kind, UUID actorId) {
                return recipients;
            }
        };
        return new NotificationServiceImpl(store, relationships, userSvc, registry, push, defaultProps(), preferences,
                new BusinessMetrics(new SimpleMeterRegistry()));
    }

    private static NotificationProperties defaultProps() {
        return new NotificationProperties(
                "sec", null,
                16, Duration.ofMinutes(30), Duration.ofMinutes(5), Duration.ofHours(24), Duration.ofMinutes(10),
                Duration.ofSeconds(25), 14, 30);
    }
}
