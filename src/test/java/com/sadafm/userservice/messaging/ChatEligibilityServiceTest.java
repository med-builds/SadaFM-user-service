package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.config.ChatPilotConfiguration;
import com.sadafm.userservice.social.service.SocialRelationships;
import com.sadafm.userservice.messaging.service.ChatEligibilityService;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChatEligibilityServiceTest {
    private static final UUID CALLER = UUID.randomUUID();
    private static final UUID RECIPIENT = UUID.randomUUID();
    private static final UUID OUTSIDER = UUID.randomUUID();

    @Test
    void skipsDatabaseForDefaultClosedPilotSelfAndNonMembers() {
        var config = new ChatPilotConfiguration();
        var attempts = new AtomicInteger();
        var graph = graph((caller, recipient) -> {
            attempts.incrementAndGet();
            return true;
        });
        var service = new ChatEligibilityService(config, graph);

        assertFalse(service.mayStartChat(CALLER, RECIPIENT));
        config.setMembers(Set.of(CALLER, RECIPIENT));
        assertFalse(service.mayStartChat(CALLER, CALLER));
        assertFalse(service.mayStartChat(OUTSIDER, RECIPIENT));
        assertFalse(service.mayStartChat(CALLER, OUTSIDER));
        assertFalse(service.mayStartChat(CALLER, null));
        assertEquals(0, attempts.get());
    }

    @Test
    void usesOneAuthoritativeDecisionForAnEnrolledPair() {
        var config = new ChatPilotConfiguration();
        config.setMembers(Set.of(CALLER, RECIPIENT));
        var attempts = new AtomicInteger();
        var graph = graph((caller, recipient) -> {
            attempts.incrementAndGet();
            return caller.equals(CALLER) && recipient.equals(RECIPIENT);
        });
        var service = new ChatEligibilityService(config, graph);
        assertTrue(service.mayStartChat(CALLER, RECIPIENT));
        assertFalse(service.mayStartChat(RECIPIENT, CALLER));
        assertEquals(2, attempts.get());
    }

    private static SocialRelationships graph(BiPredicate<UUID, UUID> eligible) {
        return new SocialRelationships() {
            @Override
            public List<UUID> findNeighbours(UUID userId) {
                throw new AssertionError("Unexpected neighbour lookup");
            }

            @Override
            public boolean existsFollow(UUID followerId, UUID targetId) {
                throw new AssertionError("Unexpected cached follow lookup");
            }

            @Override
            public List<UUID> findBlockedBetween(UUID userId, Collection<UUID> candidates) {
                throw new AssertionError("Unexpected separate block lookup");
            }

            @Override
            public boolean isDirectChatEligible(UUID sender, UUID recipient) {
                return eligible.test(sender, recipient);
            }
        };
    }
}
