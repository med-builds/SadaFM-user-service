package com.sadafm.userservice.messaging.service;

import com.sadafm.userservice.messaging.config.ChatPilotConfiguration;
import com.sadafm.userservice.social.service.SocialRelationships;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Singleton;

import java.util.UUID;

/** A read-only preflight, not a room membership grant or authorization for a later send. */
@Singleton
@Requires(property = "messaging.pilot.enabled", value = "true")
public class ChatEligibilityService {
    private final ChatPilotConfiguration pilot;
    private final SocialRelationships graph;

    public ChatEligibilityService(ChatPilotConfiguration pilot, SocialRelationships graph) {
        this.pilot = pilot;
        this.graph = graph;
    }

    public boolean mayStartChat(UUID caller, UUID recipient) {
        return caller != null && recipient != null && !caller.equals(recipient)
                && pilot.getMembers().contains(caller) && pilot.getMembers().contains(recipient)
                && graph.isDirectChatEligible(caller, recipient);
    }
}
