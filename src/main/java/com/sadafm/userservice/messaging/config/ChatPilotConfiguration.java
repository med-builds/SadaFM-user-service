package com.sadafm.userservice.messaging.config;

import io.micronaut.context.annotation.ConfigurationProperties;

import java.util.Set;
import java.util.UUID;

/** Limits the eligibility check to explicitly enrolled pilot accounts. */
@ConfigurationProperties("messaging.pilot")
public class ChatPilotConfiguration {

    private Set<UUID> members = Set.of();

    public Set<UUID> getMembers() {
        return members;
    }

    public void setMembers(Set<UUID> members) {
        this.members = Set.copyOf(members);
    }
}
