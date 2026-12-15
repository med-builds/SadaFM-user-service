package com.sadafm.userservice.messaging;

import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.data.jdbc.runtime.JdbcOperations;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.transaction.SynchronousTransactionManager;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ChatEligibilityApiTest extends ApiTestBase {
    private static final String PATH = "/api/v1/users/me/chats/eligibility/";

    @Inject
    JdbcOperations jdbc;

    @Inject
    SynchronousTransactionManager<Connection> transactions;

    @Override
    public Map<String, String> getProperties() {
        var config = super.getProperties();
        config.put("messaging.pilot.enabled", "true");
        config.put("messaging.pilot.members", id("alice") + "," + id("bob"));
        return config;
    }

    @Test
    void preflightRequiresExistingAuthenticationAndProtectsDenialReasons() {
        register("alice");
        register("bob");
        register("outside");
        assertProblem(HttpStatus.UNAUTHORIZED, null, () -> http.exchange(HttpRequest.GET(PATH + id("bob"))));

        assertDecision("alice", "missing", false);
        assertDecision("alice", "outside", false);
        assertDecision("outside", "alice", false);
        assertDecision("alice", "alice", false);
        assertDecision("alice", "bob", false);
        follow("alice", "bob");
        assertDecision("alice", "bob", false);
        follow("bob", "alice");
        assertDecision("alice", "bob", true);
        assertDecision("bob", "alice", true);

        transactions.executeWrite(status -> jdbc.prepareStatement("UPDATE user_service.users SET status = 'SUSPENDED' WHERE id = ?", statement -> {
            statement.setObject(1, id("bob"));
            return statement.executeUpdate();
        }));
        assertDecision("alice", "bob", false);
        assertDecision("bob", "alice", false);
    }

    @Test
    void blocksOverrideMutualFollowInEitherDirectionEvenIfGraphEdgesAreStillPresent() {
        register("alice");
        register("bob");
        follow("alice", "bob");
        follow("bob", "alice");
        assertDecision("alice", "bob", true);

        // A DB fixture retains follow edges to exercise the block predicates themselves.
        transactions.executeWrite(status -> jdbc.prepareStatement("INSERT INTO user_service.blocks (blocker_id, blocked_id) VALUES (?, ?)", statement -> {
            statement.setObject(1, id("bob"));
            statement.setObject(2, id("alice"));
            return statement.executeUpdate();
        }));
        assertDecision("alice", "bob", false);
        assertDecision("bob", "alice", false);
    }

    private void assertDecision(String caller, String recipient, boolean expected) {
        var response = http.exchange(withDpop(HttpRequest.GET(PATH + id(recipient)), caller), MAP);
        assertEquals(HttpStatus.OK, response.status());
        assertEquals("private, no-store", response.getHeaders().get(HttpHeaders.CACHE_CONTROL));
        assertEquals(Map.of("eligible", expected), response.body());
    }
}
