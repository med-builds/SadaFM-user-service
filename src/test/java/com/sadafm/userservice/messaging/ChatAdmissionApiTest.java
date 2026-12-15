package com.sadafm.userservice.messaging;

import com.sadafm.userservice.support.ApiTestBase;
import io.micronaut.http.HttpHeaders;
import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.client.exceptions.HttpClientResponseException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChatAdmissionApiTest extends ApiTestBase {
    private static final String PATH = "/_sadafm/internal/chat-admission/authorize";
    private static final String HEADER = "X-Chat-Admission-Secret";
    private static final String TEST_SECRET = "test-only-chat-admission-secret-0000000000";

    @Override
    public Map<String, String> getProperties() {
        var config = super.getProperties();
        config.put("messaging.pilot.enabled", "true");
        config.put("messaging.pilot.members", id("alice") + "," + id("bob"));
        config.put("messaging.admission.enabled", "true");
        config.put("messaging.admission.secret", TEST_SECRET);
        return config;
    }

    @Test
    void onlyTheChatPeerCanReadANewDecision() {
        register("alice");
        register("bob");
        follow("alice", "bob");
        follow("bob", "alice");
        var pair = Map.of("sender", id("alice"), "recipient", id("bob"));
        assertUnauthorized(() -> http.exchange(HttpRequest.POST(PATH, pair)));
        assertUnauthorized(
                () -> http.exchange(HttpRequest.POST(PATH, pair).header(HEADER, "wrong")));
        assertUnauthorized(
                () -> http.exchange(withDpop(HttpRequest.POST(PATH, pair), "alice")));

        assertDecision("alice", "bob", true);
        block("bob", "alice");
        assertDecision("alice", "bob", false);
        assertDecision("bob", "alice", false);
        assertDecision("alice", "unknown", false);
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "SADAFM_MATRIX_TEST_PYTHON", matches = ".+")
    void matrixAdmissionUsesTheActualBackendDecision() throws Exception {
        register("alice");
        register("bob");
        follow("alice", "bob");
        follow("bob", "alice");
        var builder = new ProcessBuilder(System.getenv("SADAFM_MATRIX_TEST_PYTHON"),
                "docs/messaging/matrix-admission/verify.py").redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.environment().put("SADAFM_TEST_ALICE", id("alice").toString());
        builder.environment().put("SADAFM_TEST_BOB", id("bob").toString());
        builder.environment().put("SADAFM_TEST_POLICY_ORIGIN", "http://127.0.0.1:" + server.getPort());
        builder.environment().put("SADAFM_CHAT_ADMISSION_SECRET", TEST_SECRET);
        var process = builder.start();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor();
             var output = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
             var input = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8))) {
            try {
                assertEquals("AWAIT_BLOCK", pool.submit(output::readLine).get(45, TimeUnit.SECONDS));
                assertEquals(HttpStatus.NO_CONTENT, block("bob", "alice").status());
                input.write("BLOCK_COMMITTED\n");
                input.flush();
                assertEquals("PASS_REAL_MATRIX_ADMISSION", pool.submit(output::readLine).get(20, TimeUnit.SECONDS));
                assertTrue(process.waitFor(15, TimeUnit.SECONDS));
                assertEquals(0, process.exitValue());
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                }
            }
        }
    }

    private static void assertUnauthorized(Runnable send) {
        assertEquals(HttpStatus.UNAUTHORIZED, assertThrows(HttpClientResponseException.class, send::run).getStatus());
    }

    private void assertDecision(String sender, String recipient, boolean expected) {
        var request = HttpRequest.POST(PATH, Map.of("sender", id(sender), "recipient", id(recipient))).header(HEADER, TEST_SECRET);
        var response = http.exchange(request, MAP);
        assertEquals(HttpStatus.OK, response.status());
        assertEquals("private, no-store", response.getHeaders().get(HttpHeaders.CACHE_CONTROL));
        assertEquals(Map.of("eligible", expected), response.body());
    }
}
