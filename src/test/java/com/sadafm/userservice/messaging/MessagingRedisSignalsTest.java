package com.sadafm.userservice.messaging;

import com.sadafm.userservice.messaging.MessagingModels.MessagingNotice;
import com.sadafm.userservice.messaging.MessagingService.MessagingSync;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micronaut.serde.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MessagingRedisSignalsTest {
    private static final String METRIC = "sadafm.messaging.redis.hint.outcomes";

    @Test
    void typedSocketFramesPreserveOptionalFieldOmissionAndEmptyAcknowledgementBody() throws IOException {
        var mapper = ObjectMapper.getDefault();
        var requestId = UUID.randomUUID();
        var ack = new ChatWebSocket.AckFrame("ack", requestId, 200, Map.of(), null, null);
        var body = mapper.readValue(mapper.writeValueAsBytes(ack), Map.class);
        assertEquals(Map.of("type", "ack", "requestId", requestId.toString(), "status", 200, "body", Map.of()), body);

        var error = new ChatWebSocket.AckFrame("ack", requestId, 429, null, "5", null);
        var errorBody = mapper.readValue(mapper.writeValueAsBytes(error), Map.class);
        assertEquals(Map.of("type", "ack", "requestId", requestId.toString(), "status", 429, "retryAfter", "5"), errorBody);

        var revision = new ChatWebSocket.RevisionFrame("revision", 7, true, null, null);
        var revisionBody = mapper.readValue(mapper.writeValueAsBytes(revision), Map.class);
        assertEquals(Map.of("type", "revision", "revision", 7, "invalidateHistory", true), revisionBody);
    }

    @Test
    void partialRevisionDropIsMeasuredAndDoesNotAffectOtherTabsOrAccounts() {
        var metrics = new SimpleMeterRegistry();
        var signals = new MessagingRedisSignals(null, ObjectMapper.getDefault(), metrics);
        var user = UUID.randomUUID();
        var another = UUID.randomUUID();
        signals.receiveRevision(user + ":1");
        assertEquals(1, count(metrics, "revision", "fail_zero_subscriber"));

        var slow = new LimitedSubscriber<MessagingSync.LiveRevision>();
        signals.liveRevisions(user).subscribe(slow);
        var fast = new ArrayList<MessagingSync.LiveRevision>();
        var other = new ArrayList<MessagingSync.LiveRevision>();
        var fastTab = signals.liveRevisions(user).subscribe(fast::add);
        var otherTab = signals.liveRevisions(another).subscribe(other::add);
        signals.receiveRevision(user + ":2");
        signals.receiveRevision(another + ":7!");
        signals.receiveRevision(user + ":3!");
        assertEquals(List.of(new MessagingSync.LiveRevision(2, false, null)), slow.received);
        assertEquals(List.of(new MessagingSync.LiveRevision(2, false, null),
                new MessagingSync.LiveRevision(3, true, null)), fast);
        assertEquals(List.of(new MessagingSync.LiveRevision(7, true, null)), other);
        assertEquals(1, count(metrics, "revision", "backpressure"));
        slow.dispose();
        fastTab.dispose();
        otherTab.dispose();
    }

    @Test
    void routesScopedHintsOnlyToTheirAccountAndKeepsLegacyFrames() {
        var signals = new MessagingRedisSignals(null, ObjectMapper.getDefault(), new SimpleMeterRegistry());
        var user = UUID.randomUUID();
        var observer = UUID.randomUUID();
        var conversation = UUID.randomUUID();
        var received = new ArrayList<MessagingSync.LiveRevision>();
        var excluded = new ArrayList<MessagingSync.LiveRevision>();
        var subscriber = signals.liveRevisions(user).subscribe(received::add);
        var otherSubscriber = signals.liveRevisions(observer).subscribe(excluded::add);
        try {
            signals.receiveRevision(user + ":12:" + conversation);
            signals.receiveRevision(user + ":13!");
            signals.receiveRevision(user + ":14:" + conversation + "~");
            UUID messageId = UUID.randomUUID();
            signals.receiveRevision(user + ":15:" + messageId + "!");
            assertEquals(List.of(new MessagingSync.LiveRevision(12, false, conversation),
                    new MessagingSync.LiveRevision(13, true, null),
                    new MessagingSync.LiveRevision(14, false, null, conversation),
                    new MessagingSync.LiveRevision(15, true, null, null, messageId)), received);
            assertEquals(List.of(), excluded);
        } finally {
            subscriber.dispose();
            otherSubscriber.dispose();
        }
    }

    @Test
    void boundedRevisionBatchRoutesEachHintToTheCorrectAccount() {
        var signals = new MessagingRedisSignals(null, ObjectMapper.getDefault(), new SimpleMeterRegistry());
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        var conversation = UUID.randomUUID();
        var a = new ArrayList<MessagingSync.LiveRevision>();
        var b = new ArrayList<MessagingSync.LiveRevision>();
        var one = signals.liveRevisions(first).subscribe(a::add);
        var two = signals.liveRevisions(second).subscribe(b::add);
        try {
            signals.receiveRevision(first + ":1:" + conversation + "\n" + second + ":2!\ninvalid");
            assertEquals(List.of(new MessagingSync.LiveRevision(1, false, conversation)), a);
            assertEquals(List.of(new MessagingSync.LiveRevision(2, true, null)), b);
        } finally {
            one.dispose();
            two.dispose();
        }
    }

    @Test
    void lastDisconnectedTabIsRemovedAndAReconnectedAccountGetsOnlyNewHints() {
        var metrics = new SimpleMeterRegistry();
        var signals = new MessagingRedisSignals(null, ObjectMapper.getDefault(), metrics);
        var user = UUID.randomUUID();
        var observer = UUID.randomUUID();
        var unrelated = signals.liveRevisions(observer).subscribe();
        var tab = signals.liveRevisions(user).subscribe();
        tab.dispose();
        signals.receiveRevision(user + ":1");
        assertEquals(1, count(metrics, "revision", "fail_zero_subscriber"));
        var received = new ArrayList<MessagingSync.LiveRevision>();
        var reconnected = signals.liveRevisions(user).subscribe(received::add);
        try {
            signals.receiveRevision(user + ":2");
            assertEquals(List.of(new MessagingSync.LiveRevision(2, false, null)), received);
        } finally {
            reconnected.dispose();
            unrelated.dispose();
        }
    }

    @Test
    void noticesRemainEphemeralAndMeasureSlowSubscriberDropWithoutUserTags() throws IOException {
        var mapper = ObjectMapper.getDefault();
        var metrics = new SimpleMeterRegistry();
        var signals = new MessagingRedisSignals(null, mapper, metrics);
        var user = UUID.randomUUID();
        var slow = new LimitedSubscriber<MessagingNotice>();
        signals.liveEphemeral(user).ofType(MessagingRedisSignals.Notice.class)
                .map(MessagingRedisSignals.Notice::value).subscribe(slow);
        var notice = new MessagingNotice(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                MessagingNotice.Kind.MESSAGE, MessagingNotice.MediaType.TEXT, false, false);
        var payload = user + ":" + mapper.writeValueAsString(notice);
        signals.receiveNotice(payload);
        signals.receiveNotice(payload);
        assertEquals(1, slow.received.size());
        assertEquals(notice, slow.received.getFirst());
        assertEquals(1, count(metrics, "ephemeral", "backpressure"));
        assertEquals(List.of("kind", "result"), metrics.getMeters().getFirst().getId().getTags()
                .stream().map(tag -> tag.getKey()).toList());
        slow.dispose();
    }

    @Test
    void typingUsesOnlyRecipientSessionsAndDropsExpiredEvents() {
        var signals = new MessagingRedisSignals(null, ObjectMapper.getDefault(), new SimpleMeterRegistry());
        var recipient = UUID.randomUUID();
        var sender = UUID.randomUUID();
        var conversation = UUID.randomUUID();
        var first = new ArrayList<MessagingRedisSignals.Ephemeral>();
        var second = new ArrayList<MessagingRedisSignals.Ephemeral>();
        var excluded = new ArrayList<MessagingRedisSignals.Ephemeral>();
        var one = signals.liveEphemeral(recipient).subscribe(first::add);
        var two = signals.liveEphemeral(recipient).subscribe(second::add);
        var other = signals.liveEphemeral(sender).subscribe(excluded::add);
        try {
            var event = new MessagingRedisSignals.Typing(recipient, sender, conversation, Long.MAX_VALUE);
            signals.receiveTyping(event);
            signals.receiveTyping(new MessagingRedisSignals.Typing(recipient, sender, conversation, 0));
            assertEquals(List.of(event), first);
            assertEquals(List.of(event), second);
            assertEquals(List.of(), excluded);
            one.dispose();
            signals.receiveTyping(event);
            assertEquals(1, first.size());
            assertEquals(2, second.size());
        } finally {
            one.dispose();
            two.dispose();
            other.dispose();
        }
    }

    private static double count(SimpleMeterRegistry metrics, String kind, String result) {
        return metrics.get(METRIC).tags("kind", kind, "result", result).counter().count();
    }

    private static final class LimitedSubscriber<T> extends BaseSubscriber<T> {
        private final List<T> received = new ArrayList<>();
        @Override protected void hookOnSubscribe(Subscription subscription) { request(1); }
        @Override protected void hookOnNext(T value) { received.add(value); }
    }
}
