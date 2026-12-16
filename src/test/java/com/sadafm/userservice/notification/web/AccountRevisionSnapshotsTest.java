package com.sadafm.userservice.notification.web;

import com.sadafm.userservice.shared.realtime.UserStreamRefresh;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AccountRevisionSnapshotsTest {
    @Test
    void tabsShareOneDurableReadPerTickAndDisconnectStopsTheAccountTimer() {
        var ticks = Sinks.many().multicast().<Long>directBestEffort();
        var snapshots = new AccountRevisionSnapshots(Schedulers.immediate(),
                () -> Flux.just(0L).concatWith(ticks.asFlux()));
        var source = new TestSource();
        var first = UUID.randomUUID();
        var second = UUID.randomUUID();
        source.values.put(first, 8L);
        source.values.put(second, 20L);
        var a = new ArrayList<Long>();
        var b = new ArrayList<Long>();
        var other = new ArrayList<Long>();
        var firstTab = snapshots.revisions(source, first).subscribe(a::add);
        var secondTab = snapshots.revisions(source, first).subscribe(b::add);
        var otherTab = snapshots.revisions(source, second).subscribe(other::add);
        assertEquals(Map.of(first, 1, second, 1), source.calls);
        assertEquals(List.of(8L), a);
        assertEquals(List.of(8L), b);
        assertEquals(List.of(20L), other);

        source.values.put(first, 9L);
        ticks.tryEmitNext(1L);
        assertEquals(Map.of(first, 2, second, 2), source.calls);
        assertEquals(List.of(8L, 9L), a);
        assertEquals(a, b);
        assertEquals(List.of(20L), other);

        firstTab.dispose();
        secondTab.dispose();
        ticks.tryEmitNext(2L);
        assertEquals(Map.of(first, 2, second, 3), source.calls);
        var recovered = new ArrayList<Long>();
        source.values.put(first, 10L);
        var reconnected = snapshots.revisions(source, first).subscribe(recovered::add);
        assertEquals(List.of(10L), recovered);
        assertEquals(Map.of(first, 3, second, 3), source.calls);
        reconnected.dispose();
        otherTab.dispose();
    }

    @Test
    void transientDurableReadFailureDoesNotEndRecovery() {
        var ticks = Sinks.many().multicast().<Long>directBestEffort();
        var snapshots = new AccountRevisionSnapshots(Schedulers.immediate(), ticks::asFlux);
        var source = new TestSource();
        var account = UUID.randomUUID();
        var read = new ArrayList<Long>();
        var subscription = snapshots.revisions(source, account).subscribe(read::add);
        ticks.tryEmitNext(0L);
        assertEquals(List.of(), read);
        source.values.put(account, 4L);
        ticks.tryEmitNext(1L);
        assertEquals(List.of(4L), read);
        subscription.dispose();
    }

    private static final class TestSource implements UserStreamRefresh {
        private final ConcurrentHashMap<UUID, Long> values = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<UUID, Integer> calls = new ConcurrentHashMap<>();

        @Override public String eventName() { return "test.refresh"; }
        @Override public long revision(UUID userId) {
            calls.merge(userId, 1, Integer::sum);
            Long value = values.get(userId);
            if (value == null) throw new IllegalStateException("test durable read failed");
            return value;
        }
        @Override public Flux<LiveRevision> liveRevisions(UUID userId) { return Flux.empty(); }
    }
}
