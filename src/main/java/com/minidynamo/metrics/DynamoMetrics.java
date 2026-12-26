package com.minidynamo.metrics;

import com.minidynamo.failure.HintStore;
import com.minidynamo.membership.MemberState;
import com.minidynamo.membership.MembershipTable;
import com.minidynamo.storage.StorageEngine;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Central Micrometer instrumentation for mini-dynamo: request latency histograms, replica RPC
 * timings, read-repair counters, hinted handoff queue/delivery metrics, anti-entropy sync stats,
 * gossip membership gauges, and storage key count.
 */
@Component
public class DynamoMetrics {

    private final MeterRegistry registry;
    private final ConcurrentHashMap<String, Timer> requestTimers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Timer> rpcTimers = new ConcurrentHashMap<>();

    private final Counter readRepairTriggered;
    private final Counter readRepairFailed;
    private final Counter hintsStored;
    private final Counter hintsDelivered;
    private final Counter antiEntropyRounds;
    private final Counter antiEntropyBucketsSynced;
    private final Counter antiEntropyKeysRepaired;

    @Autowired
    public DynamoMetrics(
            MeterRegistry registry,
            HintStore hints,
            MembershipTable membership,
            StorageEngine storage) {
        this(registry);
        Gauge.builder("minidynamo.hints.pending", hints, HintStore::size)
                .description("Currently queued undelivered hints on this node")
                .register(registry);
        Gauge.builder("minidynamo.gossip.alive_nodes", membership, m -> countState(m, MemberState.ALIVE))
                .description("Cluster members currently seen as ALIVE")
                .register(registry);
        Gauge.builder("minidynamo.gossip.suspect_nodes", membership, m -> countState(m, MemberState.SUSPECT))
                .description("Cluster members currently seen as SUSPECT")
                .register(registry);
        Gauge.builder("minidynamo.gossip.dead_nodes", membership, m -> countState(m, MemberState.DEAD))
                .description("Cluster members currently seen as DEAD")
                .register(registry);
        Gauge.builder("minidynamo.storage.keys", storage, StorageEngine::keyCount)
                .description("Estimated or exact key count stored locally")
                .register(registry);
    }

    private DynamoMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.readRepairTriggered = Counter.builder("minidynamo.read_repair.triggered")
                .description("Asynchronous read-repair writes initiated")
                .register(registry);
        this.readRepairFailed = Counter.builder("minidynamo.read_repair.failed")
                .description("Asynchronous read-repair writes that failed")
                .register(registry);
        this.hintsStored = Counter.builder("minidynamo.hints.stored")
                .description("Hints written to the local hint store")
                .register(registry);
        this.hintsDelivered = Counter.builder("minidynamo.hints.delivered")
                .description("Hints successfully delivered to recovered owners")
                .register(registry);
        this.antiEntropyRounds = Counter.builder("minidynamo.antientropy.rounds")
                .description("Merkle-tree anti-entropy peer sync rounds executed")
                .register(registry);
        this.antiEntropyBucketsSynced = Counter.builder("minidynamo.antientropy.buckets_synced")
                .description("Differing Merkle buckets exchanged during anti-entropy")
                .register(registry);
        this.antiEntropyKeysRepaired = Counter.builder("minidynamo.antientropy.keys_repaired")
                .description("Records pulled or pushed during anti-entropy reconciliation")
                .register(registry);
    }

    /** Lightweight standalone instance for unit tests that bypass Spring context. */
    public static DynamoMetrics noop() {
        return new DynamoMetrics(new SimpleMeterRegistry());
    }

    public void recordRequest(String op, String outcome, long durationNanos) {
        String key = op + "|" + outcome;
        Timer timer = requestTimers.computeIfAbsent(key, k -> Timer.builder("minidynamo.requests")
                .description("Client-facing KV request latency")
                .tag("op", op)
                .tag("outcome", outcome)
                .publishPercentiles(0.5, 0.95, 0.99)
                .publishPercentileHistogram()
                .minimumExpectedValue(Duration.ofNanos(100_000))
                .maximumExpectedValue(Duration.ofSeconds(10))
                .register(registry));
        timer.record(durationNanos, TimeUnit.NANOSECONDS);
    }

    public void recordReplicaRpc(String op, String outcome, long durationNanos) {
        String key = op + "|" + outcome;
        Timer timer = rpcTimers.computeIfAbsent(key, k -> Timer.builder("minidynamo.replica.rpc")
                .description("Internal peer-to-peer replica RPC latency")
                .tag("op", op)
                .tag("outcome", outcome)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry));
        timer.record(durationNanos, TimeUnit.NANOSECONDS);
    }

    public void incrementReadRepairTriggered() {
        readRepairTriggered.increment();
    }

    public void incrementReadRepairFailed() {
        readRepairFailed.increment();
    }

    public void incrementHintsStored() {
        hintsStored.increment();
    }

    public void incrementHintsDelivered() {
        hintsDelivered.increment();
    }

    public void recordAntiEntropyRound(int bucketsSynced, int keysRepaired) {
        antiEntropyRounds.increment();
        if (bucketsSynced > 0) {
            antiEntropyBucketsSynced.increment(bucketsSynced);
        }
        if (keysRepaired > 0) {
            antiEntropyKeysRepaired.increment(keysRepaired);
        }
    }

    public Map<String, Object> snapshotCounters() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("readRepairsTriggered", (long) readRepairTriggered.count());
        out.put("readRepairsFailed", (long) readRepairFailed.count());
        out.put("hintsStored", (long) hintsStored.count());
        out.put("hintsDelivered", (long) hintsDelivered.count());
        out.put("antiEntropyRounds", (long) antiEntropyRounds.count());
        out.put("antiEntropyBucketsSynced", (long) antiEntropyBucketsSynced.count());
        out.put("antiEntropyKeysRepaired", (long) antiEntropyKeysRepaired.count());
        return out;
    }

    private static double countState(MembershipTable table, MemberState state) {
        return table.snapshot().stream().filter(m -> m.state() == state).count();
    }
}
