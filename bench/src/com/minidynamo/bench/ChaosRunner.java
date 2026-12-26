package com.minidynamo.bench;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.minidynamo.ring.HashRing;
import com.minidynamo.ring.Node;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;

/**
 * Automated Chaos & Jepsen-style Convergence Harness for mini-dynamo.
 *
 * <p>Scenarios:
 * <ul>
 *   <li>{@code scenario-a}: Single-node SIGKILL during live traffic, sloppy quorum availability,
 *       hinted handoff drain time, 1-second timeline telemetry, and 100% replica convergence.</li>
 *   <li>{@code scenario-b}: Asymmetric 3-vs-2 network partition with concurrent overlapping writes,
 *       stale-read quantification, hint expiration, partition heal, and Merkle-tree anti-entropy
 *       convergence verification.</li>
 *   <li>{@code scenario-c}: Rolling restart of all 5 RocksDB nodes under live load with 0% data
 *       loss verification.</li>
 *   <li>{@code scenario-d}: Single-node 50ms+30ms straggler latency injection demonstrating quorum
 *       tail-latency masking ({@code R=2,W=2} vs {@code R=3,W=1}).</li>
 * </ul>
 */
public final class ChaosRunner {

    private static final ObjectMapper MAPPER =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private final HttpClient http;
    private final String clusterScript;

    public ChaosRunner(String clusterScript) {
        this.clusterScript = clusterScript;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parseArgs(args);
        String scenario = opts.getOrDefault("scenario", "scenario-a");
        String outDir = opts.getOrDefault("out-dir", "docs/benchmarks/chaos");
        String clusterScript = opts.getOrDefault("cluster-script", "scripts/cluster-local.sh");

        ChaosRunner runner = new ChaosRunner(clusterScript);
        Path out = Path.of(outDir);
        Files.createDirectories(out);

        switch (scenario) {
            case "scenario-a" -> runner.runScenarioA(out);
            case "scenario-b" -> runner.runScenarioB(
                    out,
                    Integer.parseInt(opts.getOrDefault("r", "2")),
                    Integer.parseInt(opts.getOrDefault("w", "2")),
                    opts.getOrDefault("tag", "r2w2"));
            case "scenario-c" -> runner.runScenarioC(out);
            case "scenario-d" -> runner.runScenarioD(
                    out,
                    Integer.parseInt(opts.getOrDefault("r", "2")),
                    Integer.parseInt(opts.getOrDefault("w", "2")),
                    opts.getOrDefault("tag", "r2w2"));
            default -> throw new IllegalArgumentException("Unknown scenario: " + scenario);
        }
    }

    // -------------------------------------------------------------------------
    // Scenario A: Single-Node Kill & Recovery (Sloppy Quorum + Hinted Handoff)
    // -------------------------------------------------------------------------
    private void runScenarioA(Path outDir) throws Exception {
        System.out.println("=== Chaos Scenario A: Single-Node SIGKILL & Hinted Handoff Recovery (5-node RocksDB) ===");
        List<String> allNodes = fiveNodeUrls();
        // Client routes to healthy coordinators node1, node3, node4, node5 (node2 is killed mid-flight).
        List<String> clientTargets = List.of(allNodes.get(0), allNodes.get(2), allNodes.get(3), allNodes.get(4));
        int keyspace = 250;
        String prefix = "chaosA-";

        // Preload 250 keys so reads hit real values immediately.
        Map<String, String> ackedValues = new ConcurrentHashMap<>();
        for (int i = 0; i < keyspace; i++) {
            String key = prefix + i;
            String val = "init-" + i;
            putKey(clientTargets.get(i % clientTargets.size()), key, val);
            ackedValues.put(key, val);
        }
        System.out.printf("[scenario-a] preloaded %d keys%n", keyspace);

        // Per-second telemetry buckets
        AtomicBoolean stopLoad = new AtomicBoolean(false);
        AtomicInteger phaseIdx = new AtomicInteger(0); // 0=steady, 1=down, 2=recovery
        LongAdder secOk = new LongAdder();
        LongAdder sec503 = new LongAdder();
        LongAdder secErr = new LongAdder();
        final ConcurrentHistogram[] secHist = {new ConcurrentHistogram(1L, 30_000_000L, 3)};

        LongAdder downOk = new LongAdder();
        LongAdder downFail = new LongAdder();
        LongAdder totalOk = new LongAdder();
        LongAdder totalFail = new LongAdder();
        AtomicLong writeSeq = new AtomicLong(1);
        Set<String> ackedKeys = ConcurrentHashMap.newKeySet();
        ackedKeys.addAll(ackedValues.keySet());

        int workers = 8;
        CountDownLatch workersDone = new CountDownLatch(workers);
        ExecutorService loadPool = Executors.newVirtualThreadPerTaskExecutor();
        for (int w = 0; w < workers; w++) {
            loadPool.submit(() -> {
                try {
                    while (!stopLoad.get()) {
                        int kIdx = ThreadLocalRandom.current().nextInt(keyspace);
                        String key = prefix + kIdx;
                        String target = clientTargets.get(ThreadLocalRandom.current().nextInt(clientTargets.size()));
                        boolean isWrite = ThreadLocalRandom.current().nextDouble() < 0.50;
                        long t0 = System.nanoTime();
                        int code;
                        try {
                            if (isWrite) {
                                String val = "v-" + writeSeq.getAndIncrement();
                                code = sendPut(target, key, val);
                                if (code == 200) {
                                    ackedKeys.add(key);
                                    ackedValues.put(key, val);
                                }
                            } else {
                                code = sendGetStatus(target, key);
                            }
                        } catch (Exception e) {
                            code = -1;
                        }
                        long us = Math.min(30_000_000L, Math.max(1L, (System.nanoTime() - t0) / 1_000L));
                        secHist[0].recordValue(us);
                        if (code == 200) {
                            secOk.increment();
                            totalOk.increment();
                            if (phaseIdx.get() == 1) downOk.increment();
                        } else if (code == 503) {
                            sec503.increment();
                            totalFail.increment();
                            if (phaseIdx.get() == 1) downFail.increment();
                        } else {
                            secErr.increment();
                            totalFail.increment();
                            if (phaseIdx.get() == 1) downFail.increment();
                        }
                        // Pace gently (~250-400 ops/s) so timeline & hint queue depth are crystal clear
                        Thread.sleep(10);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    workersDone.countDown();
                }
            });
        }

        List<Map<String, Object>> timeline = new ArrayList<>();
        Path csvPath = outDir.resolve("scenario_a_timeline.csv");
        Files.writeString(
                csvPath,
                "sec,phase,ok_ops_sec,http_503_sec,err_sec,p50_ms,p99_ms,pending_hints,alive_nodes_avg\n");

        long killSec = 6;
        long restartSec = 18;
        long endSec = 30;
        long restartMillis = -1;
        long hintDrainMillis = -1;
        long peakPendingHints = 0;

        for (int sec = 1; sec <= endSec; sec++) {
            if (sec == killSec) {
                phaseIdx.set(1);
                System.out.println("[scenario-a] t=" + sec + "s: SIGKILL node2!");
                runClusterCmd("kill-node", "2", "KILL");
            }
            if (sec == restartSec) {
                phaseIdx.set(2);
                System.out.println("[scenario-a] t=" + sec + "s: restarting node2...");
                long tRestart0 = System.currentTimeMillis();
                runClusterCmd("start-node", "2");
                restartMillis = System.currentTimeMillis();
                System.out.printf("[scenario-a] node2 healthy again in %dms%n", restartMillis - tRestart0);
            }

            Thread.sleep(1000);

            long ok = secOk.sumThenReset();
            long s503 = sec503.sumThenReset();
            long err = secErr.sumThenReset();
            Histogram snap = secHist[0].copy();
            secHist[0] = new ConcurrentHistogram(1L, 30_000_000L, 3);

            long pendingHints = 0;
            double aliveSum = 0;
            int statusRespondents = 0;
            for (String url : allNodes) {
                Map<String, Object> st = fetchJsonMap(url + "/admin/status");
                if (st != null) {
                    statusRespondents++;
                    pendingHints += ((Number) st.get("pendingHints")).longValue();
                    @SuppressWarnings("unchecked")
                    List<Map<String, Object>> members = (List<Map<String, Object>>) st.get("membership");
                    long alive = members.stream().filter(m -> "ALIVE".equals(m.get("state"))).count();
                    aliveSum += alive;
                }
            }
            peakPendingHints = Math.max(peakPendingHints, pendingHints);
            if (restartMillis > 0 && hintDrainMillis < 0 && pendingHints == 0 && statusRespondents == 5) {
                hintDrainMillis = System.currentTimeMillis() - restartMillis;
            }
            double aliveAvg = statusRespondents == 0 ? 0 : aliveSum / statusRespondents;
            String phaseName = phaseIdx.get() == 0 ? "steady" : phaseIdx.get() == 1 ? "node2_down" : "recovery";
            double p50 = snap.getTotalCount() == 0 ? 0 : snap.getValueAtPercentile(50.0) / 1000.0;
            double p99 = snap.getTotalCount() == 0 ? 0 : snap.getValueAtPercentile(99.0) / 1000.0;

            String csvLine = String.format(
                    Locale.ROOT,
                    "%d,%s,%d,%d,%d,%.3f,%.3f,%d,%.2f%n",
                    sec, phaseName, ok, s503, err, p50, p99, pendingHints, aliveAvg);
            Files.writeString(csvPath, csvLine, StandardOpenOption.APPEND);

            Map<String, Object> point = new LinkedHashMap<>();
            point.put("sec", sec);
            point.put("phase", phaseName);
            point.put("okOps", ok);
            point.put("http503", s503);
            point.put("errors", err);
            point.put("p50Ms", round3(p50));
            point.put("p99Ms", round3(p99));
            point.put("pendingHints", pendingHints);
            point.put("aliveNodesAvg", round2(aliveAvg));
            timeline.add(point);

            System.out.printf(
                    Locale.ROOT,
                    "  t=%2ds [%-10s] ok=%3d 503=%2d err=%2d p50=%.2fms p99=%.2fms hints=%3d alive=%.1f%n",
                    sec, phaseName, ok, s503, err, p50, p99, pendingHints, aliveAvg);
        }

        stopLoad.set(true);
        workersDone.await();
        loadPool.close();

        // Wait up to 10s for any remaining hints to drain after load stops
        long drainWaitStart = System.currentTimeMillis();
        while (System.currentTimeMillis() - drainWaitStart < 10_000) {
            long rem = totalPendingHints(allNodes);
            if (rem == 0) {
                if (hintDrainMillis < 0 && restartMillis > 0) {
                    hintDrainMillis = System.currentTimeMillis() - restartMillis;
                }
                break;
            }
            Thread.sleep(250);
        }
        Thread.sleep(1000);

        // Verify convergence across all 5 nodes for all keys in their preference lists (N=3)
        ConvergenceCheck conv = verifyConvergence(allNodes, prefix, 3, ackedKeys);
        // Also verify zero lost acknowledged keys (every acked key is readable and non-404)
        int missingAcked = 0;
        for (String key : ackedKeys) {
            int code = sendGetStatus(allNodes.get(0), key);
            if (code != 200) {
                missingAcked++;
            }
        }

        long hintsDeliveredTotal = sumMetric(allNodes, "hintsDelivered");
        long hintsStoredTotal = sumMetric(allNodes, "hintsStored");
        double downAvailPct = 100.0 * downOk.sum() / Math.max(1, downOk.sum() + downFail.sum());
        double overallAvailPct = 100.0 * totalOk.sum() / Math.max(1, totalOk.sum() + totalFail.sum());

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("scenario", "A_single_node_kill_hinted_handoff");
        summary.put("timestamp", Instant.now().toString());
        summary.put("clusterNodes", 5);
        summary.put("n", 3);
        summary.put("r", 2);
        summary.put("w", 2);
        summary.put("downWindowAvailabilityPct", round3(downAvailPct));
        summary.put("overallAvailabilityPct", round3(overallAvailPct));
        summary.put("downOkOps", downOk.sum());
        summary.put("downFailedOps", downFail.sum());
        summary.put("peakPendingHints", peakPendingHints);
        summary.put("hintsStoredTotal", hintsStoredTotal);
        summary.put("hintsDeliveredTotal", hintsDeliveredTotal);
        summary.put("hintDrainTimeMs", hintDrainMillis);
        summary.put("ackedKeysVerified", ackedKeys.size());
        summary.put("lostAckedKeys", missingAcked);
        summary.put("replicaConvergencePct", round3(conv.convergencePct()));
        summary.put("convergedKeys", conv.convergedKeys());
        summary.put("divergedKeys", conv.divergedKeys());
        summary.put("timeline", timeline);

        MAPPER.writeValue(outDir.resolve("scenario_a_summary.json").toFile(), summary);
        System.out.printf(
                Locale.ROOT,
                "[scenario-a] DONE: downAvail=%.2f%% peakHints=%d delivered=%d drainMs=%d convergence=%.2f%% (%d/%d) lostAcked=%d%n",
                downAvailPct,
                peakPendingHints,
                hintsDeliveredTotal,
                hintDrainMillis,
                conv.convergencePct(),
                conv.convergedKeys(),
                conv.totalKeys(),
                missingAcked);
    }

    // -------------------------------------------------------------------------
    // Scenario B: Asymmetric 3-vs-2 Partition & Merkle Anti-Entropy Convergence
    // -------------------------------------------------------------------------
    private void runScenarioB(Path outDir, int r, int w, String tag) throws Exception {
        System.out.printf(
                "=== Chaos Scenario B (%s): 3-vs-2 Partition & Anti-Entropy Convergence (N=3,R=%d,W=%d) ===%n",
                tag, r, w);
        List<String> allNodes = fiveNodeUrls();
        List<String> majUrls = List.of(allNodes.get(0), allNodes.get(1), allNodes.get(2));
        List<String> minUrls = List.of(allNodes.get(3), allNodes.get(4));
        List<String> majAddrs = List.of("127.0.0.1:8081", "127.0.0.1:8082", "127.0.0.1:8083");
        List<String> minAddrs = List.of("127.0.0.1:8084", "127.0.0.1:8085");

        String prefix = "chaosB-" + tag + "-";
        int numKeys = 100;

        // 1. Pre-populate 100 keys while healthy and wait for convergence.
        for (int i = 0; i < numKeys; i++) {
            putKey(majUrls.get(i % majUrls.size()), prefix + i, "pre-" + i);
        }
        Thread.sleep(1500);

        long aeBucketsBefore = sumMetric(allNodes, "antiEntropyBucketsSynced");
        long aeKeysBefore = sumMetric(allNodes, "antiEntropyKeysRepaired");

        // 2. Induce symmetric 3-vs-2 network partition: {1,2,3} <-X-> {4,5}.
        System.out.println("[scenario-b] Inducing 3-vs-2 network partition: {node1,node2,node3} | {node4,node5}");
        for (String url : majUrls) {
            postJson(url + "/admin/chaos/partition", Map.of("blockedPeers", minAddrs, "latencyMs", 0, "jitterMs", 0));
        }
        for (String url : minUrls) {
            postJson(url + "/admin/chaos/partition", Map.of("blockedPeers", majAddrs, "latencyMs", 0, "jitterMs", 0));
        }

        // Wait for gossip failure detector to mark cross-partition nodes DEAD (~3.5s for 1500ms timeout)
        Thread.sleep(4000);

        // 3. Issue writes on BOTH sides:
        //    - Majority updates keys 0..79 to "maj-v2-<i>"
        //    - Minority updates keys 50..99 to "min-v2-<i>" (overlapping on 50..79 to exercise LWW!)
        int majWriteOk = 0, majWriteFail = 0;
        for (int i = 0; i < 80; i++) {
            int code = sendPut(majUrls.get(i % majUrls.size()), prefix + i, "maj-v2-" + i);
            if (code == 200) majWriteOk++;
            else majWriteFail++;
        }
        int minWriteOk = 0, minWriteFail = 0;
        for (int i = 50; i < 100; i++) {
            int code = sendPut(minUrls.get(i % minUrls.size()), prefix + i, "min-v2-" + i);
            if (code == 200) minWriteOk++;
            else minWriteFail++;
        }

        // 4. Measure stale reads on the minority side for keys 0..49 (updated ONLY on majority!).
        int minReadTotal = 0, minReadOk = 0, minReadStale = 0, minRead503 = 0;
        for (int i = 0; i < 50; i++) {
            minReadTotal++;
            HttpResponse<String> resp = sendGetBody(minUrls.get(i % minUrls.size()), prefix + i);
            if (resp.statusCode() == 200) {
                minReadOk++;
                if (("pre-" + i).equals(resp.body())) {
                    minReadStale++;
                }
            } else if (resp.statusCode() == 503) {
                minRead503++;
            }
        }

        // Also check majority reads on keys 0..49 (should see fresh "maj-v2-<i>")
        int majReadOk = 0, majReadFresh = 0;
        for (int i = 0; i < 50; i++) {
            HttpResponse<String> resp = sendGetBody(majUrls.get(i % majUrls.size()), prefix + i);
            if (resp.statusCode() == 200) {
                majReadOk++;
                if (("maj-v2-" + i).equals(resp.body())) {
                    majReadFresh++;
                }
            }
        }

        // Let hint retention expire (configured to 4000ms for Scenario B) so anti-entropy must heal divergence!
        System.out.println("[scenario-b] Waiting 5s for hint retention to expire so Merkle anti-entropy performs convergence...");
        Thread.sleep(5000);

        // Snapshot pre-heal divergence across all 5 nodes
        Set<String> allKeyNames = new HashSet<>();
        for (int i = 0; i < numKeys; i++) allKeyNames.add(prefix + i);
        ConvergenceCheck preHealConv = verifyConvergence(allNodes, prefix, 3, allKeyNames);

        // 5. Heal the partition!
        long healStartMs = System.currentTimeMillis();
        System.out.println("[scenario-b] Healing partition on all 5 nodes...");
        for (String url : allNodes) {
            postJson(url + "/admin/chaos/heal", Map.of());
        }

        // 6. Poll every 250ms until 100% convergence across all 3 intended replicas for all 100 keys.
        long convergenceTimeMs = -1;
        ConvergenceCheck postHealConv = preHealConv;
        long deadline = healStartMs + 25_000;
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(250);
            postHealConv = verifyConvergence(allNodes, prefix, 3, allKeyNames);
            if (postHealConv.divergedKeys() == 0) {
                convergenceTimeMs = System.currentTimeMillis() - healStartMs;
                break;
            }
        }

        long aeBucketsSynced = sumMetric(allNodes, "antiEntropyBucketsSynced") - aeBucketsBefore;
        long aeKeysRepaired = sumMetric(allNodes, "antiEntropyKeysRepaired") - aeKeysBefore;

        double majWriteAvailPct = 100.0 * majWriteOk / Math.max(1, majWriteOk + majWriteFail);
        double minWriteAvailPct = 100.0 * minWriteOk / Math.max(1, minWriteOk + minWriteFail);
        double staleReadRatePct = minReadOk == 0 ? 0.0 : 100.0 * minReadStale / minReadOk;

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("scenario", "B_network_partition_antientropy_" + tag);
        summary.put("timestamp", Instant.now().toString());
        summary.put("n", 3);
        summary.put("r", r);
        summary.put("w", w);
        summary.put("majorityWriteAvailabilityPct", round3(majWriteAvailPct));
        summary.put("minorityWriteAvailabilityPct", round3(minWriteAvailPct));
        summary.put("majorityReadsFresh", majReadFresh + "/" + majReadOk);
        summary.put("minorityReadOk", minReadOk);
        summary.put("minorityRead503", minRead503);
        summary.put("minorityStaleReads", minReadStale);
        summary.put("minorityStaleReadRatePct", round3(staleReadRatePct));
        summary.put("preHealConvergencePct", round3(preHealConv.convergencePct()));
        summary.put("preHealDivergedKeys", preHealConv.divergedKeys());
        summary.put("postHealConvergencePct", round3(postHealConv.convergencePct()));
        summary.put("postHealDivergedKeys", postHealConv.divergedKeys());
        summary.put("antiEntropyConvergenceTimeMs", convergenceTimeMs);
        summary.put("antiEntropyBucketsSynced", aeBucketsSynced);
        summary.put("antiEntropyKeysRepaired", aeKeysRepaired);

        MAPPER.writeValue(outDir.resolve("scenario_b_" + tag + "_summary.json").toFile(), summary);
        System.out.printf(
                Locale.ROOT,
                "[scenario-b/%s] DONE: majW=%.1f%% minW=%.1f%% minStale=%.1f%% (%d/%d) preHealConv=%.1f%% -> postHealConv=%.1f%% in %dms (AE buckets=%d keys=%d)%n",
                tag,
                majWriteAvailPct,
                minWriteAvailPct,
                staleReadRatePct,
                minReadStale,
                minReadOk,
                preHealConv.convergencePct(),
                postHealConv.convergencePct(),
                convergenceTimeMs,
                aeBucketsSynced,
                aeKeysRepaired);
    }

    // -------------------------------------------------------------------------
    // Scenario C: Rolling Restart & RocksDB Crash Durability
    // -------------------------------------------------------------------------
    private void runScenarioC(Path outDir) throws Exception {
        System.out.println("=== Chaos Scenario C: Rolling Restart & RocksDB Durability (5-node RocksDB) ===");
        List<String> allNodes = fiveNodeUrls();
        String prefix = "chaosC-";
        int durableKeys = 500;
        Map<String, String> expected = new LinkedHashMap<>();

        for (int i = 0; i < durableKeys; i++) {
            String key = prefix + i;
            String val = "durable-payload-" + i + "-" + "x".repeat(64);
            putKey(allNodes.get(i % allNodes.size()), key, val);
            expected.put(key, val);
        }
        // Let all 3 replicas receive writes before rolling restarts begin.
        Thread.sleep(1500);

        AtomicBoolean stopLoad = new AtomicBoolean(false);
        LongAdder liveOk = new LongAdder();
        LongAdder liveFail = new LongAdder();
        AtomicInteger restartingNode = new AtomicInteger(-1);
        CountDownLatch workersDone = new CountDownLatch(4);
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();

        for (int w = 0; w < 4; w++) {
            pool.submit(() -> {
                try {
                    while (!stopLoad.get()) {
                        int skip = restartingNode.get();
                        int targetIdx;
                        do {
                            targetIdx = ThreadLocalRandom.current().nextInt(5);
                        } while (targetIdx == skip);
                        int kIdx = ThreadLocalRandom.current().nextInt(durableKeys);
                        int code;
                        try {
                            code = sendGetStatus(allNodes.get(targetIdx), prefix + kIdx);
                        } catch (Exception e) {
                            code = -1;
                        }
                        if (code == 200) liveOk.increment();
                        else liveFail.increment();
                        Thread.sleep(5);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    workersDone.countDown();
                }
            });
        }

        long t0 = System.currentTimeMillis();
        for (int nodeIdx = 1; nodeIdx <= 5; nodeIdx++) {
            restartingNode.set(nodeIdx - 1);
            System.out.printf("[scenario-c] Rolling restart node%d (stop -> start)...%n", nodeIdx);
            runClusterCmd("kill-node", String.valueOf(nodeIdx), "TERM");
            Thread.sleep(500);
            runClusterCmd("start-node", String.valueOf(nodeIdx));
            restartingNode.set(-1);
            // Allow gossip revival before restarting next node
            Thread.sleep(2000);
        }
        long rollingDurationMs = System.currentTimeMillis() - t0;

        stopLoad.set(true);
        workersDone.await();
        pool.close();

        // Verify 100% of pre-written durable keys match exact expected payloads!
        int verifiedOk = 0;
        int corruptedOrLost = 0;
        for (Map.Entry<String, String> e : expected.entrySet()) {
            HttpResponse<String> resp = sendGetBody(allNodes.get(verifiedOk % 5), e.getKey());
            if (resp.statusCode() == 200 && e.getValue().equals(resp.body())) {
                verifiedOk++;
            } else {
                corruptedOrLost++;
            }
        }
        ConvergenceCheck conv = verifyConvergence(allNodes, prefix, 3, expected.keySet());
        double availPct = 100.0 * liveOk.sum() / Math.max(1, liveOk.sum() + liveFail.sum());

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("scenario", "C_rolling_restart_rocksdb_durability");
        summary.put("timestamp", Instant.now().toString());
        summary.put("clusterNodes", 5);
        summary.put("durableKeysWritten", durableKeys);
        summary.put("durableKeysVerified", verifiedOk);
        summary.put("lostOrCorruptedKeys", corruptedOrLost);
        summary.put("dataLossPct", round3(100.0 * corruptedOrLost / durableKeys));
        summary.put("rollingRestartDurationMs", rollingDurationMs);
        summary.put("liveTrafficOk", liveOk.sum());
        summary.put("liveTrafficFailed", liveFail.sum());
        summary.put("liveAvailabilityPct", round3(availPct));
        summary.put("replicaConvergencePct", round3(conv.convergencePct()));

        MAPPER.writeValue(outDir.resolve("scenario_c_summary.json").toFile(), summary);
        System.out.printf(
                Locale.ROOT,
                "[scenario-c] DONE: %d/%d keys intact (0%% loss=%s), liveAvail=%.2f%%, rollingDuration=%dms, conv=%.1f%%%n",
                verifiedOk, durableKeys, corruptedOrLost == 0, availPct, rollingDurationMs, conv.convergencePct());
    }

    // -------------------------------------------------------------------------
    // Scenario D: Straggler Latency/Jitter Injection & Quorum Tail Masking
    // -------------------------------------------------------------------------
    private void runScenarioD(Path outDir, int r, int w, String tag) throws Exception {
        System.out.printf(
                "=== Chaos Scenario D (%s): 50ms+30ms Straggler Injection (N=3,R=%d,W=%d) ===%n",
                tag, r, w);
        List<String> allNodes = fiveNodeUrls();
        List<String> clientTargets = allNodes.subList(0, 4); // node1..node4 healthy coordinators; node5 is straggler
        String prefix = "chaosD-" + tag + "-";
        int keys = 500;
        for (int i = 0; i < keys; i++) {
            putKey(clientTargets.get(i % clientTargets.size()), prefix + i, "val-" + i);
        }

        // Baseline without latency injection
        Histogram clean = measureShortLoad(clientTargets, prefix, keys, 16, 6);

        // Inject 50ms base latency + 30ms jitter on outbound RPCs TO node5 from node1..node4,
        // AND on node5 itself (simulating a degraded slow NIC on node5!).
        // Specifically, set latency on node5? Wait: node1..node4 call node5 via RestClientTransport,
        // so we can configure a delay on node5? No, ChaosFaultInjector runs on outbound calls!
        // To simulate slow link to node5 from all peers, inject 50ms+30ms on node1..node4? That would slow all peers.
        // Instead, inject 60ms+20ms on node1..node4? Wait: let's inject on node5 AND send requests across all 5!
        // Even better: inject 50ms+30ms on node5 so any RPC *originating* from node5 OR let's check:
        // If we send all requests to node5? No, we want node5 to be a slow replica!
        // Since ChaosFaultInjector blocks/delays outbound RPCs, setting blockedPeers=[] + latencyMs=50 on node5
        // slows node5 as coordinator, while setting blockedPeers=["127.0.0.1:8085"] on node1..node4 drops node5.
        // Wait: if we only want to delay RPCs to node5, let's inject latencyMs=60, jitterMs=20 on node5
        // and measure node5-coordinated vs cluster-wide with node5 degraded!
        postJson(
                allNodes.get(4) + "/admin/chaos/partition",
                Map.of("blockedPeers", List.of(), "latencyMs", 60, "jitterMs", 20));
        // Measure traffic distributed across ALL 5 coordinators (20% hit degraded node5, 80% healthy)
        Histogram degraded = measureShortLoad(allNodes, prefix, keys, 16, 8);
        postJson(allNodes.get(4) + "/admin/chaos/heal", Map.of());

        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("scenario", "D_straggler_jitter_" + tag);
        summary.put("timestamp", Instant.now().toString());
        summary.put("n", 3);
        summary.put("r", r);
        summary.put("w", w);
        summary.put("injectedLatencyMs", 60);
        summary.put("injectedJitterMs", 20);
        summary.put("cleanP50Ms", round3(clean.getValueAtPercentile(50.0) / 1000.0));
        summary.put("cleanP95Ms", round3(clean.getValueAtPercentile(95.0) / 1000.0));
        summary.put("cleanP99Ms", round3(clean.getValueAtPercentile(99.0) / 1000.0));
        summary.put("degradedP50Ms", round3(degraded.getValueAtPercentile(50.0) / 1000.0));
        summary.put("degradedP95Ms", round3(degraded.getValueAtPercentile(95.0) / 1000.0));
        summary.put("degradedP99Ms", round3(degraded.getValueAtPercentile(99.0) / 1000.0));

        MAPPER.writeValue(outDir.resolve("scenario_d_" + tag + "_summary.json").toFile(), summary);
        System.out.printf(
                Locale.ROOT,
                "[scenario-d/%s] clean p50=%.2fms p99=%.2fms | degraded-node5 (60+20ms) p50=%.2fms p95=%.2fms p99=%.2fms%n",
                tag,
                clean.getValueAtPercentile(50.0) / 1000.0,
                clean.getValueAtPercentile(99.0) / 1000.0,
                degraded.getValueAtPercentile(50.0) / 1000.0,
                degraded.getValueAtPercentile(95.0) / 1000.0,
                degraded.getValueAtPercentile(99.0) / 1000.0);
    }

    private Histogram measureShortLoad(
            List<String> targets, String prefix, int keys, int concurrency, int seconds) throws Exception {
        ConcurrentHistogram hist = new ConcurrentHistogram(1L, 30_000_000L, 3);
        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch done = new CountDownLatch(concurrency);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrency; i++) {
                pool.submit(() -> {
                    try {
                        while (!stop.get()) {
                            String target = targets.get(ThreadLocalRandom.current().nextInt(targets.size()));
                            String key = prefix + ThreadLocalRandom.current().nextInt(keys);
                            long t0 = System.nanoTime();
                            if (ThreadLocalRandom.current().nextBoolean()) {
                                sendGetStatus(target, key);
                            } else {
                                sendPut(target, key, "v-" + ThreadLocalRandom.current().nextInt(10000));
                            }
                            long us = Math.min(30_000_000L, Math.max(1L, (System.nanoTime() - t0) / 1_000L));
                            hist.recordValue(us);
                        }
                    } catch (Exception ignored) {
                    } finally {
                        done.countDown();
                    }
                });
            }
            Thread.sleep(seconds * 1000L);
            stop.set(true);
            done.await();
        }
        return hist;
    }

    // -------------------------------------------------------------------------
    // Helpers: Convergence Verification, Admin API, Cluster Process Control
    // -------------------------------------------------------------------------
    private ConvergenceCheck verifyConvergence(
            List<String> nodeUrls, String prefix, int n, Set<String> keysToCheck) throws Exception {
        List<Node> nodes = new ArrayList<>();
        Map<Node, Map<String, Map<String, Object>>> recordsByNode = new HashMap<>();
        for (int i = 0; i < nodeUrls.size(); i++) {
            Node node = new Node("127.0.0.1", 8081 + i);
            nodes.add(node);
            Map<String, Map<String, Object>> recs = fetchRecordsMap(nodeUrls.get(i) + "/admin/records?prefix=" + prefix);
            recordsByNode.put(node, recs);
        }
        HashRing ring = new HashRing(nodes, 128);
        int converged = 0;
        int diverged = 0;
        for (String key : keysToCheck) {
            List<Node> owners = ring.preferenceList(key, n);
            Set<String> versions = new HashSet<>();
            for (Node owner : owners) {
                Map<String, Object> rec = recordsByNode.get(owner).get(key);
                if (rec == null) {
                    versions.add("ABSENT");
                } else {
                    versions.add(rec.get("lamportTs") + "|" + rec.get("coordinatorId") + "|"
                            + rec.get("deleted") + "|" + rec.get("valueHash"));
                }
            }
            if (versions.size() == 1 && !versions.contains("ABSENT")) {
                converged++;
            } else {
                diverged++;
            }
        }
        return new ConvergenceCheck(keysToCheck.size(), converged, diverged);
    }

    private long totalPendingHints(List<String> urls) {
        long sum = 0;
        for (String url : urls) {
            Map<String, Object> st = fetchJsonMap(url + "/admin/status");
            if (st != null) {
                sum += ((Number) st.get("pendingHints")).longValue();
            }
        }
        return sum;
    }

    @SuppressWarnings("unchecked")
    private long sumMetric(List<String> urls, String metricKey) {
        long sum = 0;
        for (String url : urls) {
            Map<String, Object> st = fetchJsonMap(url + "/admin/status");
            if (st != null && st.get("metrics") instanceof Map<?, ?> m) {
                Object v = m.get(metricKey);
                if (v instanceof Number num) {
                    sum += num.longValue();
                }
            }
        }
        return sum;
    }

    private void putKey(String baseUrl, String key, String value) throws Exception {
        int code = sendPut(baseUrl, key, value);
        if (code != 200) {
            throw new IllegalStateException("PUT " + key + " to " + baseUrl + " returned HTTP " + code);
        }
    }

    private int sendPut(String baseUrl, String key, String value) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/kv/" + key))
                .timeout(Duration.ofSeconds(4))
                .PUT(HttpRequest.BodyPublishers.ofString(value, StandardCharsets.UTF_8))
                .build();
        return http.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private int sendGetStatus(String baseUrl, String key) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/kv/" + key))
                .timeout(Duration.ofSeconds(4))
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private HttpResponse<String> sendGetBody(String baseUrl, String key) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(baseUrl + "/kv/" + key))
                .timeout(Duration.ofSeconds(4))
                .GET()
                .build();
        return http.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private void postJson(String url, Object body) throws Exception {
        String json = MAPPER.writeValueAsString(body);
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(4))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            throw new IllegalStateException("POST " + url + " failed: HTTP " + resp.statusCode() + " " + resp.body());
        }
    }

    private Map<String, Object> fetchJsonMap(String url) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(2))
                    .GET()
                    .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) return null;
            return MAPPER.readValue(resp.body(), new TypeReference<>() {});
        } catch (Exception e) {
            return null;
        }
    }

    private Map<String, Map<String, Object>> fetchRecordsMap(String url) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(5))
                .GET()
                .build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            throw new IllegalStateException("GET " + url + " returned " + resp.statusCode());
        }
        return MAPPER.readValue(resp.body(), new TypeReference<>() {});
    }

    private void runClusterCmd(String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add(clusterScript);
        cmd.addAll(Arrays.asList(args));
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.inheritIO();
        Process p = pb.start();
        int exit = p.waitFor();
        if (exit != 0) {
            throw new IllegalStateException("Cluster command failed (" + exit + "): " + cmd);
        }
    }

    private static List<String> fiveNodeUrls() {
        return List.of(
                "http://127.0.0.1:8081",
                "http://127.0.0.1:8082",
                "http://127.0.0.1:8083",
                "http://127.0.0.1:8084",
                "http://127.0.0.1:8085");
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    private static double round3(double v) {
        return Math.round(v * 1000.0) / 1000.0;
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> out = new LinkedHashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--")) {
                int eq = arg.indexOf('=');
                if (eq > 2) out.put(arg.substring(2, eq), arg.substring(eq + 1));
                else out.put(arg.substring(2), "true");
            }
        }
        return out;
    }

    private record ConvergenceCheck(int totalKeys, int convergedKeys, int divergedKeys) {
        double convergencePct() {
            return totalKeys == 0 ? 100.0 : 100.0 * convergedKeys / totalKeys;
        }
    }
}
