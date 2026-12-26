package com.minidynamo.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;

/**
 * High-precision Java 21 virtual-thread load generator with HdrHistogram latency recording.
 *
 * <p>Supports YCSB-A (50/50 R/W), YCSB-B (95/5 R/W), and Write-Only (100% PUT) workloads across
 * uniform and Zipfian (s=0.99) key distributions, round-robining requests across all cluster
 * coordinators over persistent HTTP/1.1 keep-alive connections.
 */
public final class BenchmarkRunner {

    private static final ObjectMapper MAPPER =
            new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    private static final String CSV_HEADER = String.join(
            ",",
            "phase",
            "label",
            "cluster_nodes",
            "storage_engine",
            "rocksdb_sync",
            "n",
            "r",
            "w",
            "workload",
            "distribution",
            "concurrency",
            "keyspace",
            "value_bytes",
            "duration_sec",
            "total_ops",
            "ok_ops",
            "not_found_ops",
            "quorum_503_ops",
            "error_ops",
            "throughput_ops_sec",
            "p50_ms",
            "p95_ms",
            "p99_ms",
            "p999_ms",
            "max_ms",
            "mean_ms",
            "read_p50_ms",
            "read_p99_ms",
            "write_p50_ms",
            "write_p99_ms");

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parseArgs(args);

        List<String> targets = Arrays.stream(opts.getOrDefault("targets", "http://127.0.0.1:8081").split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
        String phase = opts.getOrDefault("phase", "adhoc");
        String label = opts.getOrDefault("label", "run");
        String storageEngine = opts.getOrDefault("storage-engine", "rocksdb");
        boolean rocksdbSync = Boolean.parseBoolean(opts.getOrDefault("rocksdb-sync", "false"));
        int n = Integer.parseInt(opts.getOrDefault("n", "3"));
        int r = Integer.parseInt(opts.getOrDefault("r", "2"));
        int w = Integer.parseInt(opts.getOrDefault("w", "2"));
        String workload = opts.getOrDefault("workload", "ycsb-a").toLowerCase(Locale.ROOT);
        String distribution = opts.getOrDefault("distribution", "uniform").toLowerCase(Locale.ROOT);
        int concurrency = Integer.parseInt(opts.getOrDefault("concurrency", "32"));
        int keyspace = Integer.parseInt(opts.getOrDefault("keys", "2000"));
        int valueBytes = Integer.parseInt(opts.getOrDefault("value-bytes", "256"));
        int warmupSec = Integer.parseInt(opts.getOrDefault("warmup-sec", "4"));
        int durationSec = Integer.parseInt(opts.getOrDefault("duration-sec", "10"));
        boolean preload = Boolean.parseBoolean(opts.getOrDefault("preload", "false"));
        String keyPrefix = opts.getOrDefault("key-prefix", "bench-k-");
        String outJson = opts.get("out-json");
        String appendCsv = opts.get("append-csv");

        double readRatio = switch (workload) {
            case "ycsb-a", "mixed-50-50" -> 0.50;
            case "ycsb-b", "read-heavy-95-5" -> 0.95;
            case "write-only", "write-100" -> 0.00;
            case "read-only", "read-100" -> 1.00;
            default -> throw new IllegalArgumentException("Unknown workload: " + workload);
        };

        byte[] payload = new byte[valueBytes];
        new Random(42L).nextBytes(payload);
        // Printable ASCII payload so debugging/logs stay clean while keeping exact byte length.
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) ('a' + (Math.abs(payload[i]) % 26));
        }

        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(3))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();

        if (preload) {
            preloadKeyspace(client, targets, keyPrefix, keyspace, payload);
        }

        ZipfianGenerator zipf = "zipfian".equals(distribution) ? new ZipfianGenerator(keyspace, 0.99) : null;

        // Warmup phase (unmeasured, primes JVM JIT, HTTP connection pool, and RocksDB caches).
        if (warmupSec > 0) {
            runWindow(client, targets, keyPrefix, keyspace, payload, readRatio, zipf, concurrency, warmupSec, false);
        }

        // Measurement phase.
        RunResult res = runWindow(
                client, targets, keyPrefix, keyspace, payload, readRatio, zipf, concurrency, durationSec, true);

        printSummary(phase, label, targets.size(), storageEngine, n, r, w, workload, distribution, concurrency, valueBytes, res);

        if (outJson != null && !outJson.isBlank()) {
            writeJson(
                    Path.of(outJson),
                    phase,
                    label,
                    targets,
                    storageEngine,
                    rocksdbSync,
                    n,
                    r,
                    w,
                    workload,
                    distribution,
                    concurrency,
                    keyspace,
                    valueBytes,
                    res);
        }
        if (appendCsv != null && !appendCsv.isBlank()) {
            appendCsvRow(
                    Path.of(appendCsv),
                    phase,
                    label,
                    targets.size(),
                    storageEngine,
                    rocksdbSync,
                    n,
                    r,
                    w,
                    workload,
                    distribution,
                    concurrency,
                    keyspace,
                    valueBytes,
                    res);
        }
    }

    private static void preloadKeyspace(
            HttpClient client, List<String> targets, String keyPrefix, int keyspace, byte[] payload)
            throws Exception {
        long start = System.nanoTime();
        int workers = Math.min(32, Math.max(4, keyspace / 50));
        AtomicLong nextKey = new AtomicLong(0);
        LongAdder failures = new LongAdder();
        CountDownLatch done = new CountDownLatch(workers);

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < workers; i++) {
                exec.submit(() -> {
                    try {
                        while (true) {
                            long k = nextKey.getAndIncrement();
                            if (k >= keyspace) {
                                break;
                            }
                            String target = targets.get((int) (k % targets.size()));
                            HttpRequest req = HttpRequest.newBuilder(URI.create(target + "/kv/" + keyPrefix + k))
                                    .timeout(Duration.ofSeconds(5))
                                    .PUT(HttpRequest.BodyPublishers.ofByteArray(payload))
                                    .build();
                            HttpResponse<Void> resp = client.send(req, HttpResponse.BodyHandlers.discarding());
                            if (resp.statusCode() != 200) {
                                failures.increment();
                            }
                        }
                    } catch (Exception e) {
                        failures.increment();
                    } finally {
                        done.countDown();
                    }
                });
            }
            done.await();
        }
        double secs = (System.nanoTime() - start) / 1e9;
        System.out.printf(
                Locale.ROOT,
                "[preload] loaded %d keys (%dB) in %.2fs (failures=%d)%n",
                keyspace,
                payload.length,
                secs,
                failures.sum());
    }

    private static RunResult runWindow(
            HttpClient client,
            List<String> targets,
            String keyPrefix,
            int keyspace,
            byte[] payload,
            double readRatio,
            ZipfianGenerator zipf,
            int concurrency,
            int durationSec,
            boolean recordHistograms)
            throws Exception {

        // 1 microsecond to 60 seconds, 3 significant digits.
        ConcurrentHistogram allHist = recordHistograms ? new ConcurrentHistogram(1L, 60_000_000L, 3) : null;
        ConcurrentHistogram readHist = recordHistograms ? new ConcurrentHistogram(1L, 60_000_000L, 3) : null;
        ConcurrentHistogram writeHist = recordHistograms ? new ConcurrentHistogram(1L, 60_000_000L, 3) : null;

        LongAdder okOps = new LongAdder();
        LongAdder notFoundOps = new LongAdder();
        LongAdder quorum503Ops = new LongAdder();
        LongAdder errorOps = new LongAdder();
        AtomicLong rr = new AtomicLong(0);
        AtomicBoolean stop = new AtomicBoolean(false);
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(concurrency);

        try (ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int w = 0; w < concurrency; w++) {
                exec.submit(() -> {
                    ready.countDown();
                    try {
                        startGate.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        done.countDown();
                        return;
                    }
                    try {
                        while (!stop.get()) {
                            long keyId = zipf != null
                                    ? zipf.nextScrambled()
                                    : ThreadLocalRandom.current().nextInt(keyspace);
                            boolean isRead = readRatio > 0.0
                                    && (readRatio >= 1.0 || ThreadLocalRandom.current().nextDouble() < readRatio);
                            String base = targets.get((int) Math.floorMod(rr.getAndIncrement(), targets.size()));
                            URI uri = URI.create(base + "/kv/" + keyPrefix + keyId);

                            long t0 = System.nanoTime();
                            try {
                                HttpRequest req = isRead
                                        ? HttpRequest.newBuilder(uri)
                                                .timeout(Duration.ofSeconds(10))
                                                .GET()
                                                .build()
                                        : HttpRequest.newBuilder(uri)
                                                .timeout(Duration.ofSeconds(10))
                                                .PUT(HttpRequest.BodyPublishers.ofByteArray(payload))
                                                .build();
                                HttpResponse<byte[]> resp = client.send(req, HttpResponse.BodyHandlers.ofByteArray());
                                long latencyMicros = Math.max(1L, (System.nanoTime() - t0) / 1_000L);
                                int code = resp.statusCode();
                                if (code == 200) {
                                    okOps.increment();
                                } else if (code == 404) {
                                    notFoundOps.increment();
                                } else if (code == 503) {
                                    quorum503Ops.increment();
                                } else {
                                    errorOps.increment();
                                }
                                if (recordHistograms && latencyMicros <= 60_000_000L) {
                                    allHist.recordValue(latencyMicros);
                                    if (isRead) {
                                        readHist.recordValue(latencyMicros);
                                    } else {
                                        writeHist.recordValue(latencyMicros);
                                    }
                                }
                            } catch (Exception e) {
                                errorOps.increment();
                                long latencyMicros = Math.min(60_000_000L, Math.max(1L, (System.nanoTime() - t0) / 1_000L));
                                if (recordHistograms) {
                                    allHist.recordValue(latencyMicros);
                                }
                            }
                        }
                    } finally {
                        done.countDown();
                    }
                });
            }

            ready.await();
            long wallStart = System.nanoTime();
            startGate.countDown();
            Thread.sleep(durationSec * 1000L);
            stop.set(true);
            done.await();
            double actualSec = (System.nanoTime() - wallStart) / 1e9;

            long ok = okOps.sum();
            long nf = notFoundOps.sum();
            long q503 = quorum503Ops.sum();
            long err = errorOps.sum();
            long total = ok + nf + q503 + err;

            return new RunResult(actualSec, total, ok, nf, q503, err, allHist, readHist, writeHist);
        }
    }

    private static double pctMs(Histogram h, double pct) {
        if (h == null || h.getTotalCount() == 0) {
            return 0.0;
        }
        return h.getValueAtPercentile(pct) / 1000.0;
    }

    private static double maxMs(Histogram h) {
        if (h == null || h.getTotalCount() == 0) {
            return 0.0;
        }
        return h.getMaxValue() / 1000.0;
    }

    private static double meanMs(Histogram h) {
        if (h == null || h.getTotalCount() == 0) {
            return 0.0;
        }
        return h.getMean() / 1000.0;
    }

    private static void printSummary(
            String phase,
            String label,
            int nodes,
            String engine,
            int n,
            int r,
            int w,
            String workload,
            String dist,
            int concurrency,
            int valueBytes,
            RunResult res) {
        double throughput = res.totalOps() / res.durationSec();
        System.out.printf(
                Locale.ROOT,
                "[%s/%s] nodes=%d engine=%s (N=%d,R=%d,W=%d) %s/%s c=%d %dB | ops=%d (ok=%d, 404=%d, 503=%d, err=%d) | %.1f ops/s | p50=%.2fms p95=%.2fms p99=%.2fms p99.9=%.2fms max=%.2fms%n",
                phase,
                label,
                nodes,
                engine,
                n,
                r,
                w,
                workload,
                dist,
                concurrency,
                valueBytes,
                res.totalOps(),
                res.okOps(),
                res.notFoundOps(),
                res.quorum503Ops(),
                res.errorOps(),
                throughput,
                pctMs(res.allHist(), 50.0),
                pctMs(res.allHist(), 95.0),
                pctMs(res.allHist(), 99.0),
                pctMs(res.allHist(), 99.9),
                maxMs(res.allHist()));
    }

    private static void writeJson(
            Path path,
            String phase,
            String label,
            List<String> targets,
            String engine,
            boolean rocksdbSync,
            int n,
            int r,
            int w,
            String workload,
            String dist,
            int concurrency,
            int keyspace,
            int valueBytes,
            RunResult res)
            throws IOException {
        Files.createDirectories(path.getParent());
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("timestamp", Instant.now().toString());
        doc.put("phase", phase);
        doc.put("label", label);
        doc.put("clusterNodes", targets.size());
        doc.put("targets", targets);
        doc.put("storageEngine", engine);
        doc.put("rocksdbSync", rocksdbSync);
        doc.put("n", n);
        doc.put("r", r);
        doc.put("w", w);
        doc.put("workload", workload);
        doc.put("distribution", dist);
        doc.put("concurrency", concurrency);
        doc.put("keyspace", keyspace);
        doc.put("valueBytes", valueBytes);
        doc.put("durationSec", round3(res.durationSec()));
        doc.put("totalOps", res.totalOps());
        doc.put("okOps", res.okOps());
        doc.put("notFoundOps", res.notFoundOps());
        doc.put("quorum503Ops", res.quorum503Ops());
        doc.put("errorOps", res.errorOps());
        doc.put("throughputOpsSec", round2(res.totalOps() / res.durationSec()));
        doc.put("latencyMs", latencyMap(res.allHist()));
        doc.put("readLatencyMs", latencyMap(res.readHist()));
        doc.put("writeLatencyMs", latencyMap(res.writeHist()));
        MAPPER.writeValue(path.toFile(), doc);
    }

    private static Map<String, Object> latencyMap(Histogram h) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("count", h == null ? 0 : h.getTotalCount());
        m.put("mean", round3(meanMs(h)));
        m.put("p50", round3(pctMs(h, 50.0)));
        m.put("p90", round3(pctMs(h, 90.0)));
        m.put("p95", round3(pctMs(h, 95.0)));
        m.put("p99", round3(pctMs(h, 99.0)));
        m.put("p999", round3(pctMs(h, 99.9)));
        m.put("max", round3(maxMs(h)));
        return m;
    }

    private static void appendCsvRow(
            Path path,
            String phase,
            String label,
            int nodes,
            String engine,
            boolean rocksdbSync,
            int n,
            int r,
            int w,
            String workload,
            String dist,
            int concurrency,
            int keyspace,
            int valueBytes,
            RunResult res)
            throws IOException {
        Files.createDirectories(path.getParent());
        if (!Files.exists(path) || Files.size(path) == 0) {
            Files.writeString(path, CSV_HEADER + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
        String row = String.format(
                Locale.ROOT,
                "%s,%s,%d,%s,%s,%d,%d,%d,%s,%s,%d,%d,%d,%.3f,%d,%d,%d,%d,%d,%.2f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f%n",
                phase,
                label,
                nodes,
                engine,
                rocksdbSync,
                n,
                r,
                w,
                workload,
                dist,
                concurrency,
                keyspace,
                valueBytes,
                res.durationSec(),
                res.totalOps(),
                res.okOps(),
                res.notFoundOps(),
                res.quorum503Ops(),
                res.errorOps(),
                res.totalOps() / res.durationSec(),
                pctMs(res.allHist(), 50.0),
                pctMs(res.allHist(), 95.0),
                pctMs(res.allHist(), 99.0),
                pctMs(res.allHist(), 99.9),
                maxMs(res.allHist()),
                meanMs(res.allHist()),
                pctMs(res.readHist(), 50.0),
                pctMs(res.readHist(), 99.0),
                pctMs(res.writeHist(), 50.0),
                pctMs(res.writeHist(), 99.0));
        Files.writeString(path, row, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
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
                if (eq > 2) {
                    out.put(arg.substring(2, eq), arg.substring(eq + 1));
                } else {
                    out.put(arg.substring(2), "true");
                }
            }
        }
        return out;
    }

    private record RunResult(
            double durationSec,
            long totalOps,
            long okOps,
            long notFoundOps,
            long quorum503Ops,
            long errorOps,
            Histogram allHist,
            Histogram readHist,
            Histogram writeHist) {}
}
