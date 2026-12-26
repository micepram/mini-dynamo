package com.minidynamo.api;

import com.minidynamo.config.MiniDynamoProperties;
import com.minidynamo.failure.ChaosFaultInjector;
import com.minidynamo.failure.HintStore;
import com.minidynamo.membership.ClusterMembership;
import com.minidynamo.membership.MemberInfo;
import com.minidynamo.metrics.DynamoMetrics;
import com.minidynamo.storage.StorageEngine;
import com.minidynamo.versioning.Record;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Node inspection and chaos-verification endpoints. Exposes live node status, membership table,
 * hint queue depth, storage stats, per-key version digests (for convergence verification), and
 * optional chaos network-partition controls (when {@code CHAOS_ENABLED=true}).
 */
@RestController
@RequestMapping("/admin")
public class AdminController {

    private final MiniDynamoProperties props;
    private final ClusterMembership membership;
    private final StorageEngine storage;
    private final HintStore hints;
    private final DynamoMetrics metrics;
    private final ChaosFaultInjector chaos;

    public AdminController(
            MiniDynamoProperties props,
            ClusterMembership membership,
            StorageEngine storage,
            HintStore hints,
            DynamoMetrics metrics,
            ChaosFaultInjector chaos) {
        this.props = props;
        this.membership = membership;
        this.storage = storage;
        this.hints = hints;
        this.metrics = metrics;
        this.chaos = chaos;
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        List<Map<String, Object>> members = membership.table().snapshot().stream()
                .sorted(Comparator.comparing(m -> m.node().address()))
                .map(AdminController::memberMap)
                .toList();

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("nodeId", props.nodeId());
        out.put("address", membership.self().address());
        out.put("storageEngine", props.storageEngine());
        out.put("rocksdbSync", props.rocksdbSync());
        out.put("n", props.n());
        out.put("r", props.r());
        out.put("w", props.w());
        out.put("vnodes", props.vnodes());
        out.put("keyCount", storage.keyCount());
        out.put("pendingHints", hints.size());
        out.put("membership", members);
        out.put("metrics", metrics.snapshotCounters());
        Map<String, Object> engineStats = storage.stats();
        if (!engineStats.isEmpty()) {
            out.put("storageStats", engineStats);
        }
        return out;
    }

    /**
     * Exact version & value-digest snapshot of local keys (optionally filtered by prefix) for
     * automated convergence verification across replicas.
     */
    @GetMapping("/records")
    public Map<String, RecordDigest> records(@RequestParam(required = false, defaultValue = "") String prefix) {
        Map<String, RecordDigest> out = new LinkedHashMap<>();
        storage.entries().entrySet().stream()
                .filter(e -> prefix.isEmpty() || e.getKey().startsWith(prefix))
                .sorted(Map.Entry.comparingByKey())
                .forEach(e -> {
                    Record r = e.getValue();
                    out.put(
                            e.getKey(),
                            new RecordDigest(r.lamportTs(), r.coordinatorId(), r.deleted(), sha256Short(r.value())));
                });
        return out;
    }

    @GetMapping("/chaos/status")
    public Map<String, Object> chaosStatus() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("enabled", chaos.isEnabled());
        out.put("blockedPeers", chaos.blockedPeers());
        out.put("latencyMs", chaos.latencyMs());
        out.put("jitterMs", chaos.jitterMs());
        return out;
    }

    @PostMapping("/chaos/partition")
    public ResponseEntity<Map<String, Object>> partition(@RequestBody PartitionRequest req) {
        if (!chaos.isEnabled()) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "Chaos fault injection is disabled"));
        }
        chaos.setPartition(req.blockedPeers(), req.latencyMs(), req.jitterMs());
        return ResponseEntity.ok(chaosStatus());
    }

    @PostMapping("/chaos/heal")
    public ResponseEntity<Map<String, Object>> heal() {
        if (!chaos.isEnabled()) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN)
                    .body(Map.of("error", "Chaos fault injection is disabled"));
        }
        chaos.heal();
        return ResponseEntity.ok(chaosStatus());
    }

    private static Map<String, Object> memberMap(MemberInfo m) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("address", m.node().address());
        out.put("state", m.state().name());
        out.put("heartbeat", m.heartbeat());
        out.put("incarnation", m.incarnation());
        return out;
    }

    private static String sha256Short(byte[] bytes) {
        if (bytes == null) {
            return "";
        }
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(bytes);
            return HexFormat.of().formatHex(d, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public record RecordDigest(long lamportTs, String coordinatorId, boolean deleted, String valueHash) {}

    public record PartitionRequest(List<String> blockedPeers, long latencyMs, long jitterMs) {}
}
