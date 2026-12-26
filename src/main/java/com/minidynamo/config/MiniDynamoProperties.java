package com.minidynamo.config;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;

/**
 * Single binding point for all custom settings (CLAUDE.md §5). Every {@code minidynamo.*}
 * environment variable maps here; no {@code @Value} reads are scattered elsewhere.
 *
 * <p>Startup validation ({@code R+W>N}, required fields) is added in Tier 1.
 */
@ConfigurationProperties(prefix = "minidynamo")
public record MiniDynamoProperties(
        String nodeId,
        List<String> seeds,
        int n,
        int r,
        int w,
        int vnodes,
        String storageEngine,
        long gossipIntervalMs,
        long failureTimeoutMs,
        long hintRetentionMs,
        long tombstoneGcMs,
        String advertiseHost,
        String dataDir,
        boolean allowNonOverlappingQuorum,
        boolean rocksdbSync,
        long antiEntropyIntervalMs,
        boolean chaosEnabled) {

    @ConstructorBinding
    public MiniDynamoProperties {
        seeds = seeds == null ? List.of() : List.copyOf(seeds);
        if (n == 0) n = 3;
        if (r == 0) r = 2;
        if (w == 0) w = 2;
        if (vnodes == 0) vnodes = 128;
        if (storageEngine == null) storageEngine = "rocksdb";
        if (gossipIntervalMs == 0) gossipIntervalMs = 1000;
        if (failureTimeoutMs == 0) failureTimeoutMs = 5000;
        if (hintRetentionMs == 0) hintRetentionMs = 3_600_000;
        if (tombstoneGcMs == 0) tombstoneGcMs = 86_400_000;
        if (dataDir == null || dataDir.isBlank()) dataDir = "data";
        if (antiEntropyIntervalMs <= 0) antiEntropyIntervalMs = gossipIntervalMs;
    }

    public MiniDynamoProperties(
            String nodeId,
            List<String> seeds,
            int n,
            int r,
            int w,
            int vnodes,
            String storageEngine,
            long gossipIntervalMs,
            long failureTimeoutMs,
            long hintRetentionMs,
            long tombstoneGcMs) {
        this(
                nodeId,
                seeds,
                n,
                r,
                w,
                vnodes,
                storageEngine,
                gossipIntervalMs,
                failureTimeoutMs,
                hintRetentionMs,
                tombstoneGcMs,
                null,
                "data",
                false,
                false,
                gossipIntervalMs,
                false);
    }

    public String effectiveHost() {
        return (advertiseHost != null && !advertiseHost.isBlank()) ? advertiseHost : nodeId;
    }
}
