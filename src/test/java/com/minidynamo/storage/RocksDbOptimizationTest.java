package com.minidynamo.storage;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.minidynamo.versioning.LwwResolver;
import com.minidynamo.versioning.Record;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Regression tests for Workstream 3 RocksDB striped-lock merge and binary record codec. */
class RocksDbOptimizationTest {

    @Test
    void binaryCodecRoundTripsValuesEmptyAndTombstonesAndDecodesLegacyJson() throws Exception {
        Record val = Record.value("hello-world".getBytes(StandardCharsets.UTF_8), 42L, "node2");
        Record decodedVal = RocksDbStorageEngine.deserialize(RocksDbStorageEngine.serialize(val));
        assertThat(decodedVal.lamportTs()).isEqualTo(42L);
        assertThat(decodedVal.coordinatorId()).isEqualTo("node2");
        assertThat(decodedVal.deleted()).isFalse();
        assertThat(decodedVal.value()).isEqualTo("hello-world".getBytes(StandardCharsets.UTF_8));

        Record empty = Record.value(new byte[0], 7L, "node1");
        Record decodedEmpty = RocksDbStorageEngine.deserialize(RocksDbStorageEngine.serialize(empty));
        assertThat(decodedEmpty.value()).isEmpty();
        assertThat(decodedEmpty.deleted()).isFalse();

        Record tomb = Record.tombstone(99L, "node3");
        Record decodedTomb = RocksDbStorageEngine.deserialize(RocksDbStorageEngine.serialize(tomb));
        assertThat(decodedTomb.deleted()).isTrue();
        assertThat(decodedTomb.lamportTs()).isEqualTo(99L);
        assertThat(decodedTomb.value()).isEmpty();

        // Backward-compatible decoding of legacy Jackson JSON format
        byte[] legacyJson = new ObjectMapper().writeValueAsBytes(val);
        Record decodedLegacy = RocksDbStorageEngine.deserialize(legacyJson);
        assertThat(decodedLegacy.lamportTs()).isEqualTo(42L);
        assertThat(decodedLegacy.value()).isEqualTo("hello-world".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void stripedLockMergePreservesHighestLamportVersionUnderHighContention(@TempDir Path dir) throws Exception {
        try (RocksDbStorageEngine engine = new RocksDbStorageEngine(dir)) {
            int threads = 16;
            int keys = 32;
            int rounds = 50;
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Callable<Void>> tasks = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    final int tid = t;
                    tasks.add(() -> {
                        for (int r = 1; r <= rounds; r++) {
                            for (int k = 0; k < keys; k++) {
                                long ts = (long) r * 100 + tid;
                                Record rec = Record.value(
                                        ("v-" + ts).getBytes(StandardCharsets.UTF_8), ts, "node" + (tid % 3));
                                engine.merge("key-" + k, rec, LwwResolver::resolve);
                            }
                        }
                        return null;
                    });
                }
                for (Future<Void> f : pool.invokeAll(tasks)) {
                    f.get();
                }
            }
            long expectedMax = (long) rounds * 100 + (threads - 1);
            for (int k = 0; k < keys; k++) {
                Record stored = engine.get("key-" + k).orElseThrow();
                assertThat(stored.lamportTs()).isEqualTo(expectedMax);
            }
        }
    }
}
