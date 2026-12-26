# mini-dynamo Benchmarks & Chaos Verification

Every number and chart in this document comes from actual logged runs on the hardware below using reproducible harnesses (`make bench`, `make bench-warm`, `make chaos`, `make charts`). Raw CSV/JSON outputs are checked into [`docs/benchmarks/`](docs/benchmarks/).

---

## 1. Environment & Methodology

| Parameter | Value |
|---|---|
| **Hardware** | Apple M3 (8 cores, 8 GB unified RAM) |
| **OS** | macOS (`Darwin 27.3.0 arm64`) |
| **JDK** | OpenJDK 21.0.8 LTS (Amazon Corretto `21.0.8+9-LTS`) |
| **Cluster Topology** | 3-node and 5-node independent JVM processes (`-Xms256m -Xmx512m` per node) communicating over loopback TCP (`127.0.0.1:8081..8085`). Running real multi-JVM processes directly on macOS avoids Docker Desktop VirtioFS I/O distortion for RocksDB; equivalent Docker Compose profiles are provided in [`docker-compose.bench.yml`](docker-compose.bench.yml). |
| **Load Generator** | Java 21 virtual-thread client ([`BenchmarkRunner.java`](bench/src/com/minidynamo/bench/BenchmarkRunner.java)) using `java.net.http.HttpClient` (HTTP/1.1 keep-alive) round-robining across all cluster coordinators, recording microsecond-precision [`HdrHistogram`](https://hdrhistogram.org/) distributions (`1 µs – 60 s`, 3 sig figs). |
| **Keyspace & Workloads** | 2,000 preloaded keys (`256 B` and `4 KB` payloads); **YCSB-A** (50% GET / 50% PUT), **YCSB-B** (95% GET / 5% PUT), **Write-Only** (100% PUT); **Uniform** and **Scrambled Zipfian (`θ = 0.99`)** distributions. |
| **Measurement Windows** | Before/After suite: `4 s` warmup + `10 s` measured window (`10k–115k` ops/point). Steady-state Tradeoff Study (`warm-study/`): `15 s` C2 JIT warmup + `12 s` measured window per freshly started cluster. |

---

## 2. Bottleneck Diagnosis & Systems Optimization (Before vs. After)

### What We Diagnosed in the Baseline Implementation

Running the baseline 3-node cluster under concurrency `c >= 32` exposed **four compounding systems bottlenecks** confirmed directly in load-generator histograms and node logs:

1. **Unpooled `HttpURLConnection` (`SimpleClientHttpRequestFactory`) Ephemeral Port Exhaustion**
   `HttpURLConnection` caps keep-alive reuse at `http.maxConnections=5` per peer. At `c = 32..64` (producing 10,000+ internal replica RPCs/sec), nodes opened and closed thousands of short-lived loopback TCP sockets per second, exhausting ephemeral ports (`TIME_WAIT`) and triggering up to **70% client failure rates** (`15,383` transport errors + `652` HTTP 503 quorum failures at `c = 64`).
2. **Shared Fixed-16 Thread Pool (`Executors.newFixedThreadPool(16)`)**
   Foreground quorum fan-out (`N=3` replica tasks per client request) and asynchronous read-repair tasks shared a single 16-thread platform pool. At `c = 32..64`, fan-out tasks queued behind slow/retrying RPCs, pushing `p99` to **829 ms** and `p99.9` to **1,523 ms**.
3. **Single-Threaded Spring Scheduler Starvation (`scheduling-1`)**
   `GossipService`, `AntiEntropyService`, `HintDeliveryService`, and `TombstoneGcService` all ran on Spring's default 1-thread scheduler. Under heavy write traffic, `AntiEntropyService` scanned the full RocksDB store once per peer (`N-1` full scans/sec), ran `HashRing.preferenceList()` (which copied the entire 384–640-entry `TreeMap` into an `ArrayList` and invoked `MessageDigest.getInstance("SHA-256")` per key), and pushed hundreds of sequential HTTP repairs—taking **5+ seconds** and starving `GossipService` heartbeats. This caused **false `ALIVE -> SUSPECT -> DEAD` failure-detector flapping** and spurious hint storms on healthy clusters.
4. **Coarse Global Lock & JSON/Base64 Overhead in `RocksDbStorageEngine.merge()`**
   `RocksDbStorageEngine.merge()` used a single `synchronized` monitor across the entire RocksDB instance while performing Jackson JSON + Base64 serialization/deserialization on every read-modify-write. Under `ROCKSDB_SYNC=true` (fsync per write), this serialized every disk flush to **261 ops/s** (`p50 = 108 ms`).

### Fixes Implemented (Workstream 3)

- **Java 21 Virtual Threads + Isolated Executors** (`CoordinationConfig.java`, `application.yml`): Enabled Spring Boot virtual threads (`spring.threads.virtual.enabled=true`), moved foreground quorum fan-out to `Executors.newVirtualThreadPerTaskExecutor()`, isolated background read-repair onto a dedicated bounded `readRepairExecutor`, and increased `spring.task.scheduling.pool.size=4` so anti-entropy never starves gossip heartbeats.
- **Apache HttpClient 5 Persistent Connection Pooling** (`CoordinationConfig.java`): Replaced `SimpleClientHttpRequestFactory` with `PoolingHttpClientConnectionManager` (`maxConnTotal=512`, `maxConnPerRoute=128`, `PoolReusePolicy.LIFO`, fail-fast 1s connect / 2s socket timeouts).
- **Zero-Copy `O(log V)` `HashRing` + `ThreadLocal<MessageDigest>`** (`HashRing.java`): Pre-sorted primitive `long[] hashes` + `Node[] nodes` arrays with `Arrays.binarySearch` clockwise walking (zero ring copying) and thread-local SHA-256 instances.
- **256-Way Lock Striping + Compact Binary Record Codec** (`RocksDbStorageEngine.java`): Replaced the global `synchronized` lock with 256 per-key `ReentrantLock` stripes (unlocking multi-core writes and RocksDB WAL group commit under `sync=true`) and replaced Jackson/Base64 with a compact binary format (with backward-compatible JSON fallback).
- **Single-Snapshot Anti-Entropy Rounds** (`AntiEntropyService.java`): Snapshots `storage.entries()` once per round rather than per peer.

### Before vs. After Results (Identical Script, 4s Warmup + 10s Measured)

![Before vs After Optimization](docs/benchmarks/before_after_optimization.svg)

| Workload (3-Node, N=3 R=2 W=2) | Baseline OK ops/s | Baseline Err % | Baseline p99 | Optimized OK ops/s | Optimized Err % | Optimized p99 | Effective Speedup | p99 Reduction |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **YCSB-A Uniform (`c=32`, 256B)** | 4,803 | 16.4% | 27.74 ms | **11,351** | **0.0%** | **10.74 ms** | **2.4x** | **2.6x lower** (`p99.9`: 635 → 22.5 ms) |
| **YCSB-A Uniform (`c=64`, 256B)** | 682 | 70.1% | 829.44 ms | **10,965** | **0.0%** | **27.39 ms** | **16.1x** | **30.3x lower** (`p99.9`: 1,523 → 60.1 ms) |
| **YCSB-A Uniform (`c=128`, 256B)** | 5,116 | 13.7% | 220.29 ms | **8,988** | **0.0%** | **85.57 ms** | **1.8x** | **2.6x lower** (`p99.9`: 1,749 → 149.4 ms) |
| **Write-Only 100% PUT (`c=32`)** | 573 | 73.4% | 411.14 ms | **8,808** | **0.0%** | **22.42 ms** | **15.4x** | **18.3x lower** |
| **YCSB-A Zipfian `s=0.99` (`c=32`)** | 4,494 | 18.4% | 29.50 ms | **7,180** | **0.0%** | **28.50 ms** | **1.6x** | **9.0x lower p99.9** (799 → 88.4 ms) |
| **YCSB-B 95/5 Uniform (`c=32`)** | 506 | 75.0% | 488.19 ms | **10,765** | **0.0%** | **11.58 ms** | **21.3x** | **42.2x lower** |
| **YCSB-B 95/5 Zipfian (`c=32`)** | 5,431 | 15.1% | 22.91 ms | **11,205** | **0.0%** | **11.81 ms** | **2.1x** | **11.9x lower p99.9** (565 → 47.6 ms) |
| **YCSB-A 4 KB Payload (`c=32`)** | 556 | 69.8% | 341.50 ms | **7,515** | **0.0%** | **26.34 ms** | **13.5x** | **13.0x lower** |
| **In-Memory Engine (`c=64`)** | 236 | 84.3% | 1,185.79 ms | **4,939** | **0.0%** | **71.74 ms** | **20.9x** | **16.5x lower** |
| **RocksDB `fsync` WAL (`c=32`)** | 261 | 0.04% | 363.01 ms | **1,018** | **0.0%** | **122.62 ms** | **3.9x** | **3.0x lower** (group commit unlocked) |

> **Honest note on low concurrency (`c=1` and `c=8`):** At `c=1` (zero contention), Baseline (`2,848 ops/s`, `p50=0.22 ms`) was slightly faster than Optimized (`1,790 ops/s`, `p50=0.44 ms`) because Apache HttpClient 5's connection-pool checkout and virtual-thread handoff add ~0.2 ms of fixed overhead compared to a single uncontended `HttpURLConnection` socket. The tradeoff pays off overwhelmingly the moment real concurrency arrives (`c >= 32`): **0 errors across every optimized run** and **up to 21x higher effective throughput**.

---

## 3. Concurrency Scaling (`c = 1` to `c = 128`)

![Concurrency Scaling Throughput and Latency](docs/benchmarks/throughput_latency.svg)

| Concurrency | Optimized Throughput | Errors | p50 | p95 | p99 | p99.9 |
|---:|---:|---:|---:|---:|---:|---:|
| `1` | 1,790 ops/s | 0 | 0.44 ms | 1.29 ms | 2.35 ms | 6.10 ms |
| `8` | 7,111 ops/s | 0 | 0.81 ms | 2.50 ms | 5.42 ms | 21.94 ms |
| `32` | **11,351 ops/s** | 0 | 2.35 ms | 6.62 ms | 10.74 ms | 22.50 ms |
| `64` | 10,965 ops/s | 0 | 4.52 ms | 15.18 ms | 27.39 ms | 60.06 ms |
| `128` | 8,988 ops/s | 0 | 9.94 ms | 41.22 ms | 85.57 ms | 149.38 ms |

Peak cluster throughput on the 8-core M3 occurs at **`c = 32` (11,351 ops/s YCSB-A, 11,205 ops/s YCSB-B Zipfian)**. Beyond `c = 64`, all 8 physical CPU cores are saturated by 3 Tomcat/Spring JVMs + 1 client JVM, so throughput gently plateaus while latency grows linearly per Little's Law (`L = λW`) with **zero failures**.

---

## 4. Quorum Matrix, Storage Durability & Cluster Scaling (15s Warmup Study)

Because freshly restarted Spring Boot JVMs still incur HotSpot C2 JIT compilation overhead during a short 4-second warmup, we ran a dedicated steady-state study (`scripts/run-warm-study.sh`, `15 s` warmup + `12 s` measured per fresh cluster) to compare storage engines, `(R, W)` quorums, and 3-node vs. 5-node clusters cleanly.

![Quorum and Storage Tradeoffs](docs/benchmarks/quorum_tradeoffs.svg)

| Configuration (YCSB-A 50/50, 256B, `c=32`) | Throughput | Read p50 | Write p50 | Overall p99 | Notes / Tradeoff |
|---|---:|---:|---:|---:|---|
| **3-Node In-Memory (`N=3, R=2, W=2`)** | 5,399 ops/s | 1.81 ms | 1.92 ms | 35.33 ms | Non-durable; HTTP/JSON RPC dominates over map lookup |
| **3-Node RocksDB Async WAL (`N=3, R=2, W=2`)** | 6,147 ops/s | 2.02 ms | 2.34 ms | 25.46 ms | Default engine; durable across process exit, ~µs local I/O |
| **3-Node RocksDB `fsync` WAL (`N=3, R=2, W=2`)** | 914 ops/s | 15.06 ms | 34.37 ms | 130.05 ms | **6.7x throughput cost** for strict crash-sync per write |
| **Quorum `(N=3, R=1, W=1)` (Eventual)** | 5,088 ops/s | 2.41 ms | 2.65 ms | 37.60 ms | Non-overlapping (`R+W <= N`): fastest ack, permits stale reads |
| **Quorum `(N=3, R=3, W=1)` (Write-Fast)** | 4,597 ops/s | **6.63 ms** | **1.89 ms** | 40.58 ms | **3.5x faster writes than reads**; reads wait on all 3 replicas |
| **Quorum `(N=3, R=1, W=3)` (Read-Fast)** | 3,708 ops/s | **2.42 ms** | **7.38 ms** | 70.66 ms | **3.1x faster reads than writes**; writes wait on all 3 replicas |
| **5-Node RocksDB (`N=3, R=2, W=2`, `c=32`)** | 2,062 ops/s | 5.96 ms | 6.43 ms | 98.69 ms | 40% of requests need 3 remote RPCs (vs. 2 on 3-node) + 6 JVMs on 8 cores |
| **5-Node RocksDB (`N=3, R=2, W=2`, `c=64`)** | 3,097 ops/s | 11.07 ms | 11.60 ms | 116.10 ms | Scales +50% with higher concurrency on 5-node ring |

**Key architectural findings:**
- **HTTP/JSON RPCs dominate over local storage**: With 256-way lock striping and compact binary serialization, async-WAL RocksDB matches `InMemoryStorageEngine` within ~0.3 ms at `p50` (HTTP/JSON + Spring MVC dominates). Enabling `ROCKSDB_SYNC=true` shifts the bottleneck straight to NVMe `fsync`, dropping throughput 6.7x.
- **Classic Dynamo quorum asymmetry**: `(R=3, W=1)` delivers `1.89 ms` median writes vs. `6.63 ms` reads; flipping to `(R=1, W=3)` cleanly inverts latency to `2.42 ms` median reads vs. `7.38 ms` writes.
- **Why 5 nodes run slower than 3 nodes on one 8-core laptop**: On a 3-node cluster with `N=3`, every coordinator is always a local replica (`1 local + 2 remote HTTP RPCs`). On a 5-node cluster with `N=3`, 40% of client requests land on a non-owner coordinator (`0 local + 3 remote HTTP RPCs`), while 5 server JVMs + 1 benchmark JVM share 8 cores and run `5×4 = 20` peer anti-entropy checks/sec (vs. `3×2 = 6` on 3 nodes).

---

## 5. Automated Chaos & Jepsen-Style Convergence Suite

All chaos scenarios run automatically against live **5-node RocksDB clusters** (`make chaos`, [`ChaosRunner.java`](bench/src/com/minidynamo/bench/ChaosRunner.java)) with full per-replica version verification via `GET /admin/records`.

### Scenario A — Single-Node `SIGKILL`, Sloppy Quorum & Hinted Handoff

![Chaos Scenario A Timeline](docs/benchmarks/chaos_timeline.svg)

- **Setup**: 5-node RocksDB (`N=3, R=2, W=2`), `GOSSIP_INTERVAL_MS=500`, `FAILURE_TIMEOUT_MS=2000`, `ANTI_ENTROPY_INTERVAL_MS=60000` (anti-entropy deliberately held back so **hinted handoff alone** drives recovery).
- **Results**:
  - **Availability during 12-second outage**: **100.00%** (`6,395 / 6,395` ops succeeded, `0` HTTP 503s, `0` errors).
  - **Failure detection**: `node2` killed via `SIGKILL` at `t=6s`; gossip detected `DEAD` by `t=9s` (`~3–4s`), causing only a brief `p99` ripple (`15.1 ms`).
  - **Hinted handoff**: Sloppy quorum routed writes to healthy substitutes and coalesced `1,676` hint writes into **149 unique `(owner, key)` pending hints**. Upon `node2` restart at `t=18s` (healthy in `2,717 ms`), **all 149 hints drained to `0` in `1,013 ms`** (`157` total deliveries).
  - **Post-recovery verification**: **0 lost acknowledged keys**, **100.00% replica convergence (`250 / 250` keys)** holding identical `(lamportTs, coordinatorId, deleted, valueHash)` across all 3 intended replicas.

### Scenario B — 3-vs-2 Asymmetric Network Partition & Merkle-Tree Anti-Entropy

- **Setup**: 5-node RocksDB partitioned into Majority `{node1, node2, node3}` vs. Minority `{node4, node5}` (`CHAOS_ENABLED=true`). Concurrent overlapping writes issued to both sides (`keys 0..79` on majority, `keys 50..99` on minority). `HINT_RETENTION_MS=4000` with a `5 s` wait before healing so hints **expire**, forcing **Merkle-tree anti-entropy** (`ANTI_ENTROPY_INTERVAL_MS=1000`) to perform 100% of reconciliation.

| Metric | `(N=3, R=2, W=2)` | `(N=3, R=1, W=1)` |
|---|---:|---:|
| **Majority `{1,2,3}` Write Availability** | 100.0% (`80/80`) | 100.0% (`80/80`) |
| **Minority `{4,5}` Write Availability** | 100.0% (`50/50`) *(AP sloppy quorum)* | 100.0% (`50/50`) |
| **Majority Fresh Reads (`keys 0..49`)** | 100.0% (`50/50`) | 100.0% (`50/50`) |
| **Minority Stale Read Rate (`keys 0..49`)** | **100.0% (`49/49` readable)** | **100.0% (`31/31` readable; 19 HTTP 404)** |
| **Pre-Heal Replica Convergence** | 3.0% (`97/100` diverged) | 11.0% (`89/100` diverged) |
| **Post-Heal Replica Convergence** | **100.0% (`100/100` identical LWW)** | **100.0% (`100/100` identical LWW)** |
| **Anti-Entropy Convergence Time** | **1,659 ms** | **1,111 ms** |
| **Merkle Buckets Synced / Keys Repaired** | 188 buckets / 191 repairs | 215 buckets / 223 repairs |

> **Honest CAP tradeoff documented:** Because `mini-dynamo` implements Dynamo's **AP sloppy quorum** (rather than Raft/Paxos majority consensus), even a 2-node minority can satisfy `W=2` and `R=2` during a 3-vs-2 split. That preserves **100% availability on both sides**, at the explicit cost of **100% stale reads on the minority for majority-updated keys** and silent LWW tiebreak overwrite of concurrent partition writes upon healing. Under `(R=1, W=1)`, 19 pre-partition keys weren't even present on `{4,5}` yet (returning 404 on the minority), illustrating why `R+W > N` is enforced by default.

### Scenario C — Rolling Restart & RocksDB Crash Durability

- **Setup**: 5-node RocksDB (`N=3, R=2, W=2`), 500 durable keys written, then all 5 nodes sequentially stopped (`SIGTERM`) and restarted (`node1 → node2 → node3 → node4 → node5`, total `28.5 s`) under continuous live read traffic.
- **Results**:
  - **Live read availability during rolling restarts**: **100.00%** (`11,451 / 11,451` ok, `0` failures).
  - **Data loss**: **0.0%** (`500 / 500` durable keys verified byte-for-byte intact).
  - **Post-restart replica convergence**: **100.0%**.

### Scenario D — Straggler Latency & Jitter Injection (`60 ms + 20 ms` on `node5`)

- Injecting `60 ms` base latency + `20 ms` jitter onto `node5`'s outbound peer RPCs across all 5 coordinators kept cluster median latency unaffected (`p50 = 2.88 ms` under `R=2, W=2`; `p50 = 2.80 ms` under `R=3, W=1`) while shifting `p95` right onto the injected delay band (`78.98 ms` / `81.79 ms`) for the ~20% of client traffic coordinated directly by the degraded node.

---

## 6. Reproducing Every Result

```bash
# Build & run all unit + RocksDB optimization + observability + Testcontainers tests
make build

# Run full 18-scenario benchmark matrix (outputs docs/benchmarks/optimized/)
make bench

# Run steady-state 15s-warmup storage/quorum/scaling study (outputs docs/benchmarks/warm-study/)
make bench-warm

# Run automated 5-node Chaos & Convergence suite (outputs docs/benchmarks/chaos/)
make chaos

# Regenerate all 4 SVG charts in docs/benchmarks/
make charts
```
