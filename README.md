<div align="center">

# mini-dynamo

**A masterless, Dynamo-inspired distributed key-value store in Java 21 — backed by RocksDB, benchmarked with `HdrHistogram`, and verified under automated 5-node chaos.**

[![Java 21](https://img.shields.io/badge/Java-21%20Virtual%20Threads-orange?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot 3.4](https://img.shields.io/badge/Spring%20Boot-3.4-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![RocksDB](https://img.shields.io/badge/Storage-RocksDB%20JNI-blue)](https://rocksdb.org/)
[![Prometheus](https://img.shields.io/badge/Metrics-Micrometer%20%2F%20Prometheus-E6522C?logo=prometheus&logoColor=white)](https://prometheus.io/)
[![Tests](https://img.shields.io/badge/Tests-79%20Passing%20%2B%20Chaos%20Suite-brightgreen)](#verified-under-chaos)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

[**Performance & Optimizations**](#-performance--systems-engineering) · [**Chaos & Convergence**](#-verified-under-chaos) · [**Architecture**](#-architecture) · [**60-Second Quickstart**](#-60-second-quickstart) · [**Full Benchmark Report**](BENCHMARKS.md)

</div>

---

<table>
<tr>
<td align="center" width="20%"><h3>11,351 ops/s</h3><sub>Peak 3-Node YCSB-A<br/><b>0.0% errors</b> · 2.35ms p50</sub></td>
<td align="center" width="20%"><h3>16.1× / 30.3×</h3><sub>Throughput ↑ / p99 ↓<br/>at <code>c=64</code> after profiling</sub></td>
<td align="center" width="20%"><h3>100.0%</h3><sub>Availability through<br/>live <code>SIGKILL</code> outage</sub></td>
<td align="center" width="20%"><h3>1.01 s / 1.66 s</h3><sub>Hinted handoff drain /<br/>Merkle partition heal</sub></td>
<td align="center" width="20%"><h3>0% Loss</h3><sub>500/500 RocksDB keys<br/>across 5-node restart</sub></td>
</tr>
</table>

Most open-source implementations of the [Amazon Dynamo paper (SOSP 2007)](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) stop once a 3-node happy-path `curl` works. **mini-dynamo** goes all the way through **production systems engineering**:

- **Zero single point of failure:** Every node runs identical code—any node can coordinate reads, writes, and deletes over a consistent-hash ring (`128` vnodes/node) with tunable `(N, R, W)` quorums.
- **Full Dynamo resilience stack:** Push-pull gossip failure detection (`ALIVE → SUSPECT → DEAD`), sloppy quorum fallback, coalesced hinted handoff, asynchronous read repair, 256-bucket Merkle-tree anti-entropy, and tombstone GC.
- **Profiled & optimized under real contention:** Every claim below is backed by reproducible Java 21 `HdrHistogram` benchmarks (`make bench`) and a 5-node fault-injection suite (`make chaos`) with raw CSV/JSON artifacts checked into [`docs/benchmarks/`](docs/benchmarks/).

---

## ⚡ Performance & Systems Engineering

### From 70% Failure Collapse to 11,351 ops/s with Zero Errors

Under moderate concurrency (`c = 32..64` workers on a 3-node RocksDB cluster, `N=3 R=2 W=2`), the initial implementation **collapsed**—hitting `70.1%` client failures and `829 ms` p99 latency. Profiling node telemetry and logs exposed **four compounding production bottlenecks**, each systematically eliminated:

| # | Bottleneck Caught in Baseline | Root Cause | Optimization Shipped |
|---|---|---|---|
| **1** | **Up to 75% socket / 503 errors at `c ≥ 32`** | `SimpleClientHttpRequestFactory` (`HttpURLConnection`) caps keep-alive reuse at 5 sockets/peer, exhausting loopback ephemeral ports (`TIME_WAIT`) under high fan-out | Replaced with **Apache HttpClient 5** `PoolingHttpClientConnectionManager` (`maxConnTotal=512`, `maxConnPerRoute=128`, LIFO reuse) |
| **2** | **829 ms p99 / 1.52 s p99.9 queuing** | Shared `Executors.newFixedThreadPool(16)` starved foreground quorum fan-out behind slow RPCs and background read-repair bursts | Upgraded to **Java 21 Virtual Threads** (`spring.threads.virtual.enabled=true` + virtual-thread coordinator fan-out) + isolated bounded `readRepairExecutor` |
| **3** | **False `ALIVE → SUSPECT → DEAD` flapping under load** | Spring's default 1-thread `scheduling-1` ran full-store RocksDB anti-entropy scans (`N−1` scans/sec) on the same thread as `GossipService`, stalling heartbeats by 5+ seconds | Isolated **4-thread `TaskScheduler`** + single-snapshot anti-entropy rounds + **zero-copy `O(log V)` `HashRing`** with `ThreadLocal` SHA-256 |
| **4** | **261 ops/s ceiling under `ROCKSDB_SYNC=true`** | Global `synchronized` lock on `RocksDbStorageEngine.merge()` + Jackson/Base64 serialization serialized every read-modify-write and disk `fsync` | **256-way key-striped `ReentrantLock`** (unlocking RocksDB WAL group commit) + **compact binary record codec** (with JSON backward compatibility) |

<p align="center">
  <img src="docs/benchmarks/before_after_optimization.svg" alt="Baseline vs Optimized Throughput and p99 Latency" width="100%" />
</p>

| Workload (`3-Node`, `N=3 R=2 W=2`, Apple M3 8-core, JDK 21) | Baseline (OK ops/s · p99 · Err%) | Optimized (OK ops/s · p99 · Err%) | Impact |
|---|---|---|---|
| **YCSB-A 50/50 Uniform (`c=32`, 256B)** | 4,803 ops/s · 27.7 ms · 16.4% err | **11,351 ops/s · 10.7 ms · 0.0% err** | **2.4× throughput** · **28× lower p99.9** |
| **YCSB-A 50/50 Uniform (`c=64`, 256B)** | 682 ops/s · 829.4 ms · 70.1% err | **10,965 ops/s · 27.4 ms · 0.0% err** | **16.1× throughput** · **30.3× lower p99** |
| **Write-Only 100% PUT (`c=32`, 256B)** | 573 ops/s · 411.1 ms · 73.4% err | **8,808 ops/s · 22.4 ms · 0.0% err** | **15.4× throughput** · **18.3× lower p99** |
| **YCSB-B 95/5 Uniform (`c=32`, 256B)** | 506 ops/s · 488.2 ms · 75.0% err | **10,765 ops/s · 11.6 ms · 0.0% err** | **21.3× throughput** · **42.2× lower p99** |
| **YCSB-B 95/5 Zipfian `s=0.99` (`c=32`)** | 5,431 ops/s · 22.9 ms · 15.1% err | **11,205 ops/s · 11.8 ms · 0.0% err** | **2.1× throughput** · **11.9× lower p99.9** |
| **YCSB-A 4 KB Payload (`c=32`)** | 556 ops/s · 341.5 ms · 69.8% err | **7,515 ops/s · 26.3 ms · 0.0% err** | **13.5× throughput** · **13.0× lower p99** |
| **In-Memory Engine (`c=64`)** | 236 ops/s · 1,185.8 ms · 84.3% err | **4,939 ops/s · 71.7 ms · 0.0% err** | **20.9× throughput** · **16.5× lower p99** |
| **RocksDB `fsync` WAL (`c=32`)** | 261 ops/s · 363.0 ms · 0.04% err | **1,018 ops/s · 122.6 ms · 0.0% err** | **3.9× throughput** (WAL group commit) |

<details>
<summary><b>📊 View Concurrency Scaling (`c = 1 → 128`) & Quorum / Durability Tradeoff Charts</b></summary>
<br/>

<p align="center">
  <img src="docs/benchmarks/throughput_latency.svg" alt="Throughput and Latency Scaling vs Concurrency" width="100%" />
</p>

<p align="center">
  <img src="docs/benchmarks/quorum_tradeoffs.svg" alt="Quorum Matrix and Storage Durability Tradeoffs" width="100%" />
</p>

- **Classic Dynamo Quorum Inversion** (15s steady-state warmup, `c=32`, 3-node RocksDB):
  - `(R=3, W=1)` delivers **`1.89 ms` median writes** vs `6.63 ms` reads (**3.5× write-fast**).
  - `(R=1, W=3)` cleanly inverts to **`2.42 ms` median reads** vs `7.38 ms` writes (**3.1× read-fast**).
- **Durability Cost:** Async-WAL RocksDB (`6,147 ops/s`, `2.18 ms` p50) matches In-Memory (`5,399 ops/s`, `1.86 ms` p50) because HTTP/JSON RPCs dominate over ~µs local storage; enabling per-write `ROCKSDB_SYNC=true` shifts the bottleneck to NVMe `fsync` (`914 ops/s`, a **6.7× throughput tradeoff**).

See [`BENCHMARKS.md`](BENCHMARKS.md) for all 18 raw benchmark tables, hardware details, and low-concurrency (`c=1`) fixed-overhead analysis.
</details>

---

## 🔥 Verified Under Chaos

Instead of hand-waving fault tolerance, `make chaos` launches live **5-node RocksDB clusters** (`N=3, R=2, W=2`) and injects `SIGKILL`, asymmetric network partitions, rolling restarts, and straggler jitter—then audits every replica's `(lamportTs, coordinatorId, deleted, valueHash)` via `/admin/records`.

<p align="center">
  <img src="docs/benchmarks/chaos_timeline.svg" alt="Chaos Scenario A: Single-Node SIGKILL and Hinted Handoff Timeline" width="100%" />
</p>

| Automated Chaos Scenario (`5-Node RocksDB`) | Availability | Data Integrity | Measured Recovery & Tradeoffs |
|---|---|---|---|
| **A · Single-Node `SIGKILL` + Hinted Handoff** *(anti-entropy disabled to isolate hints)* | **100.0%** (`6,395/6,395` ok during outage) | **0** lost acked keys | Gossip marks `node2` `DEAD` in ~3s; 1,676 hint writes coalesce to **149 unique hints**, draining to `0` in **1,013 ms** on restart (**100% `250/250` convergence**) |
| **B1 · 3-vs-2 Partition + Merkle Anti-Entropy** *(`R=2, W=2`, hints deliberately expired)* | **100.0%** majority & minority | **0** unmerged keys | **100% minority stale reads** during split *(honest AP sloppy-quorum tradeoff)*; pre-heal `3.0%` → **100.0% (`100/100` LWW)** in **1,659 ms** (`188` Merkle buckets, `191` repairs) |
| **B2 · 3-vs-2 Partition (`R=1, W=1`)** *(non-overlapping eventual quorum)* | **100.0%** majority & minority | **0** unmerged keys | `100%` minority stale reads + 19 pre-partition 404s; converges `11.0%` → **100.0%** in **1,111 ms** (`215` buckets, `223` repairs) |
| **C · Full 5-Node Rolling Restart** *(sequential `SIGTERM` → restart under live load)* | **100.0%** (`11,451/11,451` ok) | **0.0% loss** (`500/500` byte-exact) | All 5 nodes restarted in `28.5 s` with **100.0% replica convergence** |

> **Honest Design Tradeoffs:** `mini-dynamo` faithfully implements Dynamo's **AP** model (sloppy quorum + Lamport LWW) rather than Raft/Paxos linearizability. During a 3-vs-2 partition, the 2-node minority remains writable and readable—explicitly trading away freshness (serving stale pre-partition reads) and discarding concurrent-write losers via deterministic `(lamportTs, coordinatorId)` tiebreak upon healing. Read [`DESIGN.md`](DESIGN.md) for full tradeoff notes.

---

## 🏗 Architecture

```mermaid
flowchart LR
    Client["Client / HdrHistogram Bench"] -->|"GET / PUT / DELETE /kv/{key}"| Coord["Any Node (Coordinator)\nJava 21 Virtual Threads"]

    subgraph Ring["Masterless Consistent-Hash Ring (128 vnodes/node)"]
        Coord -->|"O(log V) preferenceList(key, N)"| R1["Replica 1 (Local / Peer)"]
        Coord -->|"Pooled HTTP/1.1 (HttpClient5)"| R2["Replica 2"]
        Coord -->|"Sloppy Quorum + Hint if DEAD"| R3["Replica 3 / Substitute"]
    end

    R1 --- S1[("RocksDB (256-Stripe Locks\n+ Binary Codec) / InMemory")]
    R2 --- S2[("RocksDB / InMemory")]
    R3 --- S3[("RocksDB + HintStore")]

    Coord -.->|"Isolated readRepairExecutor"| R2
    S3 -.->|"HintDeliveryService (on revival)"| R2
    S1 <-->|"GossipService (ALIVE/SUSPECT/DEAD)\n& 256-Bucket Merkle Anti-Entropy"| S2
    Coord -->|"Micrometer / Prometheus"| Metrics["/actuator/prometheus\n/admin/status · /admin/records"]
```

| Subsystem | Implementation | Key Properties |
|---|---|---|
| **Routing Ring** | `HashRing.java` | Pre-sorted primitive `long[]` + `Node[]` arrays, `O(log V)` binary search, `ThreadLocal` SHA-256, 128 vnodes/node |
| **Quorum Coordination** | `Coordinator.java`, `QuorumCollector.java` | Masterless any-node fan-out, early completion at `R`/`W` acks, sloppy quorum fallback |
| **Versioning & Repair** | `LamportClock.java`, `LwwResolver.java` | Causal Lamport timestamps + `coordinatorId` total order, tombstone deletes, isolated async read repair |
| **Failure Detection** | `GossipService.java`, `MembershipTable.java` | Push-pull heartbeats with incarnation-based revival and `ALIVE → SUSPECT → DEAD` aging |
| **Hinted Handoff** | `HintStore.java`, `HintDeliveryService.java` | LWW-coalesced per `(owner, key)` hints with TTL retention and automatic delivery on revival |
| **Anti-Entropy & GC** | `MerkleTree.java`, `AntiEntropyService.java`, `TombstoneGcService.java` | 256-bucket heap-array Merkle trees over co-owned ranges; root-hash short-circuit when in sync |
| **Storage Engine** | `RocksDbStorageEngine.java`, `InMemoryStorageEngine.java` | Pluggable `StorageEngine` contract; 256-stripe locks, compact binary codec, configurable `fsync` |
| **Observability** | `DynamoMetrics.java`, `AdminController.java` | Micrometer p50/p95/p99 timers, Prometheus scrape endpoint, live topology & convergence digest API |

---

## 🚀 60-Second Quickstart

**Prerequisites:** JDK 21 (auto-pinned by `Makefile` on macOS). Docker is optional (needed only for Docker Compose / `ClusterIntegrationTest`).

### 1. Build & Run All Tests
```bash
make build      # Compiles + runs 79 unit, convergence-property, RocksDB, observability & integration tests
```

### 2. Spin Up a 3-Node Cluster & Try It Live
```bash
# Option A: Docker Compose (ports 8081–8083)
make up
make demo             # PUT / GET / LWW / DELETE across coordinators
make demo-resilience  # Kill node3 -> sloppy quorum -> restart -> hinted handoff
make down

# Option B: Native local 5-node RocksDB cluster (no Docker required, ports 8081–8085)
NODES=5 STORAGE_ENGINE=rocksdb ./scripts/cluster-local.sh up
curl -X PUT -d 'hello-dynamo' http://127.0.0.1:8081/kv/greeting
curl http://127.0.0.1:8084/kv/greeting          # Read from a different coordinator
curl http://127.0.0.1:8081/admin/status | jq    # Inspect ring, hints, RocksDB stats & counters
curl http://127.0.0.1:8081/actuator/prometheus | grep minidynamo_
./scripts/cluster-local.sh down
```

### 3. Reproduce Every Benchmark, Chaos Run & Chart
```bash
make bench        # Full 18-scenario Java 21 HdrHistogram matrix -> docs/benchmarks/optimized/
make bench-warm   # 15s-warmup quorum matrix & storage durability study -> docs/benchmarks/warm-study/
make chaos        # Automated 5-node RocksDB Chaos & Convergence suite -> docs/benchmarks/chaos/
make charts       # Regenerates all 4 SVG charts in docs/benchmarks/ (requires Python 3 + matplotlib)
```

---

## 🔌 API & Configuration

| Endpoint | Description |
|---|---|
| `PUT /kv/{key}` | Write raw byte payload (`200 OK`, `503` if `W` quorum unreachable) |
| `GET /kv/{key}` | LWW-resolved read (`200 OK`, `404` if absent/tombstoned, `503` if `R` unreachable) |
| `DELETE /kv/{key}` | Writes LWW tombstone (`200 OK`, `503` if `W` unreachable) |
| `GET /admin/status` | Live node ID, `(N, R, W)`, membership table, pending hints, RocksDB stats & metric counters |
| `GET /admin/records?prefix=...` | Per-key `(lamportTs, coordinatorId, deleted, valueHash)` digest for convergence audits |
| `GET /actuator/prometheus` | Prometheus metrics (`minidynamo_requests_seconds`, `minidynamo_replica_rpc_seconds`, hints, gossip, anti-entropy) |

<details>
<summary><b>⚙️ Environment Variables & Docker Bench Profiles</b></summary>
<br/>

All settings bind cleanly through [`MiniDynamoProperties.java`](src/main/java/com/minidynamo/config/MiniDynamoProperties.java):

| Variable | Default | Description |
|---|---|---|
| `NODE_ID` | *(required)* | Unique node identifier & LWW tiebreak ID |
| `ADVERTISE_HOST` | `NODE_ID` | Routable host/IP advertised in gossip (useful for multi-JVM `127.0.0.1` runs) |
| `SEEDS` | `""` | Comma-separated `host:port` seed nodes |
| `MINIDYNAMO_N` / `R` / `W` | `3` / `2` / `2` | Replication factor and read/write quorum sizes |
| `ALLOW_NON_OVERLAPPING_QUORUM` | `false` | Allows `R + W <= N` (e.g., `(3,1,1)` eventual consistency benchmarks) |
| `STORAGE_ENGINE` | `rocksdb` | `rocksdb` or `inmemory` |
| `ROCKSDB_SYNC` | `false` | Enables `fsync` per write on RocksDB WAL |
| `GOSSIP_INTERVAL_MS` / `FAILURE_TIMEOUT_MS` | `1000` / `5000` | Gossip cadence and `ALIVE → SUSPECT → DEAD` timeout |
| `ANTI_ENTROPY_INTERVAL_MS` | `1000` | Merkle-tree reconciliation interval |
| `HINT_RETENTION_MS` / `TOMBSTONE_GC_MS` | `1h` / `24h` | Hinted handoff TTL and tombstone garbage collection window |
| `CHAOS_ENABLED` | `false` | Enables `/admin/chaos/partition` and `/admin/chaos/heal` fault-injection APIs |

**Persistent-volume Docker Compose profiles** (`docker-compose.bench.yml`):
```bash
docker compose -f docker-compose.bench.yml --profile rocksdb3 up --build -d   # 3-node RocksDB
docker compose -f docker-compose.bench.yml --profile rocksdb5 up --build -d   # 5-node RocksDB
```
</details>

---

## 📚 Documentation & Roadmap

- **[`BENCHMARKS.md`](BENCHMARKS.md)** — Full 18-scenario benchmark matrix, bottleneck profiling writeup, quorum/durability tradeoffs, and chaos suite results.
- **[`DESIGN.md`](DESIGN.md)** — Architectural decisions: LWW vs. vector clocks, sloppy quorum divergence, Merkle anti-entropy, and tombstone GC semantics.
- **[`docs/spec.md`](docs/spec.md)** — Original tiered implementation specification (Tiers 0–4 complete).

**Planned Next Steps:**
- [ ] Optional gRPC / Protobuf internal transport behind `InternalTransport` (benchmarking HTTP/1.1 JSON vs. HTTP/2 Protobuf)
- [ ] Incremental Merkle trees (avoiding full-store rebuilds at 1M+ keys)
- [ ] Pluggable Dotted Version Vectors (DVV) mode for client-side sibling reconciliation
- [ ] Persistent RocksDB-backed hint store for holder-crash durability
