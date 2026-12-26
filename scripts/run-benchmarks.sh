#!/usr/bin/env bash
# Reproducible end-to-end benchmark matrix for mini-dynamo.
# Usage: ./scripts/run-benchmarks.sh <baseline|optimized>
set -euo pipefail

PHASE="${1:?Usage: $0 <baseline|optimized>}"
ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="$ROOT_DIR/docs/benchmarks/$PHASE"
CSV_FILE="$OUT_DIR/results.csv"

JDK21_BREW="/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"
export JAVA_HOME="${JAVA_HOME:-$([ -d "$JDK21_BREW" ] && echo "$JDK21_BREW" || /usr/libexec/java_home -v 21)}"

WARMUP_SEC="${WARMUP_SEC:-4}"
DURATION_SEC="${DURATION_SEC:-10}"
KEYSPACE="${KEYSPACE:-2000}"

mkdir -p "$OUT_DIR/raw"
rm -f "$CSV_FILE"

# Record exact hardware & JVM environment metadata for honest reproducibility.
cat >"$OUT_DIR/environment.json" <<EOF
{
  "phase": "$PHASE",
  "timestamp": "$(date -u +"%Y-%m-%dT%H:%M:%SZ")",
  "gitCommit": "$(git -C "$ROOT_DIR" rev-parse --short HEAD)",
  "cpu": "$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m)",
  "cpuCores": $(sysctl -n hw.ncpu 2>/dev/null || nproc),
  "ramBytes": $(sysctl -n hw.memsize 2>/dev/null || echo 0),
  "os": "$(uname -srm)",
  "javaVersion": "$("$JAVA_HOME/bin/java" -version 2>&1 | head -n 1 | tr -d '"')",
  "nodeJvmFlags": "-Xms256m -Xmx512m",
  "warmupSec": $WARMUP_SEC,
  "durationSec": $DURATION_SEC,
  "keyspace": $KEYSPACE
}
EOF

echo "=== Compiling bootJar and benchmark harness ==="
(cd "$ROOT_DIR" && ./gradlew bootJar compileBenchJava --no-daemon -x test >/dev/null)

BENCH_CP="$(cd "$ROOT_DIR" && ./gradlew -q printBenchClasspath 2>/dev/null || true)"
if [ -z "$BENCH_CP" ]; then
  # Resolve runtime classpath cleanly via Gradle task if helper not present
  BENCH_RUN() {
    (cd "$ROOT_DIR" && ./gradlew -q runBench --args="$*")
  }
else
  BENCH_RUN() {
    # shellcheck disable=SC2086
    "$JAVA_HOME/bin/java" -cp "$BENCH_CP" com.minidynamo.bench.BenchmarkRunner $*
  }
fi

cleanup() {
  "$ROOT_DIR/scripts/cluster-local.sh" down >/dev/null 2>&1 || true
}
trap cleanup EXIT

run_case() {
  local label="$1"
  shift
  BENCH_RUN \
    "--phase=$PHASE" \
    "--label=$label" \
    "--keys=$KEYSPACE" \
    "--warmup-sec=$WARMUP_SEC" \
    "--duration-sec=$DURATION_SEC" \
    "--out-json=$OUT_DIR/raw/${label}.json" \
    "--append-csv=$CSV_FILE" \
    "$@"
}

TARGETS3="http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083"
TARGETS5="http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083,http://127.0.0.1:8084,http://127.0.0.1:8085"

echo ""
echo "=== [1/6] 3-node RocksDB (N=3,R=2,W=2): Concurrency Sweep + Workloads + Payload ==="
NODES=3 STORAGE_ENGINE=rocksdb ROCKSDB_SYNC=false MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  "$ROOT_DIR/scripts/cluster-local.sh" up

run_case "rocksdb3_ycsba_c1"  --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=1   --value-bytes=256 --preload=true
run_case "rocksdb3_ycsba_c8"  --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=8   --value-bytes=256
run_case "rocksdb3_ycsba_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32  --value-bytes=256
run_case "rocksdb3_ycsba_c64" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=64  --value-bytes=256
run_case "rocksdb3_ycsba_c128" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=128 --value-bytes=256

run_case "rocksdb3_write100_c32"    --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=write-only --distribution=uniform --concurrency=32 --value-bytes=256
run_case "rocksdb3_ycsba_zipf_c32"  --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a     --distribution=zipfian --concurrency=32 --value-bytes=256
run_case "rocksdb3_ycsbb_unif_c32"  --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-b     --distribution=uniform --concurrency=32 --value-bytes=256
run_case "rocksdb3_ycsbb_zipf_c32"  --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-b     --distribution=zipfian --concurrency=32 --value-bytes=256
run_case "rocksdb3_ycsba_4kb_c32"   --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a     --distribution=uniform --concurrency=32 --value-bytes=4096 --key-prefix=bench4k- --preload=true

"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [2/6] 3-node In-Memory (N=3,R=2,W=2) ==="
NODES=3 STORAGE_ENGINE=inmemory MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  "$ROOT_DIR/scripts/cluster-local.sh" up

run_case "inmem3_ycsba_c32" --targets="$TARGETS3" --storage-engine=inmemory --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
run_case "inmem3_ycsba_c64" --targets="$TARGETS3" --storage-engine=inmemory --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=64 --value-bytes=256

"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [3/6] 3-node RocksDB WAL Sync (fsync per write, N=3,R=2,W=2) ==="
NODES=3 STORAGE_ENGINE=rocksdb ROCKSDB_SYNC=true MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  "$ROOT_DIR/scripts/cluster-local.sh" up

run_case "rocksdb3_sync_ycsba_c32" --targets="$TARGETS3" --storage-engine=rocksdb --rocksdb-sync=true --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true

"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [4/6] Quorum Tradeoff Sweep (3-node RocksDB, YCSB-A, c=32) ==="
# (N=3, R=1, W=1) - Eventual consistency (non-overlapping quorum)
NODES=3 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=1 MINIDYNAMO_W=1 ALLOW_NON_OVERLAPPING_QUORUM=true \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "quorum_n3_r1_w1_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=1 --w=1 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

# (N=3, R=3, W=1) - Write-optimized strong quorum
NODES=3 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=3 MINIDYNAMO_W=1 \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "quorum_n3_r3_w1_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=3 --w=1 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

# (N=3, R=1, W=3) - Read-optimized strong quorum
NODES=3 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=1 MINIDYNAMO_W=3 \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "quorum_n3_r1_w3_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=1 --w=3 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [5/6] 5-node RocksDB Cluster Scaling (N=3,R=2,W=2) ==="
NODES=5 STORAGE_ENGINE=rocksdb ROCKSDB_SYNC=false MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  "$ROOT_DIR/scripts/cluster-local.sh" up

run_case "rocksdb5_ycsba_c32" --targets="$TARGETS5" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
run_case "rocksdb5_ycsba_c64" --targets="$TARGETS5" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=64 --value-bytes=256

"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [6/6] Benchmark phase '$PHASE' complete! Results saved to $CSV_FILE ==="
