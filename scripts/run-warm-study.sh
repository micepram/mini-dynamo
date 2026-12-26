#!/usr/bin/env bash
# Steady-state (15s C2 JIT warmup) study for storage engines, quorum matrix, and 3-vs-5-node scaling.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="$ROOT_DIR/docs/benchmarks/warm-study"
CSV_FILE="$OUT_DIR/results.csv"

JDK21_BREW="/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"
export JAVA_HOME="${JAVA_HOME:-$([ -d "$JDK21_BREW" ] && echo "$JDK21_BREW" || /usr/libexec/java_home -v 21)}"

WARMUP_SEC=15
DURATION_SEC=12
KEYSPACE=2000

mkdir -p "$OUT_DIR/raw"
rm -f "$CSV_FILE"

BENCH_CP="$(cd "$ROOT_DIR" && ./gradlew -q printBenchClasspath)"
BENCH_RUN() {
  # shellcheck disable=SC2086
  "$JAVA_HOME/bin/java" -cp "$BENCH_CP" com.minidynamo.bench.BenchmarkRunner $*
}

cleanup() {
  "$ROOT_DIR/scripts/cluster-local.sh" down >/dev/null 2>&1 || true
}
trap cleanup EXIT

run_case() {
  local label="$1"
  shift
  BENCH_RUN \
    "--phase=warm-study" \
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

echo "=== Warm Study: Storage Engines (3-node, YCSB-A, c=32, N=3 R=2 W=2) ==="
NODES=3 STORAGE_ENGINE=inmemory MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "inmem3_ycsba_c32" --targets="$TARGETS3" --storage-engine=inmemory --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

NODES=3 STORAGE_ENGINE=rocksdb ROCKSDB_SYNC=false MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "rocksdb3_ycsba_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

NODES=3 STORAGE_ENGINE=rocksdb ROCKSDB_SYNC=true MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "rocksdb3_sync_ycsba_c32" --targets="$TARGETS3" --storage-engine=rocksdb --rocksdb-sync=true --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

echo "=== Warm Study: Quorum Matrix (3-node RocksDB, YCSB-A, c=32) ==="
NODES=3 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=1 MINIDYNAMO_W=1 ALLOW_NON_OVERLAPPING_QUORUM=true "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "quorum_n3_r1_w1_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=1 --w=1 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

NODES=3 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=3 MINIDYNAMO_W=1 "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "quorum_n3_r3_w1_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=3 --w=1 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

NODES=3 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=1 MINIDYNAMO_W=3 "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "quorum_n3_r1_w3_c32" --targets="$TARGETS3" --storage-engine=rocksdb --n=3 --r=1 --w=3 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
"$ROOT_DIR/scripts/cluster-local.sh" down

echo "=== Warm Study: 5-node RocksDB (N=3,R=2,W=2, YCSB-A, c=32 & c=64) ==="
NODES=5 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 "$ROOT_DIR/scripts/cluster-local.sh" up
run_case "rocksdb5_ycsba_c32" --targets="$TARGETS5" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=32 --value-bytes=256 --preload=true
run_case "rocksdb5_ycsba_c64" --targets="$TARGETS5" --storage-engine=rocksdb --n=3 --r=2 --w=2 --workload=ycsb-a --distribution=uniform --concurrency=64 --value-bytes=256
"$ROOT_DIR/scripts/cluster-local.sh" down

echo "=== Warm study complete! Results saved to $CSV_FILE ==="
