#!/usr/bin/env bash
# Runs the full automated Chaos & Jepsen-style Convergence Suite on a 5-node RocksDB cluster.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="$ROOT_DIR/docs/benchmarks/chaos"

JDK21_BREW="/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"
export JAVA_HOME="${JAVA_HOME:-$([ -d "$JDK21_BREW" ] && echo "$JDK21_BREW" || /usr/libexec/java_home -v 21)}"

mkdir -p "$OUT_DIR"

echo "=== Compiling bootJar and chaos harness ==="
(cd "$ROOT_DIR" && ./gradlew bootJar compileBenchJava --no-daemon -x test >/dev/null)
BENCH_CP="$(cd "$ROOT_DIR" && ./gradlew -q printBenchClasspath)"

cleanup() {
  "$ROOT_DIR/scripts/cluster-local.sh" down >/dev/null 2>&1 || true
}
trap cleanup EXIT

run_chaos() {
  # shellcheck disable=SC2086
  "$JAVA_HOME/bin/java" -cp "$BENCH_CP" com.minidynamo.bench.ChaosRunner \
    "--out-dir=$OUT_DIR" \
    "--cluster-script=$ROOT_DIR/scripts/cluster-local.sh" \
    "$@"
}

echo ""
echo "=== [1/5] Scenario A: Single-Node SIGKILL & Hinted Handoff Recovery (5-node RocksDB, N=3 R=2 W=2) ==="
# Long anti-entropy interval isolates hinted handoff as the recovery mechanism.
NODES=5 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  GOSSIP_INTERVAL_MS=500 FAILURE_TIMEOUT_MS=2000 ANTI_ENTROPY_INTERVAL_MS=60000 \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_chaos --scenario=scenario-a
"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [2/5] Scenario B1: 3-vs-2 Network Partition & Merkle Anti-Entropy (N=3, R=2, W=2) ==="
# Short hint retention (4s) forces hints to expire during partition so Merkle anti-entropy must converge!
NODES=5 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  GOSSIP_INTERVAL_MS=500 FAILURE_TIMEOUT_MS=1500 ANTI_ENTROPY_INTERVAL_MS=1000 \
  HINT_RETENTION_MS=4000 CHAOS_ENABLED=true \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_chaos --scenario=scenario-b --r=2 --w=2 --tag=r2w2
"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [3/5] Scenario B2: 3-vs-2 Network Partition & Merkle Anti-Entropy (N=3, R=1, W=1) ==="
NODES=5 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=1 MINIDYNAMO_W=1 \
  ALLOW_NON_OVERLAPPING_QUORUM=true \
  GOSSIP_INTERVAL_MS=500 FAILURE_TIMEOUT_MS=1500 ANTI_ENTROPY_INTERVAL_MS=1000 \
  HINT_RETENTION_MS=4000 CHAOS_ENABLED=true \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_chaos --scenario=scenario-b --r=1 --w=1 --tag=r1w1
"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [4/5] Scenario C: Rolling Restart & RocksDB Crash Durability (5-node RocksDB) ==="
NODES=5 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  GOSSIP_INTERVAL_MS=500 FAILURE_TIMEOUT_MS=2000 ANTI_ENTROPY_INTERVAL_MS=2000 \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_chaos --scenario=scenario-c
"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== [5/5] Scenario D: Straggler Latency/Jitter Injection (R=2,W=2 vs R=3,W=1) ==="
NODES=5 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=2 MINIDYNAMO_W=2 \
  CHAOS_ENABLED=true \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_chaos --scenario=scenario-d --r=2 --w=2 --tag=r2w2
"$ROOT_DIR/scripts/cluster-local.sh" down

NODES=5 STORAGE_ENGINE=rocksdb MINIDYNAMO_N=3 MINIDYNAMO_R=3 MINIDYNAMO_W=1 \
  CHAOS_ENABLED=true \
  "$ROOT_DIR/scripts/cluster-local.sh" up
run_chaos --scenario=scenario-d --r=3 --w=1 --tag=r3w1
"$ROOT_DIR/scripts/cluster-local.sh" down

echo ""
echo "=== Chaos & Convergence Suite Complete! Results saved in $OUT_DIR ==="
