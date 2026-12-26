#!/usr/bin/env bash
# Manages a real multi-JVM mini-dynamo cluster on 127.0.0.1:8081..808N using the built bootJar.
# Each node runs as an independent JVM process (-Xms256m -Xmx512m) with its own RocksDB dir and TCP port.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
JDK21_BREW="/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"
JAVA_HOME="${JAVA_HOME:-$([ -d "$JDK21_BREW" ] && echo "$JDK21_BREW" || /usr/libexec/java_home -v 21)}"
JAVA_BIN="$JAVA_HOME/bin/java"
JAR_PATH="$ROOT_DIR/build/libs/mini-dynamo-0.1.0-SNAPSHOT.jar"

STATE_DIR="${CLUSTER_STATE_DIR:-/tmp/minidynamo-local-cluster}"
NODES="${NODES:-3}"
STORAGE_ENGINE="${STORAGE_ENGINE:-rocksdb}"
ROCKSDB_SYNC="${ROCKSDB_SYNC:-false}"
MINIDYNAMO_N="${MINIDYNAMO_N:-3}"
MINIDYNAMO_R="${MINIDYNAMO_R:-2}"
MINIDYNAMO_W="${MINIDYNAMO_W:-2}"
ALLOW_NON_OVERLAPPING_QUORUM="${ALLOW_NON_OVERLAPPING_QUORUM:-false}"
GOSSIP_INTERVAL_MS="${GOSSIP_INTERVAL_MS:-1000}"
ANTI_ENTROPY_INTERVAL_MS="${ANTI_ENTROPY_INTERVAL_MS:-1000}"
FAILURE_TIMEOUT_MS="${FAILURE_TIMEOUT_MS:-5000}"
HINT_RETENTION_MS="${HINT_RETENTION_MS:-3600000}"
CHAOS_ENABLED="${CHAOS_ENABLED:-false}"
CLEAN_DATA="${CLEAN_DATA:-true}"

build_seeds() {
  local seeds=""
  for i in $(seq 1 "$NODES"); do
    local port=$((8080 + i))
    seeds="${seeds}${seeds:+,}127.0.0.1:${port}"
  done
  echo "$seeds"
}

start_node() {
  local idx="$1"
  local port=$((8080 + idx))
  local seeds
  seeds="$(build_seeds)"
  mkdir -p "$STATE_DIR/logs" "$STATE_DIR/pids" "$STATE_DIR/data"

  NODE_ID="node${idx}" \
  ADVERTISE_HOST="127.0.0.1" \
  SERVER_PORT="$port" \
  SEEDS="$seeds" \
  DATA_DIR="$STATE_DIR/data" \
  STORAGE_ENGINE="$STORAGE_ENGINE" \
  ROCKSDB_SYNC="$ROCKSDB_SYNC" \
  MINIDYNAMO_N="$MINIDYNAMO_N" \
  MINIDYNAMO_R="$MINIDYNAMO_R" \
  MINIDYNAMO_W="$MINIDYNAMO_W" \
  ALLOW_NON_OVERLAPPING_QUORUM="$ALLOW_NON_OVERLAPPING_QUORUM" \
  GOSSIP_INTERVAL_MS="$GOSSIP_INTERVAL_MS" \
  ANTI_ENTROPY_INTERVAL_MS="$ANTI_ENTROPY_INTERVAL_MS" \
  FAILURE_TIMEOUT_MS="$FAILURE_TIMEOUT_MS" \
  HINT_RETENTION_MS="$HINT_RETENTION_MS" \
  CHAOS_ENABLED="$CHAOS_ENABLED" \
  nohup "$JAVA_BIN" -Xms256m -Xmx512m -jar "$JAR_PATH" \
    >"$STATE_DIR/logs/node${idx}.log" 2>&1 &
  echo $! >"$STATE_DIR/pids/node${idx}.pid"
}

wait_node_up() {
  local idx="$1"
  local port=$((8080 + idx))
  for _ in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:${port}/actuator/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: node${idx} on port ${port} failed to become healthy" >&2
  tail -n 40 "$STATE_DIR/logs/node${idx}.log" >&2 || true
  return 1
}

stop_node() {
  local idx="$1"
  local sig="${2:-TERM}"
  local pidfile="$STATE_DIR/pids/node${idx}.pid"
  if [ -f "$pidfile" ]; then
    local pid
    pid="$(cat "$pidfile")"
    if kill -0 "$pid" 2>/dev/null; then
      kill -"$sig" "$pid" 2>/dev/null || true
      for _ in $(seq 1 30); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
      done
      kill -9 "$pid" 2>/dev/null || true
    fi
    rm -f "$pidfile"
  fi
}

cmd="${1:-}"
case "$cmd" in
  up)
    if [ ! -f "$JAR_PATH" ]; then
      echo "ERROR: $JAR_PATH not found. Run 'make build' first." >&2
      exit 1
    fi
    "$0" down >/dev/null 2>&1 || true
    if [ "$CLEAN_DATA" = "true" ]; then
      rm -rf "$STATE_DIR"
    fi
    mkdir -p "$STATE_DIR/logs" "$STATE_DIR/pids" "$STATE_DIR/data"
    cat >"$STATE_DIR/cluster.env" <<EOF
NODES=$NODES
STORAGE_ENGINE=$STORAGE_ENGINE
ROCKSDB_SYNC=$ROCKSDB_SYNC
MINIDYNAMO_N=$MINIDYNAMO_N
MINIDYNAMO_R=$MINIDYNAMO_R
MINIDYNAMO_W=$MINIDYNAMO_W
ALLOW_NON_OVERLAPPING_QUORUM=$ALLOW_NON_OVERLAPPING_QUORUM
GOSSIP_INTERVAL_MS=$GOSSIP_INTERVAL_MS
ANTI_ENTROPY_INTERVAL_MS=$ANTI_ENTROPY_INTERVAL_MS
FAILURE_TIMEOUT_MS=$FAILURE_TIMEOUT_MS
HINT_RETENTION_MS=$HINT_RETENTION_MS
CHAOS_ENABLED=$CHAOS_ENABLED
EOF
    for i in $(seq 1 "$NODES"); do
      start_node "$i"
    done
    for i in $(seq 1 "$NODES"); do
      wait_node_up "$i"
    done
    # Allow one gossip interval so every node sees all peers ALIVE.
    sleep 1.2
    echo "Started ${NODES}-node cluster (${STORAGE_ENGINE}, N=${MINIDYNAMO_N}, R=${MINIDYNAMO_R}, W=${MINIDYNAMO_W}, sync=${ROCKSDB_SYNC}) on 8081..$((8080 + NODES))"
    ;;
  down)
    if [ -d "$STATE_DIR/pids" ]; then
      for f in "$STATE_DIR"/pids/node*.pid; do
        [ -e "$f" ] || continue
        idx="${f##*node}"
        idx="${idx%.pid}"
        stop_node "$idx" TERM
      done
    fi
    ;;
  kill-node)
    idx="${2:?usage: cluster-local.sh kill-node <idx> [KILL|TERM]}"
    sig="${3:-KILL}"
    stop_node "$idx" "$sig"
    ;;
  start-node)
    idx="${2:?usage: cluster-local.sh start-node <idx>}"
    if [ -f "$STATE_DIR/cluster.env" ]; then
      # shellcheck disable=SC1091
      source "$STATE_DIR/cluster.env"
    fi
    start_node "$idx"
    wait_node_up "$idx"
    ;;
  *)
    echo "Usage: $0 {up|down|kill-node <idx> [sig]|start-node <idx>}" >&2
    exit 1
    ;;
esac
