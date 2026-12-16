#!/usr/bin/env bash
# Starts a local cluster in the background.
# Usage: scripts/start_cluster.sh [3|5] [build_dir]
set -euo pipefail

COUNT="${1:-3}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="${2:-$ROOT/build}"
case "$BUILD_DIR" in /*) ;; *) BUILD_DIR="$ROOT/$BUILD_DIR" ;; esac
cd "$ROOT"

if [ ! -x "$BUILD_DIR/kvnode" ]; then
  echo "error: $BUILD_DIR/kvnode not found. Build first: cmake -S . -B build && cmake --build build -j" >&2
  exit 1
fi

mkdir -p logs data
NODES=(a b c d e)
for ((i = 0; i < COUNT; i++)); do
  name="${NODES[$i]}"
  nohup "$BUILD_DIR/kvnode" --config "$ROOT/config/node_${name}.conf" \
    > "$ROOT/logs/node_${name}.log" 2>&1 &
  pid=$!
  echo "$pid" > "$ROOT/logs/node_${name}.pid"
  echo "started node ${name^^} (pid $pid, port $((7001 + i)))"
done

sleep 0.7
echo "cluster of $COUNT node(s) started. Try:"
echo "  $BUILD_DIR/kv_cli --port 7001 PUT user:42 alice"
echo "  $BUILD_DIR/kv_cli --port 7002 GET user:42"
echo "  scripts/stop_cluster.sh"
