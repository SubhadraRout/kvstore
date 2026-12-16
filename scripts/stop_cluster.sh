#!/usr/bin/env bash
# Stops nodes started by scripts/start_cluster.sh (graceful SIGTERM, then cleanup).
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [ ! -d logs ]; then
  echo "no logs/ directory; nothing to stop"
  exit 0
fi

for pidfile in logs/node_*.pid; do
  [ -e "$pidfile" ] || continue
  pid="$(cat "$pidfile")"
  name="$(basename "$pidfile" .pid)"
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 30); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
    echo "stopped ${name}"
  fi
  rm -f "$pidfile"
done
