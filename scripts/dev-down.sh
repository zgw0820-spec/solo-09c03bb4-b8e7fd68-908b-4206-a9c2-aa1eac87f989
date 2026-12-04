#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for name in gateway meter meter-a meter-b; do
  if [ -f ".run/${name}.pid" ]; then
    pid="$(cat ".run/${name}.pid")"
    kill "$pid" 2>/dev/null || true
    # 给进程一点时间退出，仍在则强杀
    for _ in $(seq 1 20); do
      if kill -0 "$pid" 2>/dev/null; then sleep 0.1; else break; fi
    done
    kill -9 "$pid" 2>/dev/null || true
    rm -f ".run/${name}.pid"
    echo "stopped ${name} (pid ${pid})"
  fi
done
echo "stopped"
