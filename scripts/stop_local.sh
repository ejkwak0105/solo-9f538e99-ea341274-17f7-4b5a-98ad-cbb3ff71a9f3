#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for s in switch-a switch-b; do
  if [ -f ".run/$s.pid" ]; then
    kill "$(cat ".run/$s.pid")" 2>/dev/null || true
    rm -f ".run/$s.pid"
  fi
done
echo "已停止本地演练进程"
