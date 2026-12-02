#!/usr/bin/env bash
# 无 Docker 环境下的等价本地运行：两个 uvicorn 进程 = 两台交换机。
# Docker 环境请直接用 `docker compose up --build`。
set -euo pipefail

cd "$(dirname "$0")/.."

PYTHON="${PYTHON:-python3}"
VENV_DIR=".venv"
PYBIN="$PYTHON"

if [ ! -x "$VENV_DIR/bin/pip" ]; then
  rm -rf "$VENV_DIR"
  if "$PYTHON" -m venv "$VENV_DIR" 2>/dev/null && [ -x "$VENV_DIR/bin/pip" ]; then
    "$VENV_DIR/bin/pip" install -q -r requirements.txt
  else
    echo "提示: 无法创建 venv（缺少 ensurepip），回退到系统 Python（需已装好 requirements.txt）"
    rm -rf "$VENV_DIR"
  fi
fi
[ -x "$VENV_DIR/bin/python" ] && PYBIN="$VENV_DIR/bin/python"

mkdir -p .run

# 交换机 A：HTTP 18000 / UDP 19000
SWITCH_NAME=A HTTP_PORT=18000 UDP_HOST=127.0.0.1 UDP_PORT=19000 \
PEER_HTTP_URL=http://127.0.0.1:18001 PEER_UDP_HOST=127.0.0.1 PEER_UDP_PORT=19001 \
  "$PYBIN" -m uvicorn app.main:app --host 127.0.0.1 --port 18000 \
  > .run/switch-a.log 2>&1 &
echo $! > .run/switch-a.pid

# 交换机 B：HTTP 18001 / UDP 19001
SWITCH_NAME=B HTTP_PORT=18001 UDP_HOST=127.0.0.1 UDP_PORT=19001 \
PEER_HTTP_URL=http://127.0.0.1:18000 PEER_UDP_HOST=127.0.0.1 PEER_UDP_PORT=19000 \
  "$PYBIN" -m uvicorn app.main:app --host 127.0.0.1 --port 18001 \
  > .run/switch-b.log 2>&1 &
echo $! > .run/switch-b.pid

echo "启动中..."
for i in $(seq 1 30); do
  if curl -sf http://127.0.0.1:18000/config >/dev/null && \
     curl -sf http://127.0.0.1:18001/config >/dev/null; then
    cat <<EOF
交换机 A: http://127.0.0.1:18000/docs  (UDP 127.0.0.1:19000)
交换机 B: http://127.0.0.1:18001/docs  (UDP 127.0.0.1:19001)
停止:     bash scripts/stop_local.sh
自动演练: python3 -I scripts/drill.py
EOF
    exit 0
  fi
  sleep 0.5
done
echo "启动超时，请查看 .run/switch-*.log" >&2
exit 1
