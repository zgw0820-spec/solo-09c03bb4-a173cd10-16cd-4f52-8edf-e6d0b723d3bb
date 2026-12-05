#!/usr/bin/env bash
# 无 Docker 本地演示:启动 probe1、probe2(UDP 15683/15684)与网关(8000)。
# Ctrl-C 结束全部进程。
set -euo pipefail
cd "$(dirname "$0")/.."

PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null || true; }
trap cleanup EXIT INT TERM

PROBE_NAME=probe1 INITIAL_TEMP=21.5 COAP_PORT=15683 \
  python3 probe/app/probe_server.py &
PIDS+=($!)
PROBE_NAME=probe2 INITIAL_TEMP=24.0 COAP_PORT=15684 \
  python3 probe/app/probe_server.py &
PIDS+=($!)

(
  cd gateway/app
  PROBES="probe1=127.0.0.1:15683;probe2=127.0.0.1:15684" IDLE_TIMEOUT=3 \
    python3 -m uvicorn main:app --host 127.0.0.1 --port 8000
) &
PIDS+=($!)

echo "探头: udp/15683, udp/15684;网关: http://127.0.0.1:8000 (Ctrl-C 结束)"
wait
