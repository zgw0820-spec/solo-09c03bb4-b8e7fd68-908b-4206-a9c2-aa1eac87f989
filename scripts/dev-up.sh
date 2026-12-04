#!/usr/bin/env bash
# 无 Docker 时的本地开发启动：用 venv 后台跑
#   - meter   : 原有多单元样例表      127.0.0.1:5020（HTTP 旧路径 + 9 号黑表）
#   - meter-a : A 线同号表（单元 1，偏移 0）  127.0.0.1:5021
#   - meter-b : B 线同号表（单元 1，偏移 100）127.0.0.1:5022（故障演练对象）
#   - gateway : FastAPI 8000 + Modbus 只读监听口 1502（映射见 config/routes.local.json）
set -euo pipefail
cd "$(dirname "$0")/.."

# 加载本地环境变量；已存在的环境变量优先
if [ -f .env ]; then
  while IFS='=' read -r key value; do
    case "$key" in ''|'#'*) continue ;; esac
    export "${key}=${!key:-$value}"
  done < .env
fi
export MODBUS_HOST="${MODBUS_HOST:-127.0.0.1}"
export MODBUS_PORT="${MODBUS_PORT:-5020}"
export TID_POOL_SIZE="${TID_POOL_SIZE:-3}"
# 新监听口默认使用本地映射（127.0.0.1:5021/5022/5020）
export METER_ROUTES_FILE="${METER_ROUTES_FILE:-config/routes.local.json}"

mkdir -p .run

start_meter() { # name port offset instance delay_ms [extra env...]
  local name="$1" port="$2" offset="$3" instance="$4" delay="$5"
  shift 5
  if [ -f ".run/${name}.pid" ] && kill -0 "$(cat ".run/${name}.pid")" 2>/dev/null; then
    echo "${name} already running (pid $(cat ".run/${name}.pid"))"
    return 0
  fi
  env METER_HOST=127.0.0.1 METER_PORT="$port" \
      METER_READING_OFFSET="$offset" METER_INSTANCE="$instance" \
      METER1_DELAY_MS="$delay" \
      "$@" \
      .venv/bin/python -m sample.meter_server > ".run/${name}.log" 2>&1 &
  echo $! > ".run/${name}.pid"
  echo "started ${name} on 127.0.0.1:${port} (offset=${offset}, pid $!)"
}

start_meter meter     "${MODBUS_PORT}" 0  "meter-old" 50
start_meter meter-a   5021              0  "line-A"    40 \
  env METER_EXCEPTION_UNIT=8 METER_EXCEPTION_CODE=2
start_meter meter-b   5022              100 "line-B"    120 \
  env METER_EXCEPTION_UNIT=8 METER_EXCEPTION_CODE=2

wait_port() { # port label
  local port="$1" label="$2"
  for _ in $(seq 1 50); do
    if python3 -c "import socket;socket.create_connection(('127.0.0.1',${port}),0.2).close()" 2>/dev/null; then
      echo "${label} port ${port} ready"
      return 0
    fi
    sleep 0.1
  done
  echo "timeout waiting for ${label} port ${port}" >&2
  return 1
}

wait_port "${MODBUS_PORT}" "meter"
wait_port 5021 "meter-a"
wait_port 5022 "meter-b"

if [ -f .run/gateway.pid ] && kill -0 "$(cat .run/gateway.pid)" 2>/dev/null; then
  echo "gateway already running (pid $(cat .run/gateway.pid))"
else
  .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000 > .run/gateway.log 2>&1 &
  echo $! > .run/gateway.pid
fi

for _ in $(seq 1 50); do
  if curl -fsS http://127.0.0.1:8000/health >/dev/null 2>&1; then
    echo "gateway ready: HTTP http://127.0.0.1:8000 ; Modbus listener 127.0.0.1:1502"
    echo "routes: ${METER_ROUTES_FILE}"
    echo "logs: .run/{gateway,meter,meter-a,meter-b}.log ; stop: ./scripts/dev-down.sh"
    echo "demo:  ./scripts/demo-listener.sh"
    exit 0
  fi
  sleep 0.1
done
echo "gateway failed to start, see .run/gateway.log" >&2
exit 1
