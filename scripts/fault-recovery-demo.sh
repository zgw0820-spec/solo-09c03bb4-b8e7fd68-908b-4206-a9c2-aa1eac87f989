#!/usr/bin/env bash
# 故障线路恢复演练：在【同一条主站 TCP 连接】上周期读虚拟表 102（B 线），
# 中途停掉 B 线样例表，观察监听口对该请求回 0x0B（另一路不受影响由
# demo-listener.sh 第 3 步与 pytest 覆盖），再恢复 B 线，确认同一主站
# 连接不重连即可重新读到 401。
#
# 用法：
#   ./scripts/fault-recovery-demo.sh            # auto：有 docker 用 compose，否则本地 venv
#   MODE=local   ./scripts/fault-recovery-demo.sh
#   MODE=compose ./scripts/fault-recovery-demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

MODE="${MODE:-auto}"
if [ "$MODE" = "auto" ]; then
  if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1 \
     && docker info >/dev/null 2>&1; then
    MODE=compose
  else
    MODE=local
  fi
fi

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
LISTENER_PORT="${LISTENER_PORT:-1502}"
INTERVAL="${INTERVAL:-0.7}"
RUN_SECONDS="${RUN_SECONDS:-45}"
LOG=".run/fault-session.jsonl"
ERR=".run/fault-session.err"
mkdir -p .run

PY="python3"
if [ -x ".venv/bin/python" ]; then PY=".venv/bin/python"; fi

say() { printf '\n\033[1;36m[fault-demo] %s\033[0m\n' "$*"; }

# 等待网关 HTTP 健康
for _ in $(seq 1 60); do
  curl -fsS "${BASE_URL}/health" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "${BASE_URL}/health" >/dev/null || { echo "gateway not up at ${BASE_URL}" >&2; exit 2; }

# 检查 jsonl 里是否出现过某种序列状态
check_log() { # expect: before-fault-ok | saw-0b | recovered
  "$PY" - "$LOG" "$1" <<'PYCHECK'
import json, sys
path, want = sys.argv[1], sys.argv[2]
rows = []
try:
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line:
            rows.append(json.loads(line))
except FileNotFoundError:
    pass
ok_rows = [r for r in rows if r.get("kind") == "ok" and r.get("value") == 401]
b_rows = [r for r in rows if r.get("exception_hex") == "0x0b"]
if want == "before-fault-ok":
    sys.exit(0 if ok_rows else 1)
if want == "saw-0b":
    sys.exit(0 if b_rows else 1)
if want == "recovered":
    # 必须先看到 0x0B，之后又出现 401 成功
    if not b_rows or not ok_rows:
        sys.exit(1)
    last_b = max(r["seq"] for r in b_rows)
    later_ok = [r for r in ok_rows if r["seq"] > last_b]
    sys.exit(0 if later_ok else 1)
PYCHECK
}

wait_state() { # state timeout_s
  local state="$1" timeout_s="$2"
  for _ in $(seq 1 "$((timeout_s * 10))"); do
    if check_log "$state" 2>/dev/null; then return 0; fi
    sleep 0.1
  done
  return 1
}

restart_meter_b_local() {
  # 与 scripts/dev-up.sh 中 meter-b 的启动参数保持一致
  if [ -f .run/meter-b.pid ]; then rm -f .run/meter-b.pid; fi
  env METER_HOST=127.0.0.1 METER_PORT=5022 \
      METER_READING_OFFSET=100 METER_INSTANCE=line-B \
      METER1_DELAY_MS=120 METER_EXCEPTION_UNIT=8 METER_EXCEPTION_CODE=2 \
      .venv/bin/python -m sample.meter_server > .run/meter-b.log 2>&1 &
  echo $! > .run/meter-b.pid
  for _ in $(seq 1 50); do
    python3 -c "import socket;socket.create_connection(('127.0.0.1',5022),0.2).close()" 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

stop_meter_b_local() {
  if [ -f .run/meter-b.pid ]; then
    local pid; pid="$(cat .run/meter-b.pid)"
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
    kill -9 "$pid" 2>/dev/null || true
  fi
}

say "mode=${MODE}；启动一条保持到演练结束的主站连接（session 探针，unit=102）"
: > "$LOG"; : > "$ERR"
# bash 算术不支持小数，用 awk 算 session 次数（足够覆盖整个演练窗口）
SESSION_COUNT="$(awk -v r="$RUN_SECONDS" -v i="$INTERVAL" 'BEGIN{printf "%d", r/i + 5}')"
python3 scripts/modbus_probe.py --host 127.0.0.1 --port "$LISTENER_PORT" \
  --timeout 2 session \
  --unit 102 --addr 100 --interval "$INTERVAL" --count "$SESSION_COUNT" \
  > "$LOG" 2> "$ERR" &
SESSION_PID=$!
trap 'kill "$SESSION_PID" 2>/dev/null || true' EXIT

say "等待故障前读到 B 线正常值 401（同一连接）"
if ! wait_state before-fault-ok 8; then
  echo "故障前未读到 401，无法继续；session 日志：" >&2; cat "$LOG" >&2; cat "$ERR" >&2
  exit 3
fi
echo "故障前读数："; grep '"kind": "ok"' "$LOG" | head -1

say "停掉 B 线（${MODE}）"
if [ "$MODE" = "compose" ]; then
  docker compose stop meter-b
else
  stop_meter_b_local
fi

say "等待同一连接上的读请求收到 0x0B（另一路并发不等待的行为见 demo-listener 第 3 步）"
if ! wait_state saw-0b 8; then
  echo "未观察到 0x0B；日志：" >&2; cat "$LOG" >&2
  exit 4
fi
echo "故障期间应答："; grep '0x0b' "$LOG" | head -3

say "恢复 B 线（${MODE}）；网关下游看门狗自动重连，主站连接保持不动"
if [ "$MODE" = "compose" ]; then
  docker compose start meter-b
else
  restart_meter_b_local || { echo "meter-b 重启失败，见 .run/meter-b.log" >&2; exit 5; }
fi

say "等待同一主站连接在恢复后重新读到 401（不重连监听口）"
if wait_state recovered 20; then
  echo "恢复后读数："; "$PY" - "$LOG" <<'PY'
import json, sys
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
b_seq = max(r["seq"] for r in rows if r.get("exception_hex") == "0x0b")
for r in rows:
    if r["seq"] > b_seq and r.get("kind") == "ok":
        print(json.dumps(r, ensure_ascii=False)); break
PY
  say "PASS：0x0B 后同一主站连接恢复读 401，主站全程未重连"
  RESULT=0
else
  echo "FAIL：恢复后未重新读到 401；日志：" >&2; cat "$LOG" >&2
  RESULT=6
fi

say "本次 session 应答序列（seq / kind / value或异常 / 耗时ms）"
"$PY" - "$LOG" <<'PY'
import json, sys
for line in open(sys.argv[1], encoding="utf-8"):
    if not line.strip(): continue
    r = json.loads(line)
    if r.get("kind") == "ok":
        print(f"  seq={r['seq']:>2} ok        value={r['value']:<5} {r['elapsed_ms']}ms")
    elif r.get("exception_hex"):
        print(f"  seq={r['seq']:>2} {r['exception_hex']:<10} {r.get('exception_text','')} {r['elapsed_ms']}ms")
    else:
        print(f"  seq={r['seq']:>2} {r.get('kind')} {r.get('error','')}")
PY

kill "$SESSION_PID" 2>/dev/null || true
trap - EXIT
exit "$RESULT"
