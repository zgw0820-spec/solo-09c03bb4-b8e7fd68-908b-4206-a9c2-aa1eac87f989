#!/usr/bin/env bash
# 新 Modbus 只读监听口（虚拟表号映射）演示 + “实际经过监听口”的 HTTP 试读入口。
#
# 用法（先起栈）：
#   Docker： docker compose up -d --build && ./scripts/demo-listener.sh
#   本地：   ./scripts/dev-up.sh && ./scripts/demo-listener.sh
#
# 可调变量：
#   BASE_URL       HTTP 网关地址（默认 http://127.0.0.1:8000）
#   LISTENER_HOST  监听口地址（默认 127.0.0.1）
#   LISTENER_PORT  监听口端口（默认 1502）
#   PROBE_PY       运行 modbus_probe.py 的解释器（默认 python3，仅用标准库）
set -euo pipefail
cd "$(dirname "$0")/.."

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
LISTENER_HOST="${LISTENER_HOST:-127.0.0.1}"
LISTENER_PORT="${LISTENER_PORT:-1502}"
PROBE_PY="${PROBE_PY:-python3}"
PROBE="$PROBE_PY scripts/modbus_probe.py --host $LISTENER_HOST --port $LISTENER_PORT --timeout 2"
JQ="cat"; command -v jq >/dev/null 2>&1 && JQ="jq ."

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
http() { curl -fsS "$@"; }

say "0. 网关健康 / 监听口映射（虚拟表号 -> 下游地址 + 实表号）"
http "${BASE_URL}/health" | eval "$JQ"
http "${BASE_URL}/listener/routes" | eval "$JQ"

say "1. HTTP 试读入口 /proxy/read —— 服务端会回连 ${LISTENER_HOST}:${LISTENER_PORT} 真实走监听口"
echo "--- 虚拟表 101 -> A 线 meter-a 实表 1（同号表 A，addr=100 期望 301），指定 TID=4242 ---"
http "${BASE_URL}/proxy/read?virtual_unit=101&address=100&timeout=3&transaction=4242" | eval "$JQ"
echo "--- 虚拟表 102 -> B 线 meter-b 实表 1（同号表 B，读数偏移 100，期望 401）---"
http "${BASE_URL}/proxy/read?virtual_unit=102&address=100&timeout=3" | eval "$JQ"

say "2. 原生 Modbus TCP 读监听口：回包必须原样带回请求的 TID 与虚拟表号"
$PROBE read --unit 101 --addr 100 --tid 1001 | eval "$JQ"
$PROBE read --unit 102 --addr 100 --tid 1002 | eval "$JQ"

say "3. 同一主站在一条连接上并发读两路（A 快 40ms / B 慢 120ms；乱序也能按 TID 配对）"
$PROBE concurrent --unit-a 101 --unit-b 102 --addr 100 | eval "$JQ"

say "4. 两个不同主站同时使用同一个 TID=7：两条 TCP 连接各自回包，不串"
$PROBE same-tid --unit-a 101 --unit-b 102 --tid 7 | eval "$JQ"

say "5. 未配置的虚拟表号 77 -> Modbus 异常 0x0A（回包仍带 TID 与 77）"
$PROBE read --unit 77 --addr 100 --tid 555 | eval "$JQ"

say "6. 下游 Modbus 异常码透传：虚拟表 103 -> A 线实表 8（固定回 0x02），监听口原样回 0x02"
$PROBE read --unit 103 --addr 100 --tid 777 | eval "$JQ"
echo "--- 同样经 HTTP 试读入口观察 ---"
http "${BASE_URL}/proxy/read?virtual_unit=103&address=100&timeout=3" | eval "$JQ"

say "7. 等不到应答 -> 0x0B：虚拟表 104 -> 9 号黑表（永不回），约 1s 后回异常 0x0B"
time $PROBE read --unit 104 --addr 42 --tid 888 | eval "$JQ"

say "8. 监听口统计（计数 + 每条下游线路存活/重连状态）"
http "${BASE_URL}/listener/stats" | eval "$JQ"

say "9. 故障线路恢复（主站不重连）演示"
cat <<'EOF'
本地 venv 栈：  ./scripts/fault-recovery-demo.sh
Docker 栈：     MODE=compose ./scripts/fault-recovery-demo.sh
（脚本会在一条保持中的主站连接上先读 B 线成功，停掉 meter-b 后读到 0x0B，
  再恢复 meter-b，同一连接上重新读到 401，全程主站不重连。）

原 HTTP 读表路径（/meters/read，旧演示）仍然可用：
  curl "http://127.0.0.1:8000/meters/read?unit=1&address=100&timeout=3"
  ./scripts/demo.sh
EOF

say "演示完成"
