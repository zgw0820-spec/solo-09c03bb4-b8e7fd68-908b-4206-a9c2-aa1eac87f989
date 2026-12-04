# 厂务 Modbus TCP 读表网关

一条 Modbus TCP 连接上并发读多只电表的 FastAPI 网关。慢表不挡快表，回包按
MBAP 事务号（TID）乱序分发；请求超时后事务号立即回收，迟到回包绝不冒名
算到新请求上；支持多连接，换连接不影响旧连接上还在等待的读表。

**本次新增：面向旧监控主站的只读 Modbus TCP 监听口（虚拟表号映射）。**
两条线路上存在表号相同的电表，而旧主站只能配置一个 Modbus TCP 地址。
网关在 `:1502` 提供标准 Modbus TCP 从站口：启动时加载
`config/routes.json`，把**虚拟表号**映射到**下游地址 + 真实表号**；
主站用虚拟表号发功能码 03 单寄存器读，网关经真实 TCP 转发，应答把
**请求原来的 TID 和虚拟表号原样带回**。不同主站同 TID 不串包；同一主站
一条连接并发读两路时，一路断线/超时只对该请求回 `0x0B`，另一路不等；
未配置虚拟表号回 `0x0A`；下游异常码原样透传；线路恢复后看门狗自动重连，
主站无需重连。原 HTTP 读表接口与演示全部保持可用。

## 目录结构

```
app/
  modbus_codec.py     # MBAP/03 帧编解码、异常码常量（监听口与 HTTP 探针共用）
  routes_config.py    # 虚拟表号映射配置加载/校验（config/routes.json + 环境变量覆盖）
  line_pool.py        # 下游线路池：每 (host,port) 一条连接，看门狗自动重连
  listener.py         # 新的只读 Modbus TCP 监听口（从站）：按连接隔离、并发转发、异常映射、统计
  probe.py            # /proxy/read 用的 Modbus 主站探针（HTTP 入口真实回连监听口）
  modbus.py           # 原有真实 Modbus TCP 连接：TID 池、reader 收包循环、乱序分发、超时与墓碑
  manager.py          # 原 HTTP 路径的多连接管理器（命名连接、独立生命周期）
  main.py             # FastAPI 应用工厂：原 /meters/read + 新 /proxy/read、/listener/*
config/
  routes.json         # Docker Compose 用映射（下游主机名 meter-a / meter-b / meter）
  routes.local.json   # 本地 venv 用映射（127.0.0.1:5021/5022/5020）
sample/
  meter_server.py     # 样例电表：真实 TCP、FC03/06、变速/乱序/黑表/异常表、多实例读数偏移
tests/
  test_gateway.py     # 原有 6 个关键行为测试（pytest）
  test_listener.py    # 新增 17 个监听口行为用例（含 HTTP 试读入口、故障恢复）
scripts/
  demo.sh                 # 原 HTTP 读表演示（TID 池/超时/迟到包/池耗尽/换连接）
  demo-listener.sh        # 新监听口全场景演示 + HTTP 试读入口（curl + 原生 Modbus）
  fault-recovery-demo.sh  # 断线→0x0B→恢复，同一主站连接不重连的端到端演练
  modbus_probe.py         # 纯标准库 Modbus 探针 CLI：read / concurrent / same-tid / session
  dev-up.sh / dev-down.sh # 无 Docker 时本地后台起 3 只样例表 + 网关
docker-compose.yml    # meter + meter-a + meter-b + gateway（HTTP 8000 / 监听口 1502）
Dockerfile            # 同一镜像跑网关或任一样例表
```

## 新监听口协议与映射

### 拓扑（Docker Compose）

```
旧监控主站(只能配一个地址)
   │  Modbus TCP  FC03 单寄存器读
   │  目标: gateway:1502 (宿主 127.0.0.1:1502)
   │  MBAP unit = 虚拟表号 101/102/103/104，TID = 主站自定
   ▼
┌────────────────────────────── gateway 容器 ──────────────────────────────┐
│ ModbusListener (:1502)                                                    │
│   每主站一条 TCP 连接：独立收包循环 + 写锁 + 每请求转发任务                  │
│   routes.json: 虚拟表号 ──► LinePool 下游线路(自带 TID 池/reader/重连)      │
│        101 ─► line-a meter-a:5020 real_unit=1  (同号表 A, 读数 301 @addr100)│
│        102 ─► line-b meter-b:5020 real_unit=1  (同号表 B, 读数 401 @addr100)│
│        103 ─► line-a meter-a:5020 real_unit=8  (下游固定回 0x02 异常表)    │
│        104 ─► line-black meter:5020 real_unit=9 (黑表永不回 → 0x0B 演示)    │
│ 原 HTTP 路径: FastAPI :8000 /meters/read ─► 默认连接 c1 ─► meter:5020        │
│ HTTP 试读:   /proxy/read ─► 进程内 Modbus 主站回连 127.0.0.1:1502（真实 TCP）│
└────────────────────────────────────────────────────────────────────────────┘
        │ real TCP FC03（网关内部 TID，主站不可见）
        ▼
 meter-a(线A, 表号1, offset=0)   meter-b(线B, 表号1, offset=100)   meter(原多单元表 1/2/3/9)
```

两台新样例表 `meter-a` / `meter-b` 的 **Modbus 单元号都是 1（表号相同）**，
靠 `METER_READING_OFFSET` 区分读数：addr=100 时 A=301（`200+100+1+0`）、
B=401（`+100`）。它们是两个独立容器/进程、两个下游地址，正好对应“两条线路上
同号电表”的现场。

### 映射文件（启动时加载）

`config/routes.json`（容器内 `/app/config/routes.json`，由 `METER_ROUTES_FILE`
指定）：

```json
{
  "listen_host": "0.0.0.0",
  "listen_port": 1502,
  "request_timeout_ms": 1200,
  "reconnect_interval_ms": 1000,
  "downstream_tid_pool_size": 16,
  "routes": [
    {"virtual_unit": 101, "line": "line-a", "host": "meter-a", "port": 5020, "real_unit": 1},
    {"virtual_unit": 102, "line": "line-b", "host": "meter-b", "port": 5020, "real_unit": 1},
    {"virtual_unit": 103, "line": "line-a", "host": "meter-a", "port": 5020, "real_unit": 8},
    {"virtual_unit": 104, "line": "line-black", "host": "meter",   "port": 5020, "real_unit": 9}
  ]
}
```

- `virtual_unit`：旧主站在监听口上填写的表号（MBAP unit，0..255），必须唯一；
- `host/port`：下游线路的真实 Modbus TCP 地址；`real_unit`：下游实表号；
- 同一 `(host, port)` 的多条路由共享一条下游连接（如 101/103 共用 line-a），
  各自请求仍走该连接的 TID 池并发分发；
- 配置非法（重复虚拟表号、越界、空 routes、JSON 错误等）启动时报 `ConfigError`；
  监听口启动失败不会拖垮原 HTTP 服务，`/listener/*` 与 `/proxy/read` 返回 503。

### 应答与异常码约定

| 情况 | 监听口回给主站 | 帧头 TID / unit |
| --- | --- | --- |
| 转发成功（FC03 qty=1） | 正常 `03 02 <value>` | **请求原 TID + 原虚拟 unit** |
| 虚拟表号未配置 | 异常 `83 0A`（Gateway Path Unavailable） | 原 TID + 原虚拟 unit |
| 下游断线 / 连不上 / 超时无应答 / 下游 TID 池耗尽 | 异常 `83 0B`（Gateway Target Device Failed to Respond） | 原 TID + 原虚拟 unit |
| 下游回 Modbus 异常（如 `83 02`） | **原样透传同一异常码**（`83 <code>`） | 原 TID + 原虚拟 unit |
| 非 03 功能码（如 06 写） | 异常 `<fc\|0x80> 01`（非法功能） | 原 TID + 原 unit |
| FC03 但 quantity≠1 | 异常 `83 03`（非法数据值） | 原 TID + 原 unit |

`0x0A`/`0x0B` 是 Modbus 规范为网关定义的异常码；本服务把“线路故障/无应答”
统一映射为 `0x0B`，且**只影响触发失败的那个请求**。

### 关联隔离与并发

- **不同主站同 TID 不串包**：关联状态按主站 TCP 连接隔离——每个主站连接有
  独立的收包循环和写锁；监听口不在全局按 TID 建表，两个主站各用 TID=7
  也各自收到自己的回包（已用 `same-tid` 子命令与自动化测试实测）。
- **同一主站一条连接并发读两路**：主站每发一帧，监听口就 spawn 一个独立
  转发任务；两路各自走自己的下游读与超时，回包在同一把写锁下逐帧写出，
  帧不交错、顺序可乱，主站按回包 TID 配对。一路故障回 `0x0B` 时另一路
  早已/即将成功，绝不互相等待（实测快路 41ms 返回、黑路等满 1000ms 回 0x0B，
  并发总耗时≈1001ms 而非累加）。
- **故障恢复免重连**：每条下游线路由 `DownstreamLine` 持有一条
  `ModbusConnection` + 看门狗。reader 发现断线即失败在途请求并置死；看门狗
  按 `reconnect_interval` 节奏重连（请求路径也会惰性重连，加锁双重检查，
  并发请求只建一条连接）。线路恢复后新请求立即成功；主站到监听口的 TCP
  连接全程不动。

## HTTP 接口

### 原有 `GET /meters/read`（保持不变）

| 参数 | 含义 | 范围 |
| --- | --- | --- |
| `unit` | 表号 / Modbus 单元号 | 0..255 |
| `address` | 单个保持寄存器地址 | 0..65535 |
| `timeout` | 等待时限（秒） | 0 < timeout ≤ 60 |
| `connection` | 连接号，可省，缺省用默认连接 | 已存在的连接名 |

成功：

```json
{"ok": true, "reason": null, "connection": "c1", "transaction": 3,
 "unit": 1, "address": 100, "value": 301, "elapsed_ms": 41.2}
```

超时（HTTP 200，业务级失败，事务号回带）：

```json
{"ok": false, "reason": "timeout", "connection": "c1", "transaction": 1,
 "unit": 9, "address": 42, "value": null, "elapsed_ms": 500.3}
```

参数非法 `422`；事务号池时限内拿不到号 `503`；连接断开 `503`；对端回
Modbus 异常 `502`；连接号不存在 `404`。

### 新增 `GET /proxy/read` —— 实际经过新监听口的 HTTP 试读入口

网关在进程内作为普通 Modbus 主站，新建一条到监听口
（`PROBE_LISTEN_HOST:listener.port`，容器内默认 `127.0.0.1:1502`）的真实
TCP 连接，发 FC03 并解析回帧。因此每次试读都真实经过新监听口（监听口
`masters_accepted_total` 会 +1）。

| 参数 | 含义 |
| --- | --- |
| `virtual_unit` | 虚拟表号（0..255，须在映射中或得到 0x0A） |
| `address` | 寄存器地址 0..65535 |
| `timeout` | 试读时限秒，默认 3，≤30 |
| `transaction` | 可选，指定监听口请求 TID（1..65535），缺省随机 |

成功示例（`curl 'http://127.0.0.1:8000/proxy/read?virtual_unit=101&address=100&transaction=4242'`）：

```json
{
  "ok": true, "transaction": 4242, "virtual_unit": 101, "address": 100,
  "value": 301, "modbus_exception_code": null, "exception_code": null,
  "elapsed_ms": 41.23, "error": null, "response_hex": "03 02 01 2d",
  "via": "tcp://127.0.0.1:1502 (modbus-listener)",
  "route": {"virtual_unit": 101, "line": "line-a", "downstream_host": "127.0.0.1",
            "downstream_port": 5021, "real_unit": 1, "note": "..."}
}
```

监听口回 Modbus 异常时 HTTP 仍为 200、`ok=false` 并带
`modbus_exception_code`（如 `"0x0a"` / `"0x0b"` / `"0x02"`）；连不上监听口
本身才返回 `503`。

### 新增观测端点

- `GET /listener/routes`：当前监听地址、超时与全部虚拟表映射；
- `GET /listener/stats`：累计主站连接数/当前连接数、请求数、成功数、
  `0x0A`/`0x0B`/下游透传异常分码计数、不支持功能码/坏帧/发送错误、
  按虚拟表号分桶计数，以及每条下游线路的存活、连接尝试/重连次数、
  最近错误和下游连接统计；
- `GET /health` 新增 `modbus_listener` 字段（端口、路由数、当前主站数；
  监听口启动失败时带 `running:false` 与错误）。

原有的 `POST /connections`、`GET /connections`、
`GET /connections/{name}/stats` 行为不变。

## 用 Docker Compose 运行（目标部署方式）

```bash
docker compose up -d --build
./scripts/demo-listener.sh                       # 监听口全场景 + HTTP 试读
MODE=compose ./scripts/fault-recovery-demo.sh    # 停/启 meter-b 演练恢复
./scripts/demo.sh                                # 原 HTTP 读表演示（容器内默认主机名即可）
```

compose 启动 4 个服务：

| 服务 | 作用 | 端口 |
| --- | --- | --- |
| `meter` | 原有多单元样例表（1 快/2 慢/3 中速/9 黑表），原 HTTP 默认下游与路由 104 | `5020:5020` |
| `meter-a` | **A 线同号表**：单元 1，`METER_READING_OFFSET=0`，addr100→301；unit 8 回 0x02 | 容器内 5020 |
| `meter-b` | **B 线同号表**：单元 1，`METER_READING_OFFSET=100`，addr100→401；故障演练对象 | 容器内 5020 |
| `gateway` | FastAPI + 监听口，映射 `/app/config/routes.json` | `8000:8000`、`1502:1502` |

故障/恢复的容器化演练：

```bash
docker compose stop meter-b      # B 线断：虚拟表 102 的请求回 0x0B，101 不受影响
# （保持一个主站连接在轮询 102：MODE=compose ./scripts/fault-recovery-demo.sh 会自动编排）
docker compose start meter-b     # 恢复：网关看门狗自动重连，主站不重连即恢复 401
```

> 本交付环境**没有 Docker 可执行文件与 daemon**（`docker: command not found`，
> 无 `/var/run/docker.sock`），因此上面的 compose 流程未能在本环境实际构建；
> 已做的验证见下文“实测结果”与“未完成项”。

## 无 Docker 的本地运行（venv，本仓库实测方式）

```bash
python3 -m venv --without-pip .venv        # 系统无 ensurepip 时用 get-pip.py bootstrap
.venv/bin/python /tmp/get-pip.py           # 仅首次（或用任意可用 pip）
.venv/bin/pip install -r requirements.txt -r requirements-dev.txt
cp .env.example .env                        # 可选；脚本内置默认值
./scripts/dev-up.sh                         # 起 meter:5020 / meter-a:5021 / meter-b:5022 + 网关
./scripts/demo-listener.sh                  # 监听口全场景（含 HTTP 试读入口）
./scripts/fault-recovery-demo.sh            # 本地编排 kill/重启 meter-b 的恢复演练
METER_HOST=127.0.0.1 ./scripts/demo.sh      # 原 HTTP 演示（POST 新连接用本机地址）
./scripts/dev-down.sh                       # 停全部进程
```

`dev-up.sh` 启动的网关使用 `config/routes.local.json`（监听 `127.0.0.1:1502`，
下游指向本机 5020/5021/5022，重连间隔 0.5s）。

原生 Modbus 演示请求（也可用 `scripts/modbus_probe.py`，纯标准库）：

```bash
# 单次读：回包 TID/单元号应与请求一致
python3 scripts/modbus_probe.py --host 127.0.0.1 --port 1502 read --unit 101 --addr 100 --tid 1001
# 同一主站一条连接并发读两路
python3 scripts/modbus_probe.py --port 1502 concurrent --unit-a 101 --unit-b 102
# 两个主站同 TID=7
python3 scripts/modbus_probe.py --port 1502 same-tid --unit-a 101 --unit-b 102 --tid 7
# 长连接周期读（故障恢复演练用）
python3 scripts/modbus_probe.py --port 1502 session --unit 102 --interval 0.7 --count 60
```

## 原有 HTTP 路径的关键机制（保持有效）

### 1. 一条连接并发 + 乱序分发（慢表不挡快表）

每条 `ModbusConnection` 持有一个 TCP socket、一个后台 reader 任务和一个有界
**TID 池**。请求从池中取事务号，把自己的 `Future` 登记到 `_pending[tid]` 后
立即返回事件循环；reader 持续收包，按 MBAP 头里的 TID 查 `_pending` 分发。
谁的回包先到就先唤醒谁；写 socket 有锁，保证帧不交错。

### 2. 超时即回收 TID，不等迟到回包

`wait_for` 超时后：从 `_pending` 移除 → 在 `graveyard` 留一条带 TTL 的墓碑 →
**TID 立即放回空闲队列**。新请求拿号只看空闲队列，从不等待迟到回包。

### 3. 迟到回包不能算到新请求上

reader 收到任何帧，先查 `_pending`：命中且单元号一致才唤醒；查无在途请求或
单元号不符，一律判流浪帧丢弃并计数，绝不按 TID 猜给别的请求。

> 协议层面的固有歧义：Modbus TCP 的关联键只有 16 位 TID。若 TID 已被复用、
> 新请求仍在途，且旧请求的迟到帧恰好在新请求自己的回包之前到达，协议本身
> 无法区分。生产应使用较大 TID 池（HTTP 默认 8、compose 演示缩到 3；监听口
> 下游池默认 16）并配合调用方超时。监听口对主站侧的关联则按 TCP 连接隔离，
> 不同主站之间不存在该问题。

### 4. 多连接互不影响

每个连接对象独立持有 socket / reader / 写锁 / TID 池 / 统计。
`POST /connections` 新开连接；关闭一条连接只失败它自己的在途请求。

## 自动化测试

```bash
.venv/bin/python -m pytest tests/ -v
# 23 passed：原 6 个 HTTP/连接行为用例 + 新增 17 个监听口用例
```

新增 `tests/test_listener.py` 用真实 TCP 的可编程假下游表 + 真实
`ModbusListener` + 带 TID 分发的主站客户端覆盖：TID/虚拟单元原样回带与映射、
两台同实表号不同读数、双主站同 TID 不串、同连接并发死线/黑表的 0x0B 与
快路不等待、0x0A、下游异常码 0x01/0x02/0x03 透传、停线→恢复后同一主站
连接不重连、非 03 回 0x01、`/proxy/read` 经 ASGI + 真实监听口的端到端、
配置校验。

## 实测结果（本仓库环境，Python 3.11.2 + venv + 真实 TCP 进程）

> 说明：本环境无 Docker daemon，下列新功能结果来自 `scripts/dev-up.sh` 拉起的
> 真实进程（网关 uvicorn :8000/:1502，三只样例表 :5020/:5021/:5022），
> 与 compose 使用同一镜像内同一启动命令和同一套代码，仅映射主机名按本地
> 端口改写为 `config/routes.local.json`。

**新增监听口（`./scripts/demo-listener.sh` 全绿，exit 0）：**

1. **映射 + 原样回带**：HTTP 试读 `GET /proxy/read?virtual_unit=101&address=100&transaction=4242`
   → HTTP 200 `ok=true, value=301, transaction=4242, virtual_unit=101`，
   回 PDU `03 02 01 2d`，耗时 41.2ms，`via=tcp://127.0.0.1:1502`；
   v102 随机 TID → `value=401`（PDU `03 02 01 91`），121.1ms（与 B 表
   120ms 延迟一致）。原生探针 v101/v102 分别以 TID 1001/1002 读，
   `recv_tid/recv_virtual_unit` 与请求完全一致。
2. **HTTP 入口确实经过监听口**：单次 `/proxy/read` 前后
   `/listener/stats` 的 `masters_accepted_total` 23→24、
   `requests_total` 28→29（每次试读是一条新的真实 TCP 主站连接）。
3. **同一主站一条连接并发两路**：v101+v102 同连接并发，总耗时 121.2ms
   ≈慢路 B 的 121ms（快路 A 41ms 先回），`pairing_ok=true`，TID/单元回带正确。
4. **不同主站同 TID**：两条 TCP 连接同时用 TID=7 读 101/102，
   `no_cross=true`：主站 A 收到 `(tid=7,unit=101,value=301)`，
   主站 B 收到 `(tid=7,unit=102,value=401)`，总耗时 121.2ms；交换对应关系
   再跑一轮仍不串（自动化用例同样覆盖）。
5. **未配置虚拟表号**：v77 以 TID=555 读 → 异常 `0x0A`（code 10），
   回包 TID=555、unit=77，0.2ms 返回。
6. **下游异常透传**：v103 → A 线实表 8（固定回 `83 02`），监听口回
   `83 02`、异常码 `0x02`，TID/虚拟单元原样；HTTP 试读同样得到
   `modbus_exception_code="0x02", response_hex="83 02"`。参数化
   `0x01/0x02/0x03` 的自动化用例全部通过且不被改写成 0x0B。
7. **等不到应答 → 0x0B 且不挡另一路**：v104 → 9 号黑表，配置超时 1000ms，
   实测 1001.0ms 回 `83 0B`（code 11），墙钟 1.086s；同一主站连接上与
   快路 v101 并发时，快路 41.1ms 拿到 301，黑路 1000.7ms 回 0x0B，
   并发总耗时 1000.8ms。
8. **断线 → 0x0B（即时）**：并发用例中 v102 指向无监听端口，连接被拒，
   该请求 <500ms 回 0x0B，同批 v101（300ms 延迟假表）正常成功，总耗时
   <0.9s；线上故障演练中 kill meter-b 后，轮询请求 0.8ms 收到 0x0B
   （`ConnectionDead`）。
9. **故障恢复免重连**：`./scripts/fault-recovery-demo.sh`（local 模式）
   在**同一条** session 主站连接上每 0.7s 读 v102：
   `seq0 ok value=401 (121ms)` → kill meter-b →
   `seq1 exception 0x0B (0.8ms)` → 重启 meter-b（同端口 5022、偏移 100）→
   `seq2 ok value=401 (121ms)`，脚本判定 PASS、exit 0；探针全程未重建
   到监听口的连接。网关日志可见看门狗在停机期间 `connect failed #2..#4
   (Connection refused)`，恢复后 meter-b 日志出现网关新下游连接
   `read tid=1 unit=1 addr=100 -> 401`。
10. **统计与日志**：demo 结束时 `/listener/stats` 计数自洽
    （ok/0x0A/0x0B/透传分码与 `by_virtual_unit` 分桶一致，
    `send_errors=0, bad_frames=0`）；网关日志无 traceback。

**原 HTTP 路径回归（`./scripts/demo.sh`，`METER_HOST=127.0.0.1`，exit 0）：**

- unit 2/1/3 并发读 addr=100 → 302/301/303 各自正确，总耗时≈最慢 800ms；
- 9 号黑表 0.5s 超时返回 `ok=false, reason=timeout` 且带事务号；
- TID 池=3 耗尽时第 4 个请求 0.3s 内返回 `503 transaction id pool (3)
  exhausted`；黑表超时后号立即回收，后续快读成功；
- `POST /connections` 新建 c2 读快表成功，c1 上的 800ms 慢读照常完成
  （value=1010）。
- 自动化：`pytest tests/` **23 passed**；`ruff check .` All checks passed；
  所有 shell 脚本 `bash -n` 通过；`docker-compose.yml` YAML 与
  `config/*.json` 解析通过。

## 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `MODBUS_HOST` / `MODBUS_PORT` | `meter` / `5020` | 原 HTTP 路径默认下游连接 |
| `TID_POOL_SIZE` | `8` | 原 HTTP 默认连接的 TID 池（compose 演示设 3） |
| `METER_ROUTES_FILE` | `config/routes.json` | 监听口虚拟表映射文件 |
| `MODBUS_LISTEN_HOST` / `MODBUS_LISTEN_PORT` | 文件值 / `0.0.0.0` / `1502` | 监听口绑定（环境变量覆盖文件） |
| `LISTENER_REQUEST_TIMEOUT_MS` | `1000`（文件 1200） | 监听口转发下游的等待时限；超时回 0x0B |
| `LINE_RECONNECT_INTERVAL_MS` | `1000`（本地文件 500） | 下游线路看门狗重连间隔 |
| `LISTENER_TID_POOL_SIZE` | `16` | 每条下游线路的 TID 池大小 |
| `PROBE_LISTEN_HOST` | `127.0.0.1` | `/proxy/read` 回连监听口的地址（容器内走 loopback） |
| `METER_READING_OFFSET` | `0` | 样例表读数偏移（两台同号表用 0 / 100 区分） |
| `METER_INSTANCE` | `default` | 样例表日志实例名 |
| `METER_EXCEPTION_UNIT` / `METER_EXCEPTION_CODE` | `8` / `2` | 样例异常表单元号与回送异常码 |
| `METER1/2/3_DELAY_MS` | 50/800/300 | 原样例表各单元延迟 |
| `BLACK_REPLY_AFTER_MS` | `0` | 9 号黑表迟到回包毫秒，0=永不回 |

## 未完成项 / 已知边界

- **未在本环境实际运行 Docker Compose**：该环境没有 `docker` CLI 也没有
  Docker daemon/socket（已确认 `docker: command not found`），因此
  `docker compose up -d --build` 与 `MODE=compose ./scripts/fault-recovery-demo.sh`
  未在此执行。compose 文件已通过 YAML 解析、服务/依赖/端口/环境变量逐项
  核对，Dockerfile 已加入 `COPY config ./config`；功能验证改用同一代码与
  同一启动命令的本地 venv 三进程拓扑（`config/routes.local.json` 仅把
  下游主机名换成本机端口）。在有 Docker 的环境建议先跑：
  `docker compose up -d --build && ./scripts/demo-listener.sh && MODE=compose ./scripts/fault-recovery-demo.sh`。
- 监听口只实现**只读** FC03 且 quantity=1；写功能码（06/16 等）回 0x01，
  未做写转发；样例表自身支持 06 回显但监听口不暴露。
- 映射在启动时一次性加载，增删虚拟表号需重启网关进程（容器场景即
  `docker compose restart gateway`）；未做配置热加载/管理 API。
- 无鉴权/限流/TLS，定位为厂务内网服务；监听口与 HTTP 均未加认证。
- 原 HTTP 路径的 `ConnectionManager` 仍保持旧行为：默认连接断开后该路径
  返回 503，需 `POST /connections` 重开（本次新增的**监听口下游线路**已带
  自动重连，满足“主站不重连”的需求；两套路径相互独立）。
- Modbus TCP 仅靠 16 位 TID 关联请求；监听口主站侧按连接隔离已消除跨主站
  串包，下游侧的 TID 复用极端歧义仍靠较大池（16）与超时缓解。
- 未做容器镜像的实际构建与镜像内健康检查实测（环境无 Docker）；镜像依赖
  与 `requirements.txt` 一致，本地 venv 已按锁定版本安装并全量测试通过。
