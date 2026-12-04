"""新 Modbus 只读监听口（虚拟表号映射）关键行为测试。

覆盖需求点：
- 回包原样带回主站 TID 与虚拟表号；虚拟表号 -> 下游地址 + 实表号转发；
- 两台同号（real_unit 相同）、读数不同的下游表各读各的；
- 不同主站同 TID 并发不串包；
- 同一主站一条连接并发两路：一路断线/黑表超时只对该请求回 0x0B，
  另一路立即成功、不等；
- 未配置虚拟表号 -> 0x0A；下游异常码（0x01/0x02/0x03）原样透传；
- 故障线路恢复后，同一主站 TCP 连接不重连即可重新读成功；
- 只读：非 03 功能码回 0x01；
- HTTP ``/proxy/read`` 确实经 TCP 回连监听口（ASGI + 真实 listener）。
"""

from __future__ import annotations

import asyncio
import json
import socket
import time
from dataclasses import dataclass

import httpx
import pytest

from app.listener import ModbusListener
from app.modbus_codec import (
    build_frame,
    build_read_request,
    parse_read_pdu,
    read_frame,
)
from app.routes_config import ConfigError, ListenerConfig, Route, parse_config


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


# --------------------------------------------------------------------- #
# 可编程下游假表（真实 TCP + MBAP）
# --------------------------------------------------------------------- #
class FakeLine:
    """mode: ok=正常回值；exception=回指定异常码；black=收请求不回包。"""

    def __init__(
        self,
        port: int = 0,
        *,
        value: int = 301,
        delay: float = 0.0,
        mode: str = "ok",
        exc_code: int = 0x02,
    ) -> None:
        self.port = port
        self.value = value
        self.delay = delay
        self.mode = mode
        self.exc_code = exc_code
        self.server: asyncio.AbstractServer | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self.units_seen: list[int] = []

    async def start(self) -> None:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
            self.server = None
        # 模拟进程被杀：断开所有已建立的下游连接
        for writer in list(self._writers):
            try:
                writer.close()
            except OSError:
                pass
        await asyncio.sleep(0.05)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writers.add(writer)
        try:
            while True:
                try:
                    frame = await read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                self.units_seen.append(frame.unit)
                if self.mode == "black":
                    continue  # 黑表：收到但永不回
                if self.delay:
                    await asyncio.sleep(self.delay)
                if self.mode == "exception":
                    pdu = bytes([0x83, self.exc_code])
                else:
                    pdu = bytes([0x03, 0x02]) + (int(self.value) & 0xFFFF).to_bytes(2, "big")
                try:
                    writer.write(build_frame(frame.tid, frame.unit, pdu))
                    await writer.drain()
                except (ConnectionError, OSError):
                    break
        except (ConnectionError, OSError):
            pass
        finally:
            self._writers.discard(writer)
            try:
                writer.close()
            except OSError:
                pass


# --------------------------------------------------------------------- #
# 主站客户端：一条连接 + 后台按 TID 分发（与 scripts/modbus_probe.py 同构）
# --------------------------------------------------------------------- #
@dataclass
class RawResp:
    tid: int
    unit: int
    pdu: bytes
    elapsed_ms: float


class RawMaster:
    def __init__(self, port: int, timeout: float = 3.0) -> None:
        self.port = port
        self.timeout = timeout
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self._pending: dict[int, asyncio.Future] = {}
        self._task: asyncio.Task | None = None
        self._lock = asyncio.Lock()
        self._seq = 0

    async def connect(self) -> None:
        self.reader, self.writer = await asyncio.open_connection("127.0.0.1", self.port)
        self._task = asyncio.create_task(self._recv_loop())

    async def _recv_loop(self) -> None:
        try:
            while True:
                frame = await read_frame(self.reader)  # type: ignore[arg-type]
                fut = self._pending.pop(frame.tid, None)
                if fut is not None and not fut.done():
                    fut.set_result(frame)
        except asyncio.IncompleteReadError:
            pass
        except (ConnectionError, OSError):
            pass

    def next_tid(self) -> int:
        self._seq += 1
        return 1000 + self._seq

    async def read(self, unit: int, address: int = 100, tid: int | None = None,
                   timeout: float | None = None) -> RawResp:
        use_tid = tid if tid is not None else self.next_tid()
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[use_tid] = fut
        started = time.monotonic()
        async with self._lock:
            assert self.writer is not None
            self.writer.write(build_read_request(use_tid, unit, address))
            await self.writer.drain()
        try:
            frame = await asyncio.wait_for(fut, timeout=timeout or self.timeout)
        except TimeoutError:
            self._pending.pop(use_tid, None)
            raise
        return RawResp(frame.tid, frame.unit, frame.pdu,
                       (time.monotonic() - started) * 1000)

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self.writer is not None:
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except (ConnectionError, OSError, RuntimeError):
                pass


async def start_listener(routes: list[Route], *, timeout: float = 0.6,
                         reconnect: float = 0.1) -> ModbusListener:
    cfg = ListenerConfig(
        listen_host="127.0.0.1",
        listen_port=0,
        request_timeout=timeout,
        reconnect_interval=reconnect,
        downstream_tid_pool_size=8,
        routes=routes,
    )
    listener = ModbusListener(cfg)
    try:
        await listener.start()
    except Exception:
        await listener.close()  # 启动失败也要收掉看门狗/连接，避免孤儿任务
        raise
    return listener


def route_for(virtual_unit: int, line: FakeLine, real_unit: int = 1,
              name: str | None = None) -> Route:
    return Route(
        virtual_unit=virtual_unit,
        line=name or f"line-{virtual_unit}",
        host="127.0.0.1",
        port=line.port,
        real_unit=real_unit,
    )


@pytest.fixture
async def clients():
    masters: list[RawMaster] = []
    listeners: list[ModbusListener] = []
    lines: list[FakeLine] = []

    async def make_listener(routes, **kw):
        lst = await start_listener(routes, **kw)
        listeners.append(lst)
        return lst

    async def make_master(port: int) -> RawMaster:
        m = RawMaster(port)
        await m.connect()
        masters.append(m)
        return m

    async def make_line(**kw) -> FakeLine:
        line = FakeLine(**kw)
        await line.start()
        lines.append(line)
        return line

    yield make_listener, make_master, make_line

    for m in masters:
        await m.close()
    for lst in listeners:
        await lst.close()
    for line in lines:
        await line.stop()


# --------------------------------------------------------------------- #
# 1. 回包保留主站 TID + 虚拟表号；同实表号、不同读数的两条线各读各的
# --------------------------------------------------------------------- #
async def test_echoes_original_tid_and_virtual_unit_and_routes(clients):
    make_listener, make_master, make_line = clients
    line_a = await make_line(value=301, delay=0.02)
    line_b = await make_line(value=401, delay=0.05)
    lst = await make_listener([
        route_for(101, line_a, real_unit=1),
        route_for(102, line_b, real_unit=1),  # 两台实表号都是 1
    ])
    master = await make_master(lst.port)

    ra = await master.read(101, address=100, tid=0x1234)
    rb = await master.read(102, address=100, tid=0x5678)

    pa, pb = parse_read_pdu(ra.pdu), parse_read_pdu(rb.pdu)
    assert pa.ok and pa.value == 301
    assert pb.ok and pb.value == 401
    # 应答 MBAP 必须是请求原来的 TID 与虚拟表号，而不是下游的
    assert (ra.tid, ra.unit) == (0x1234, 101)
    assert (rb.tid, rb.unit) == (0x5678, 102)
    # 下游收到的真实单元号都是 1（映射生效）
    assert line_a.units_seen == [1]
    assert line_b.units_seen == [1]


# --------------------------------------------------------------------- #
# 2. 两个不同主站用同一个 TID 并发：按 TCP 连接隔离，绝不串包
# --------------------------------------------------------------------- #
async def test_two_masters_same_tid_no_cross(clients):
    make_listener, make_master, make_line = clients
    line_a = await make_line(value=301)
    line_b = await make_line(value=401)
    lst = await make_listener([
        route_for(101, line_a), route_for(102, line_b),
    ])
    m1 = await make_master(lst.port)
    m2 = await make_master(lst.port)

    r1, r2 = await asyncio.gather(
        m1.read(101, 100, tid=7),
        m2.read(102, 100, tid=7),
    )
    p1, p2 = parse_read_pdu(r1.pdu), parse_read_pdu(r2.pdu)
    assert (r1.tid, r1.unit, p1.value) == (7, 101, 301)
    assert (r2.tid, r2.unit, p2.value) == (7, 102, 401)

    # 反向再来一轮，交换主站与虚拟表的对应，仍然不串
    r3, r4 = await asyncio.gather(
        m1.read(102, 100, tid=7),
        m2.read(101, 100, tid=7),
    )
    p3, p4 = parse_read_pdu(r3.pdu), parse_read_pdu(r4.pdu)
    assert (r3.unit, p3.value) == (102, 401)
    assert (r4.unit, p4.value) == (101, 301)


# --------------------------------------------------------------------- #
# 3. 同一主站一条连接并发两路：一路断线立即 0x0B，另一路慢一点也不受影响
# --------------------------------------------------------------------- #
async def test_same_connection_concurrent_dead_line_0b_other_ok(clients):
    make_listener, make_master, make_line = clients
    good = await make_line(value=301, delay=0.3)
    dead_port = _free_port()  # 该端口没有任何监听者
    dead = FakeLine(port=dead_port)  # 不 start
    lst = await make_listener([
        route_for(101, good),
        Route(102, "line-b", "127.0.0.1", dead.port, 1),
    ], timeout=1.0)
    master = await make_master(lst.port)

    t0 = time.monotonic()
    r_good, r_bad = await asyncio.gather(
        master.read(101, 100, tid=11),
        master.read(102, 100, tid=12),
    )
    total = time.monotonic() - t0

    p_good = parse_read_pdu(r_good.pdu)
    p_bad = parse_read_pdu(r_bad.pdu)
    assert p_good.ok and p_good.value == 301 and r_good.unit == 101
    assert not p_bad.ok and p_bad.exception_code == 0x0B
    assert r_bad.unit == 102 and r_bad.tid == 12
    # 断线一路是连接被拒，应快速回 0x0B；好表有 300ms 延迟，
    # 总耗时应≈好表延迟，而不是两者累加（坏路没有拖住好路）
    assert r_bad.elapsed_ms < 500
    assert total < 0.9
    stats = lst.stats()
    assert stats["reads_ok"] == 1
    assert stats["exceptions"]["0x0B_target_failed"] >= 1


# --------------------------------------------------------------------- #
# 4. 黑表等不到应答：该请求 0x0B（≈超时值），同连接的快路照常先成功
# --------------------------------------------------------------------- #
async def test_black_timeout_0b_does_not_block_fast_line(clients):
    make_listener, make_master, make_line = clients
    fast = await make_line(value=301, delay=0.05)
    black = await make_line(mode="black")
    lst = await make_listener([
        route_for(101, fast),
        route_for(104, black, real_unit=9),
    ], timeout=0.35)
    master = await make_master(lst.port)

    r_fast, r_black = await asyncio.gather(
        master.read(101, 100, tid=21),
        master.read(104, 42, tid=22),
    )
    p_fast = parse_read_pdu(r_fast.pdu)
    p_black = parse_read_pdu(r_black.pdu)
    assert p_fast.ok and p_fast.value == 301
    assert not p_black.ok and p_black.exception_code == 0x0B
    assert r_black.elapsed_ms >= 300  # 确实等满了超时
    assert r_fast.elapsed_ms < 300   # 快路没有陪等黑表


# --------------------------------------------------------------------- #
# 5. 未配置的虚拟表号 -> 0x0A，且回包带原 TID/单元号
# --------------------------------------------------------------------- #
async def test_unconfigured_virtual_unit_returns_0a(clients):
    make_listener, make_master, make_line = clients
    line = await make_line(value=301)
    lst = await make_listener([route_for(101, line)])
    master = await make_master(lst.port)

    r = await master.read(77, 100, tid=555)
    p = parse_read_pdu(r.pdu)
    assert not p.ok and p.exception_code == 0x0A
    assert (r.tid, r.unit) == (555, 77)
    assert lst.stats()["exceptions"]["0x0A_path_unavailable"] == 1


# --------------------------------------------------------------------- #
# 6. 下游 Modbus 异常码原样透传（参数化 0x01/0x02/0x03），不改写成 0x0B
# --------------------------------------------------------------------- #
@pytest.mark.parametrize("code", [0x01, 0x02, 0x03])
async def test_downstream_exception_passthrough(clients, code):
    make_listener, make_master, make_line = clients
    bad = await make_line(mode="exception", exc_code=code)
    lst = await make_listener([route_for(103, bad, real_unit=8)])
    master = await make_master(lst.port)

    r = await master.read(103, 100, tid=777)
    p = parse_read_pdu(r.pdu)
    assert not p.ok and p.exception_code == code
    assert (r.tid, r.unit) == (777, 103)
    stats = lst.stats()
    assert stats["exceptions"]["downstream_passthrough"].get(f"0x{code:02x}") == 1
    assert stats["exceptions"]["0x0B_target_failed"] == 0


# --------------------------------------------------------------------- #
# 7. 故障线路恢复：同一主站连接全程不重连，0x0B 后重新读到 401
# --------------------------------------------------------------------- #
async def test_line_recovers_without_master_reconnect(clients):
    make_listener, make_master, make_line = clients
    line_b = await make_line(value=401, delay=0.02)
    lst = await make_listener([route_for(102, line_b)], timeout=1.0, reconnect=0.1)
    master = await make_master(lst.port)
    writer_before = master.writer

    r = await master.read(102, 100, tid=1)
    assert parse_read_pdu(r.pdu).value == 401

    # B 线故障（停掉下游假表并断开既有连接，模拟进程/线路中断）
    await line_b.stop()
    await asyncio.sleep(0.25)

    r_bad = await master.read(102, 100, tid=2, timeout=2.0)
    p_bad = parse_read_pdu(r_bad.pdu)
    assert p_bad.exception_code == 0x0B

    # B 线在同一端口恢复；网关看门狗/惰性重连把下游连接建回来
    await line_b.start()
    recovered = None
    deadline = time.monotonic() + 6.0
    seq = 3
    while time.monotonic() < deadline:
        try:
            r_ok = await master.read(102, 100, tid=seq, timeout=2.0)
            seq += 1
            p_ok = parse_read_pdu(r_ok.pdu)
            if p_ok.ok and p_ok.value == 401:
                recovered = r_ok
                break
        except (TimeoutError, ConnectionError):
            pass
        await asyncio.sleep(0.15)
    assert recovered is not None, "线路恢复后同一主站连接未能重新读成功"
    assert (recovered.tid, recovered.unit) == (seq - 1, 102)

    # 主站到监听口的 TCP 连接始终是同一条，没有重连
    assert master.writer is writer_before
    assert master.writer is not None and not master.writer.is_closing()

    statuses = {s["name"]: s for s in lst.stats()["downstream_lines"]}
    b_status = statuses["line-102"]
    assert b_status["alive"] is True
    assert b_status["reconnects"] >= 1


# --------------------------------------------------------------------- #
# 8. 只读口：非 03 功能码（0x06 写单寄存器）回 0x01，带原 TID/单元
# --------------------------------------------------------------------- #
async def test_other_function_code_rejected_0x01(clients):
    make_listener, _make_master, make_line = clients
    line = await make_line(value=1)
    lst = await make_listener([route_for(101, line)])

    reader, writer = await asyncio.open_connection("127.0.0.1", lst.port)
    try:
        # FC=0x06 写单寄存器：TID=33, unit=101, addr=100, value=1234
        pdu = bytes([0x06]) + (100).to_bytes(2, "big") + (1234).to_bytes(2, "big")
        writer.write(build_frame(33, 101, pdu))
        await writer.drain()
        frame = await asyncio.wait_for(read_frame(reader), timeout=2.0)
        assert frame.tid == 33 and frame.unit == 101
        assert frame.pdu[0] == 0x86 and frame.pdu[1] == 0x01
    finally:
        writer.close()
        await writer.wait_closed()
    assert lst.stats()["exceptions"]["unsupported_fc"] >= 1


# --------------------------------------------------------------------- #
# 9. HTTP /proxy/read 真实经过监听口（ASGI 应用 + 独立路由配置）
# --------------------------------------------------------------------- #
async def test_http_proxy_read_traverses_listener(tmp_path, monkeypatch):
    line = FakeLine(value=301, delay=0.02)
    await line.start()
    listen_port = _free_port()
    routes_file = tmp_path / "routes.json"
    routes_file.write_text(json.dumps({
        "listen_host": "127.0.0.1",
        "listen_port": listen_port,
        "request_timeout_ms": 800,
        "reconnect_interval_ms": 100,
        "downstream_tid_pool_size": 8,
        "routes": [{
            "virtual_unit": 101, "line": "line-a",
            "host": "127.0.0.1", "port": line.port, "real_unit": 1,
        }],
    }), encoding="utf-8")
    monkeypatch.setenv("METER_ROUTES_FILE", str(routes_file))
    monkeypatch.setenv("PROBE_LISTEN_HOST", "127.0.0.1")
    # 应用 lifespan 还会启动原 HTTP 路径的默认连接；指向本机假表即可
    monkeypatch.setenv("MODBUS_HOST", "127.0.0.1")
    monkeypatch.setenv("MODBUS_PORT", str(line.port))
    monkeypatch.setenv("TID_POOL_SIZE", "3")

    from app.main import create_app
    app = create_app()
    try:
        async with app.router.lifespan_context(app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gw"
        ) as client:
            health = (await client.get("/health")).json()
            assert health["modbus_listener"]["port"] == listen_port
            assert health["modbus_listener"]["routes"] == 1

            r = await client.get(
                "/proxy/read",
                params={"virtual_unit": 101, "address": 100,
                        "timeout": 2, "transaction": 4242},
            )
            assert r.status_code == 200, r.text
            body = r.json()
            assert body["ok"] is True
            assert body["value"] == 301
            assert body["transaction"] == 4242          # 监听口原样带回 TID
            assert body["virtual_unit"] == 101         # 原样带回虚拟表号
            assert "modbus-listener" in body["via"]
            assert body["route"]["real_unit"] == 1

            # 未配置虚拟表：HTTP 200 + ok=false + 0x0A（77 在单元号范围内）
            r2 = await client.get(
                "/proxy/read",
                params={"virtual_unit": 77, "address": 1, "timeout": 2},
            )
            b2 = r2.json()
            assert r2.status_code == 200
            assert b2["ok"] is False
            assert b2["exception_code"] == 0x0A
            assert b2["modbus_exception_code"] == "0x0a"

            stats = (await client.get("/listener/stats")).json()
            assert stats["requests_total"] >= 2
            # 每次 /proxy/read 都是一条新的真实 TCP 主站连接
            assert stats["masters_accepted_total"] >= 2
    finally:
        await line.stop()


# --------------------------------------------------------------------- #
# 10. 配置校验
# --------------------------------------------------------------------- #
def test_config_parses_and_groups_lines():
    cfg = parse_config({
        "listen_port": 1502,
        "routes": [
            {"virtual_unit": 101, "line": "A", "host": "h-a", "port": 5020, "real_unit": 1},
            {"virtual_unit": 102, "line": "B", "host": "h-b", "port": 5020, "real_unit": 1},
            {"virtual_unit": 103, "line": "A2", "host": "h-a", "port": 5020, "real_unit": 8},
        ],
    })
    assert cfg.route_for(102).real_unit == 1
    # h-a:5020 上两条路由共享一条线路
    assert len(cfg.lines()) == 2


@pytest.mark.parametrize("bad", [
    {"routes": []},
    {"routes": [{"virtual_unit": 101, "host": "h", "port": 5020, "real_unit": 1},
                {"virtual_unit": 101, "host": "h", "port": 5020, "real_unit": 2}]},
    {"routes": [{"virtual_unit": 256, "host": "h", "port": 5020, "real_unit": 1}]},
    {"routes": [{"virtual_unit": 1, "host": "", "port": 5020, "real_unit": 1}]},
    {"routes": [{"virtual_unit": 1, "host": "h", "port": 70000, "real_unit": 1}]},
])
def test_config_rejects_invalid(bad):
    with pytest.raises(ConfigError):
        parse_config(bad)
