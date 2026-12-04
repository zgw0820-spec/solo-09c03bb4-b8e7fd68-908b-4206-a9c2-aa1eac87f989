"""网关的只读 Modbus TCP 监听口（旧监控主站的唯一接入地址）。

协议行为
--------
- 主站（旧监控系统）连到 ``config.listen_host:listen_port``，按标准
  Modbus TCP 发功能码 03、单寄存器读，单元号填**虚拟表号**。
- 监听口按 ``routes.json`` 把虚拟表号映射到下游 ``(host, port, real_unit)``，
  经 :class:`~app.line_pool.LinePool` 的真实 TCP 连接转发给实表。
- 回给主站的帧 **MBAP 事务号与单元号一律使用请求里的原值**（主站 TID、
  虚拟表号）；下游自己的 TID 只在网关内部使用，主站无感知。
- 关联隔离：
  * 不同主站 = 不同 TCP 连接，每连接独立收包/写锁/请求任务，两个主站
    同时用同一个 TID 也各回各的包，绝不串；
  * 同一主站一条连接上并发读多路时，每请求一个独立转发任务，一路失败
    只影响该请求，另一路并发继续、不等它。
- 异常约定：
  * 未配置的虚拟表号 -> Modbus 异常 0x0A（网关路径不可用）；
  * 下游断线 / 连不上 / 超时 / 事务池耗尽 / 协议错误 -> 异常 0x0B
    （网关目标设备无应答），只回给对应请求；
  * 下游回的 Modbus 异常码（如 0x02 非法地址）原样透传给主站；
  * 只接受 0x03 且 quantity=1；其他功能码回 0x01，quantity 非 1 回 0x03。
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field

from .line_pool import LinePool
from .modbus import (
    ConnectionDead,
    ModbusError,
    ModbusException,
    PoolExhausted,
    ReadTimeout,
)
from .modbus_codec import (
    EX_GATEWAY_PATH_UNAVAILABLE,
    EX_GATEWAY_TARGET_FAILED_TO_RESPOND,
    EX_ILLEGAL_DATA_VALUE,
    EX_ILLEGAL_FUNCTION,
    FC_READ_HOLDING,
    build_exception_response,
    build_read_response,
    decode_hex,
    read_frame,
)
from .routes_config import ListenerConfig

LOG = logging.getLogger("gateway.listener")


@dataclass
class ListenerCounters:
    masters_accepted: int = 0
    masters_active: int = 0
    requests_total: int = 0
    reads_ok: int = 0
    exc_path_unavailable_0a: int = 0
    exc_target_failed_0b: int = 0
    exc_passthrough: dict[int, int] = field(default_factory=dict)
    unsupported_fc: int = 0
    bad_frames: int = 0
    send_errors: int = 0
    by_virtual_unit: dict[int, dict[str, int]] = field(default_factory=dict)

    def bump_unit(self, unit: int, key: str) -> None:
        bucket = self.by_virtual_unit.setdefault(
            unit, {"requests": 0, "ok": 0, "exc_0a": 0, "exc_0b": 0, "exc_other": 0}
        )
        bucket[key] = bucket.get(key, 0) + 1


class ModbusListener:
    """Modbus TCP 从站形态的只读监听口：把虚拟表号代理到下游实表。"""

    def __init__(
        self,
        config: ListenerConfig,
        line_pool: LinePool | None = None,
    ) -> None:
        self.config = config
        self.pool = line_pool or LinePool(config)
        self._server: asyncio.AbstractServer | None = None
        self._bound_port: int | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._master_connections: set[asyncio.StreamWriter] = set()
        self.counters = ListenerCounters()
        self._started_at: float | None = None

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    async def start(self) -> None:
        await self.pool.start_all()
        self._server = await asyncio.start_server(
            self._handle_master,
            self.config.listen_host,
            self.config.listen_port,
        )
        sockets = self._server.sockets or []
        if sockets:
            self._bound_port = sockets[0].getsockname()[1]
        self._started_at = time.monotonic()
        LOG.info(
            "Modbus listener on %s:%s with %d routes -> %d downstream lines",
            self.config.listen_host,
            self._bound_port or self.config.listen_port,
            len(self.config.routes),
            len(self.config.lines()),
        )

    @property
    def port(self) -> int:
        """实际绑定端口（配置端口为 0 时是内核分配的临时端口）。"""
        return self._bound_port or self.config.listen_port

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except (OSError, RuntimeError):
                pass
            self._server = None
        # 关掉所有主站连接，解除还在等下游的转发任务
        for writer in list(self._master_connections):
            try:
                writer.close()
            except (OSError, RuntimeError):
                pass
        await asyncio.gather(
            *[self._cancel_task(t) for t in list(self._tasks)],
            return_exceptions=True,
        )
        self._tasks.clear()
        await self.pool.close_all()
        LOG.info("Modbus listener stopped")

    @staticmethod
    async def _cancel_task(task: asyncio.Task[None]) -> None:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception as exc:  # noqa: BLE001 - 关闭路径仅记录
            LOG.debug("forward task ended with error: %s", exc)

    def _spawn(self, coro) -> asyncio.Task[None]:
        task = asyncio.create_task(coro, name="listener-forward")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    # ------------------------------------------------------------------ #
    # 主站连接处理
    # ------------------------------------------------------------------ #
    async def _handle_master(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        self.counters.masters_accepted += 1
        self.counters.masters_active += 1
        self._master_connections.add(writer)
        write_lock = asyncio.Lock()
        LOG.info("master connected from %s (active=%d)", peer, self.counters.masters_active)
        try:
            while True:
                try:
                    frame = await read_frame(reader)
                except asyncio.IncompleteReadError:
                    break
                except (ConnectionError, OSError, ValueError) as exc:
                    # 非法 MBAP / 连接错误：无法可靠对齐帧边界，关闭该主站连接
                    self.counters.bad_frames += 1
                    LOG.warning("master %s bad frame/connection: %s", peer, exc)
                    break
                if frame is None:
                    break  # 干净 EOF

                tid, unit, pdu = frame.tid, frame.unit, frame.pdu
                if not pdu:
                    self.counters.bad_frames += 1
                    break

                fc = pdu[0]
                if fc != FC_READ_HOLDING:
                    # 只读口：写/其他功能码一律拒绝，回标准异常 0x01
                    self.counters.unsupported_fc += 1
                    self.counters.requests_total += 1
                    self.counters.bump_unit(unit, "requests")
                    await self._safe_send(
                        writer,
                        write_lock,
                        build_exception_response(tid, unit, fc, EX_ILLEGAL_FUNCTION),
                    )
                    continue

                if len(pdu) < 5:
                    self.counters.bad_frames += 1
                    break
                address = int.from_bytes(pdu[1:3], "big")
                quantity = int.from_bytes(pdu[3:5], "big")
                if quantity != 1:
                    # 本监听口只转发单寄存器读（需求明确为 quantity=1）
                    self.counters.requests_total += 1
                    self.counters.unsupported_fc += 1
                    self.counters.bump_unit(unit, "requests")
                    await self._safe_send(
                        writer,
                        write_lock,
                        build_exception_response(
                            tid, unit, FC_READ_HOLDING, EX_ILLEGAL_DATA_VALUE
                        ),
                    )
                    continue

                # 每请求一个独立任务：同一连接上多路并发，互不等待；
                # 响应顺序可以与请求顺序不同，主站按回包 TID 自行配对。
                self._spawn(
                    self._serve_request(
                        writer=writer,
                        write_lock=write_lock,
                        master_tid=tid,
                        virtual_unit=unit,
                        address=address,
                    )
                )
        finally:
            # masters_accepted 是累计计数；masters_active 是当前连接数仪表
            self.counters.masters_active -= 1
            self._master_connections.discard(writer)
            try:
                writer.close()
                await writer.wait_closed()
            except (ConnectionError, OSError, RuntimeError):
                pass
            LOG.info("master disconnected from %s (active=%d)", peer, self.counters.masters_active)

    async def _safe_send(
        self,
        writer: asyncio.StreamWriter,
        write_lock: asyncio.Lock,
        frame: bytes,
    ) -> bool:
        """加锁写一帧，保证同一主站连接上的并发回包不交错。"""
        try:
            async with write_lock:
                writer.write(frame)
                await writer.drain()
            return True
        except (ConnectionError, OSError, RuntimeError) as exc:
            self.counters.send_errors += 1
            LOG.debug("send to master failed: %s frame=%s", exc, decode_hex(frame))
            return False

    # ------------------------------------------------------------------ #
    # 单请求转发
    # ------------------------------------------------------------------ #
    async def _serve_request(
        self,
        writer: asyncio.StreamWriter,
        write_lock: asyncio.Lock,
        master_tid: int,
        virtual_unit: int,
        address: int,
    ) -> None:
        self.counters.requests_total += 1
        self.counters.bump_unit(virtual_unit, "requests")
        started = time.monotonic()

        route = self.config.route_for(virtual_unit)
        if route is None:
            # 未配置的虚拟表号：0x0A，帧头仍原样带回主站 TID/虚拟单元号
            self.counters.exc_path_unavailable_0a += 1
            self.counters.bump_unit(virtual_unit, "exc_0a")
            frame = build_exception_response(
                master_tid,
                virtual_unit,
                FC_READ_HOLDING,
                EX_GATEWAY_PATH_UNAVAILABLE,
            )
            LOG.info(
                "tid=%d vunit=%d addr=%d -> 0x0A unconfigured",
                master_tid, virtual_unit, address,
            )
            await self._safe_send(writer, write_lock, frame)
            return

        try:
            line = self.pool.get(route.host, route.port)
            _down_tid, value, _real_unit = await line.read_register(
                route.real_unit, address, self.config.request_timeout
            )
        except ModbusException as exc:
            # 下游 Modbus 异常码照传（包括 0x02 等），只换 MBAP 头里的
            # TID/单元号为“主站原值 + 虚拟表号”。
            code = exc.exception_code
            self.counters.exc_passthrough[code] = (
                self.counters.exc_passthrough.get(code, 0) + 1
            )
            self.counters.bump_unit(virtual_unit, "exc_other")
            frame = build_exception_response(
                master_tid, virtual_unit, FC_READ_HOLDING, code
            )
            elapsed = (time.monotonic() - started) * 1000
            LOG.info(
                "tid=%d vunit=%d -> %s real=%d addr=%d -> downstream exception 0x%02x (%.0fms)",
                master_tid, virtual_unit, route.line, route.real_unit,
                address, code, elapsed,
            )
            await self._safe_send(writer, write_lock, frame)
            return
        except (TimeoutError, ReadTimeout, PoolExhausted, ConnectionDead, ModbusError, OSError) as exc:
            # 断线 / 等不到应答 / 拿不到下游 TID / 协议错误：
            # 只对这一个请求回 0x0B，同连接上其他请求不受影响。
            self.counters.exc_target_failed_0b += 1
            self.counters.bump_unit(virtual_unit, "exc_0b")
            frame = build_exception_response(
                master_tid,
                virtual_unit,
                FC_READ_HOLDING,
                EX_GATEWAY_TARGET_FAILED_TO_RESPOND,
            )
            elapsed = (time.monotonic() - started) * 1000
            LOG.warning(
                "tid=%d vunit=%d -> %s %s:%s real=%d addr=%d -> 0x0B (%s, %.0fms)",
                master_tid, virtual_unit, route.line, route.host, route.port,
                route.real_unit, address, type(exc).__name__, elapsed,
            )
            await self._safe_send(writer, write_lock, frame)
            return

        self.counters.reads_ok += 1
        self.counters.bump_unit(virtual_unit, "ok")
        # 关键：回包 TID = 主站请求 TID；unit = 主站请求的虚拟表号。
        frame = build_read_response(master_tid, virtual_unit, value)
        elapsed = (time.monotonic() - started) * 1000
        LOG.info(
            "tid=%d vunit=%d (%s -> %s:%s real=%d) addr=%d -> value=%d (%.1fms)",
            master_tid, virtual_unit, route.line, route.host, route.port,
            route.real_unit, address, value, elapsed,
        )
        await self._safe_send(writer, write_lock, frame)

    # ------------------------------------------------------------------ #
    # 观测
    # ------------------------------------------------------------------ #
    def routes_view(self) -> list[dict]:
        return [
            {
                "virtual_unit": r.virtual_unit,
                "line": r.line,
                "downstream_host": r.host,
                "downstream_port": r.port,
                "real_unit": r.real_unit,
                "note": r.note,
            }
            for r in self.config.routes
        ]

    def stats(self) -> dict:
        c = self.counters
        uptime = (
            time.monotonic() - self._started_at if self._started_at else 0.0
        )
        return {
            "listen_host": self.config.listen_host,
            "listen_port": self.port,
            "request_timeout_ms": int(self.config.request_timeout * 1000),
            "uptime_s": round(uptime, 1),
            "masters_accepted_total": c.masters_accepted,
            "masters_active": c.masters_active,
            "requests_total": c.requests_total,
            "reads_ok": c.reads_ok,
            "exceptions": {
                "0x0A_path_unavailable": c.exc_path_unavailable_0a,
                "0x0B_target_failed": c.exc_target_failed_0b,
                "downstream_passthrough": {
                    f"0x{code:02x}": count
                    for code, count in sorted(c.exc_passthrough.items())
                },
                "unsupported_fc": c.unsupported_fc,
                "bad_frames": c.bad_frames,
                "send_errors": c.send_errors,
            },
            "by_virtual_unit": c.by_virtual_unit,
            "downstream_lines": self.pool.statuses(),
        }
