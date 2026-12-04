"""下游线路池：每个 ``(host, port)`` 端点一条带自动重连的 Modbus 连接。

监听口把虚拟表号的读请求转发到这里。与旧 HTTP 路径直接使用的
``ConnectionManager`` 不同，监听口的下游线路面向“故障恢复后主站无需
重连”的需求：

- 线路的 reader 发现断线/对端关闭时，``ModbusConnection`` 会失败其在途
  请求（监听口据此对*那些*请求回 0x0B），并把连接标记为不活；
- ``DownstreamLine`` 的后台看门狗按固定间隔尝试重建连接，请求路径上也会
  惰性触发一次重连（加锁、双重检查，并发请求只建一条连接）；
- 线路恢复后，新的读请求直接成功；主站到监听口的 TCP 连接始终不受影响。
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field

from .modbus import ConnectionDead, ModbusConnection, ModbusError

LOG = logging.getLogger("gateway.lines")

CONNECT_TIMEOUT_S = 2.0


@dataclass
class LineStatus:
    name: str
    host: str
    port: int
    alive: bool
    connect_attempts: int
    reconnects: int
    last_error: str | None
    last_connected_at: float | None
    stats: dict | None = field(default=None)


class DownstreamLine:
    """一条下游 Modbus TCP 线路（一个端点），断线自动重连。"""

    def __init__(
        self,
        name: str,
        host: str,
        port: int,
        tid_pool_size: int = 16,
        reconnect_interval: float = 1.0,
    ) -> None:
        self.name = name
        self.host = host
        self.port = port
        self.tid_pool_size = tid_pool_size
        self.reconnect_interval = max(0.05, reconnect_interval)

        self._conn: ModbusConnection | None = None
        self._connect_lock = asyncio.Lock()
        self._watchdog: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()

        self.connect_attempts = 0
        self.reconnects = 0
        self.last_error: str | None = None
        self.last_connected_at: float | None = None

    async def start(self) -> None:
        """启动看门狗；首次连接在看门狗之外再试一次，连不上也不阻塞启动。"""
        self._stop.clear()
        self._wake.clear()
        self._watchdog = asyncio.create_task(
            self._watchdog_loop(), name=f"line-watchdog[{self.name}]"
        )
        # 立即尝试一次，让健康线路在启动后马上可用；
        # 线路当前不可达时交给看门狗按间隔重连，不向上抛错。
        try:
            await self.ensure_connected()
        except ConnectionDead:
            pass

    async def close(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._watchdog is not None:
            self._watchdog.cancel()
            try:
                await self._watchdog
            except asyncio.CancelledError:
                pass
            except Exception as exc:  # noqa: BLE001 - 关闭路径仅记录
                LOG.debug("line %s watchdog ended with error: %s", self.name, exc)
            self._watchdog = None
        async with self._connect_lock:
            await self._close_conn_locked()

    async def _close_conn_locked(self) -> None:
        if self._conn is not None:
            try:
                await self._conn.close()
            except Exception as exc:  # noqa: BLE001 - 关闭清理
                LOG.debug("line %s close error: %s", self.name, exc)
            self._conn = None

    def _current(self) -> ModbusConnection | None:
        conn = self._conn
        if conn is not None and conn.alive:
            return conn
        return None

    async def ensure_connected(self) -> ModbusConnection:
        """返回一条活连接；必要时（串行）重建。连不上抛 ConnectionDead。"""
        conn = self._current()
        if conn is not None:
            return conn
        async with self._connect_lock:
            conn = self._current()  # 双重检查：可能别的请求刚建好
            if conn is not None:
                return conn
            await self._close_conn_locked()
            self.connect_attempts += 1
            new_conn = ModbusConnection(
                name=self.name,
                host=self.host,
                port=self.port,
                tid_pool_size=self.tid_pool_size,
            )
            try:
                await asyncio.wait_for(new_conn.start(), timeout=CONNECT_TIMEOUT_S)
            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {exc}"
                LOG.warning(
                    "line %s (%s:%s) connect failed #%d: %s",
                    self.name, self.host, self.port,
                    self.connect_attempts, self.last_error,
                )
                try:
                    await new_conn.close()
                except (OSError, RuntimeError):
                    # 连接本就没建起来，关闭清理失败可忽略
                    pass
                raise ConnectionDead(
                    f"downstream line {self.name} ({self.host}:{self.port}) "
                    f"unreachable: {self.last_error}"
                ) from exc
            self._conn = new_conn
            self.last_error = None
            self.last_connected_at = time.monotonic()
            if self.connect_attempts > 1:
                self.reconnects += 1
                LOG.info(
                    "line %s (%s:%s) reconnected after %d attempts",
                    self.name, self.host, self.port, self.connect_attempts,
                )
            else:
                LOG.info(
                    "line %s (%s:%s) connected", self.name, self.host, self.port
                )
            return new_conn

    def notify_dead(self) -> None:
        """读请求发现连接已死时调用：唤醒看门狗尽快重连。"""
        self._wake.set()

    async def read_register(
        self, real_unit: int, address: int, timeout: float
    ) -> tuple[int, int, int]:
        """经本线路读一个保持寄存器；线路问题/超时由调用方映射为 0x0B。"""
        conn = await self.ensure_connected()
        try:
            return await conn.read_holding_register(real_unit, address, timeout)
        except ConnectionDead:
            # reader 判死或写失败：旧连接已不可用，唤醒重连，错误上抛
            self.notify_dead()
            raise
        except ModbusError:
            # 超时 / 池耗尽 / 对端异常等：连接本身可能仍活，不触发重连
            raise

    async def _watchdog_loop(self) -> None:
        try:
            while not self._stop.is_set():
                if self._current() is None:
                    try:
                        await self.ensure_connected()
                    except ConnectionDead:
                        pass
                # 每轮尝试后至少间隔 reconnect_interval 再巡检，避免线路
                # 永久不可达时紧密重连打满 CPU；notify_dead() 可提前唤醒。
                self._wake.clear()
                try:
                    await asyncio.wait_for(
                        self._wake.wait(), timeout=self.reconnect_interval
                    )
                except TimeoutError:
                    pass
        except asyncio.CancelledError:
            raise
        except Exception:
            # logging.exception 会自动带上当前异常与堆栈
            LOG.exception("line %s watchdog loop error", self.name)

    def status(self) -> LineStatus:
        conn = self._conn
        stats = conn.stats().__dict__ if conn is not None else None
        return LineStatus(
            name=self.name,
            host=self.host,
            port=self.port,
            alive=conn is not None and conn.alive,
            connect_attempts=self.connect_attempts,
            reconnects=self.reconnects,
            last_error=self.last_error,
            last_connected_at=self.last_connected_at,
            stats=stats,
        )


class LinePool:
    """按端点聚合的线路集合，生命周期随监听口启停。"""

    def __init__(self, config) -> None:
        self._lines: dict[tuple[str, int], DownstreamLine] = {}
        for name, key, _routes in config.lines():
            host, port = key
            self._lines[key] = DownstreamLine(
                name=name,
                host=host,
                port=port,
                tid_pool_size=config.downstream_tid_pool_size,
                reconnect_interval=config.reconnect_interval,
            )

    def get(self, host: str, port: int) -> DownstreamLine:
        line = self._lines.get((host, port))
        if line is None:  # 配置校验保证不会发生，防御一下
            raise KeyError(f"no downstream line for {host}:{port}")
        return line

    async def start_all(self) -> None:
        for line in self._lines.values():
            await line.start()

    async def close_all(self) -> None:
        for line in list(self._lines.values()):
            await line.close()
        self._lines.clear()

    def statuses(self) -> list[dict]:
        result = []
        for line in self._lines.values():
            st = line.status()
            result.append(
                {
                    "name": st.name,
                    "host": st.host,
                    "port": st.port,
                    "alive": st.alive,
                    "connect_attempts": st.connect_attempts,
                    "reconnects": st.reconnects,
                    "last_error": st.last_error,
                    "stats": st.stats,
                }
            )
        return result
