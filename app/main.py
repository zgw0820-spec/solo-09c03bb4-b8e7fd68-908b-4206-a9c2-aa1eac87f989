"""厂务 Modbus TCP 读表网关（FastAPI）。

两套读表路径并存：

1. 原有 HTTP 读表 ``GET /meters/read``：经 ``ConnectionManager`` 的默认
   下游连接（``MODBUS_HOST:MODBUS_PORT``）走网关内部 TID 池，行为与之前
   完全一致（并发乱序、超时回收、迟到包丢弃等）。
2. 新增只读 Modbus 监听口（:mod:`app.listener`，默认 :1502）：旧监控主站
   用一个 TCP 地址 + 虚拟表号接入，网关按 ``config/routes.json`` 映射到
   两条线路上同号实表。``GET /proxy/read`` 是“实际经过该监听口”的 HTTP
   试读入口（在进程内作为普通 Modbus 主站回连监听口）。
"""

from __future__ import annotations

import contextlib
import os
import time

from fastapi import FastAPI, HTTPException, Query, Request
from pydantic import BaseModel, Field

from .listener import ModbusListener
from .manager import ConnectionManager
from .modbus import (
    ConnectionDead,
    ModbusException,
    PoolExhausted,
    ReadTimeout,
)
from .probe import probe_read
from .routes_config import ConfigError, config_from_env


def _env_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


class ReadResponse(BaseModel):
    ok: bool
    reason: str | None = None
    connection: str
    transaction: int | None = Field(
        default=None,
        description="Modbus MBAP 事务号；池耗尽未发出时为 null",
    )
    unit: int
    address: int
    value: int | None = None
    elapsed_ms: float


class NewConnection(BaseModel):
    host: str
    port: int = Field(ge=1, le=65535)


def create_app() -> FastAPI:
    """构建网关应用；环境变量在 lifespan 启动时读取（便于测试注入）。"""
    app = FastAPI(title="Factory Modbus Gateway", version="2.0.0")

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        # ---- 原 HTTP 读表路径的默认连接管理器 ----
        modbus_host = os.getenv("MODBUS_HOST", "meter")
        modbus_port = _env_int("MODBUS_PORT", 5020)
        tid_pool_size = _env_int("TID_POOL_SIZE", 8)
        manager = ConnectionManager(modbus_host, modbus_port, tid_pool_size)
        await manager.startup()
        app.state.manager = manager

        # ---- 新的只读 Modbus 监听口 + 虚拟表号映射 ----
        listener: ModbusListener | None = None
        listener_error: str | None = None
        try:
            route_config = config_from_env()
            listener = ModbusListener(route_config)
            await listener.start()
            app.state.listener = listener
        except (ConfigError, OSError, ValueError) as exc:
            # 路由配置非法 / 监听端口被占：不让整个网关（含原 HTTP 路径）挂掉，
            # 记录错误，/listener/* 与 /proxy/read 会给出明确 503。
            listener_error = f"{type(exc).__name__}: {exc}"
            app.state.listener = None
            app.state.listener_error = listener_error
            print(f"[gateway] Modbus listener failed to start: {listener_error}", flush=True)

        try:
            yield
        finally:
            if listener is not None:
                await listener.close()
            await manager.shutdown()

    app.router.lifespan_context = lifespan

    def _manager(request: Request) -> ConnectionManager:
        manager: ConnectionManager | None = getattr(request.app.state, "manager", None)
        if manager is None:
            raise HTTPException(status_code=503, detail="gateway manager not started")
        return manager

    def _listener(request: Request) -> ModbusListener:
        listener: ModbusListener | None = getattr(request.app.state, "listener", None)
        if listener is None:
            err = getattr(request.app.state, "listener_error", "listener unavailable")
            raise HTTPException(
                status_code=503, detail=f"Modbus listener is not running: {err}"
            )
        return listener

    @app.get("/health")
    async def health(request: Request) -> dict:
        manager = _manager(request)
        listener: ModbusListener | None = getattr(request.app.state, "listener", None)
        return {
            "status": "ok",
            "default_connection": manager.default_name(),
            "modbus_listener": (
                {
                    "host": listener.config.listen_host,
                    "port": listener.port,
                    "routes": len(listener.config.routes),
                    "masters_active": listener.counters.masters_active,
                }
                if listener is not None
                else {"running": False, "error": getattr(request.app.state, "listener_error", None)}
            ),
        }

    # ------------------------------------------------------------------ #
    # 原有 HTTP 读表接口（行为保持不变）
    # ------------------------------------------------------------------ #
    @app.get("/meters/read", response_model=ReadResponse)
    async def read_meter(
        request: Request,
        unit: int = Query(ge=0, le=255, description="表号 / Modbus 单元号"),
        address: int = Query(ge=0, le=65535, description="单个保持寄存器地址"),
        timeout: float = Query(gt=0, le=60, description="等待时限（秒）"),
        connection: str | None = Query(default=None, description="连接号，缺省用默认连接"),
    ) -> ReadResponse:
        manager = _manager(request)
        started = time.monotonic()
        try:
            conn = manager.get(connection)
        except KeyError:
            raise HTTPException(status_code=404, detail=f"unknown connection: {connection!r}")
        except ConnectionDead as exc:
            raise HTTPException(status_code=503, detail=str(exc))

        try:
            tid, value, _ = await conn.read_holding_register(unit, address, timeout)
        except ReadTimeout as exc:
            # 超时仍是正常业务响应：200 + ok=false，事务号回带给调用方对账
            return ReadResponse(
                ok=False,
                reason="timeout",
                connection=conn.name,
                transaction=exc.tid,
                unit=unit,
                address=address,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
        except PoolExhausted as exc:
            # 事务号池在时限内拿不到号：请求根本没发出去
            raise HTTPException(status_code=503, detail=str(exc))
        except ModbusException as exc:
            raise HTTPException(status_code=502, detail=str(exc))
        except ConnectionDead as exc:
            raise HTTPException(status_code=503, detail=str(exc))

        return ReadResponse(
            ok=True,
            connection=conn.name,
            transaction=tid,
            unit=unit,
            address=address,
            value=value,
            elapsed_ms=(time.monotonic() - started) * 1000,
        )

    @app.post("/connections", status_code=201)
    async def create_connection(request: Request, body: NewConnection) -> dict:
        """新开一条连接；旧连接上尚未超时的读表继续在旧连接上等待，互不干扰。"""
        manager = _manager(request)
        name = await manager.open_connection(body.host, body.port)
        return {"connection": name, "host": body.host, "port": body.port}

    @app.get("/connections")
    async def list_connections(request: Request) -> dict:
        manager = _manager(request)
        return {"default": manager.default_name(), "connections": manager.list_connections()}

    @app.get("/connections/{name}/stats")
    async def connection_stats(request: Request, name: str) -> dict:
        manager = _manager(request)
        try:
            conn = manager.get(name)
        except KeyError:
            raise HTTPException(status_code=404, detail=f"unknown connection: {name!r}")
        return {
            "connection": name,
            "stats": conn.stats().__dict__,
            "graveyard": conn.graveyard(),
        }

    # ------------------------------------------------------------------ #
    # 新增：Modbus 监听口的映射观测 + 经监听口的 HTTP 试读入口
    # ------------------------------------------------------------------ #
    @app.get("/listener/routes")
    async def listener_routes(request: Request) -> dict:
        listener = _listener(request)
        return {
            "listen_host": listener.config.listen_host,
            "listen_port": listener.port,
            "request_timeout_ms": int(listener.config.request_timeout * 1000),
            "routes": listener.routes_view(),
        }

    @app.get("/listener/stats")
    async def listener_stats(request: Request) -> dict:
        listener = _listener(request)
        return listener.stats()

    @app.get("/proxy/read")
    async def proxy_read_via_listener(
        request: Request,
        virtual_unit: int = Query(
            ge=0, le=255, description="虚拟表号（监听口 MBAP 单元号，见 routes.json）"
        ),
        address: int = Query(ge=0, le=65535, description="单个保持寄存器地址"),
        timeout: float = Query(gt=0, le=30, default=3.0, description="试读等待时限（秒）"),
        transaction: int | None = Query(
            default=None, ge=1, le=65535, description="指定监听口请求 TID；缺省随机"
        ),
    ) -> dict:
        """HTTP 试读入口：在网关进程内作为 Modbus 主站回连新监听口，
        真实经过 TCP 监听口完成 03 读，并把监听口回帧（含原样带回的
        虚拟表号/事务号或异常码）原样汇总返回。"""
        listener = _listener(request)
        probe_host = os.getenv("PROBE_LISTEN_HOST", "127.0.0.1")
        result = await probe_read(
            host=probe_host,
            port=listener.port,
            virtual_unit=virtual_unit,
            address=address,
            timeout=timeout,
            tid=transaction,
        )
        payload = result.to_dict()
        payload["via"] = f"tcp://{probe_host}:{listener.port} (modbus-listener)"
        route = listener.config.route_for(virtual_unit)
        payload["route"] = (
            {
                "virtual_unit": route.virtual_unit,
                "line": route.line,
                "downstream_host": route.host,
                "downstream_port": route.port,
                "real_unit": route.real_unit,
                "note": route.note,
            }
            if route is not None
            else None
        )
        # 连不上监听口本身属于网关内部故障 -> 503；监听口回了 Modbus 异常
        # （0x0A/0x0B/下游透传）是正常协议应答，HTTP 200 + ok=false。
        if result.error and result.exception_code is None and result.value is None:
            raise HTTPException(status_code=503, detail=payload)
        return payload

    return app


# uvicorn app.main:app 使用的默认应用；测试也可调用 create_app() 获得
# 独立配置的应用实例。
app = create_app()
