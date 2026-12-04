"""虚拟表号 -> 下游线路地址 + 真实表号 的映射配置。

配置文件为 JSON（默认 ``config/routes.json``，可用环境变量
``METER_ROUTES_FILE`` 覆盖），启动时一次性加载并校验。示例::

    {
      "listen_host": "0.0.0.0",
      "listen_port": 1502,
      "request_timeout_ms": 1200,
      "reconnect_interval_ms": 1000,
      "downstream_tid_pool_size": 16,
      "routes": [
        {"virtual_unit": 101, "line": "line-a",
         "host": "meter-a", "port": 5020, "real_unit": 1},
        {"virtual_unit": 102, "line": "line-b",
         "host": "meter-b", "port": 5020, "real_unit": 1}
      ]
    }

旧主站只看到一个监听地址和一组“虚拟表号”；网关按本表把每个虚拟表号
路由到具体下游 TCP 地址上的真实单元号。同一个 ``(host, port)`` 上的
多条路由共享一条下游 Modbus 连接（各自独立 TID 池与收发循环）。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_ROUTES_FILE = "config/routes.json"
DEFAULT_LISTEN_HOST = "0.0.0.0"
DEFAULT_LISTEN_PORT = 1502
DEFAULT_REQUEST_TIMEOUT_MS = 1000
DEFAULT_RECONNECT_INTERVAL_MS = 1000
DEFAULT_TID_POOL_SIZE = 16


class ConfigError(ValueError):
    """路由配置非法。"""


@dataclass(frozen=True)
class Route:
    virtual_unit: int  # 旧主站在监听口上使用的虚拟表号（MBAP unit）
    line: str  # 线路名（仅用于展示/统计；同一 host:port 共享连接）
    host: str  # 下游 Modbus TCP 地址
    port: int
    real_unit: int  # 下游真实表号（下游 MBAP unit）
    note: str = ""

    @property
    def endpoint_key(self) -> tuple[str, int]:
        return (self.host, self.port)


@dataclass
class ListenerConfig:
    listen_host: str = DEFAULT_LISTEN_HOST
    listen_port: int = DEFAULT_LISTEN_PORT
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT_MS / 1000.0
    reconnect_interval: float = DEFAULT_RECONNECT_INTERVAL_MS / 1000.0
    downstream_tid_pool_size: int = DEFAULT_TID_POOL_SIZE
    routes: list[Route] = field(default_factory=list)
    source_path: str | None = None

    def route_for(self, virtual_unit: int) -> Route | None:
        for route in self.routes:
            if route.virtual_unit == virtual_unit:
                return route
        return None

    def lines(self) -> list[tuple[str, tuple[str, int], list[Route]]]:
        """按下游端点分组，返回 ``(线路显示名, (host,port), routes)``。"""
        groups: dict[tuple[str, int], list[Route]] = {}
        names: dict[tuple[str, int], str] = {}
        for route in self.routes:
            key = route.endpoint_key
            groups.setdefault(key, []).append(route)
            names.setdefault(key, route.line or f"{route.host}:{route.port}")
        return [(names[key], key, routes) for key, routes in groups.items()]


def _unit(value: object, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{what} 必须是 0..255 的整数，得到 {value!r}")
    if not 0 <= value <= 255:
        raise ConfigError(f"{what} 超出 0..255: {value}")
    return value


def _port(value: object, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{what} 必须是 1..65535 的整数，得到 {value!r}")
    if not 1 <= value <= 65535:
        raise ConfigError(f"{what} 超出 1..65535: {value}")
    return value


def parse_config(data: dict, source_path: str | None = None) -> ListenerConfig:
    if not isinstance(data, dict):
        raise ConfigError("配置根节点必须是 JSON 对象")

    def ms(key: str, default: int) -> float:
        raw = data.get(key + "_ms", default)
        if isinstance(raw, bool) or not isinstance(raw, (int, float)) or raw <= 0:
            raise ConfigError(f"{key}_ms 必须是正毫秒数，得到 {raw!r}")
        return float(raw) / 1000.0

    listen_host = str(data.get("listen_host", DEFAULT_LISTEN_HOST))
    listen_port = _port(data.get("listen_port", DEFAULT_LISTEN_PORT), "listen_port")
    pool = data.get("downstream_tid_pool_size", DEFAULT_TID_POOL_SIZE)
    if isinstance(pool, bool) or not isinstance(pool, int) or not 1 <= pool <= 65535:
        raise ConfigError(f"downstream_tid_pool_size 必须是 1..65535 的整数，得到 {pool!r}")

    raw_routes = data.get("routes")
    if not isinstance(raw_routes, list) or not raw_routes:
        raise ConfigError("routes 必须是非空数组（至少一条虚拟表号映射）")

    routes: list[Route] = []
    seen_virtual: set[int] = set()
    for i, item in enumerate(raw_routes):
        if not isinstance(item, dict):
            raise ConfigError(f"routes[{i}] 必须是对象")
        vu = _unit(item.get("virtual_unit"), f"routes[{i}].virtual_unit")
        if vu in seen_virtual:
            raise ConfigError(f"virtual_unit 重复: {vu}（每条虚拟表号只能映射一次）")
        seen_virtual.add(vu)
        host = str(item.get("host", "")).strip()
        if not host:
            raise ConfigError(f"routes[{i}].host 不能为空")
        port = _port(item.get("port"), f"routes[{i}].port")
        ru = _unit(item.get("real_unit"), f"routes[{i}].real_unit")
        line = str(item.get("line", f"{host}:{port}")).strip() or f"{host}:{port}"
        note = str(item.get("note", ""))
        routes.append(
            Route(
                virtual_unit=vu,
                line=line,
                host=host,
                port=port,
                real_unit=ru,
                note=note,
            )
        )

    return ListenerConfig(
        listen_host=listen_host,
        listen_port=listen_port,
        request_timeout=ms("request_timeout", DEFAULT_REQUEST_TIMEOUT_MS),
        reconnect_interval=ms(
            "reconnect_interval", DEFAULT_RECONNECT_INTERVAL_MS
        ),
        downstream_tid_pool_size=pool,
        routes=routes,
        source_path=source_path,
    )


def _resolve_path(path: str) -> Path:
    p = Path(path)
    if p.exists():
        return p
    # 相对路径优先相对当前工作目录；找不到再相对仓库根（app/ 的上一级）
    repo_root = Path(__file__).resolve().parent.parent
    candidate = repo_root / path
    if candidate.exists():
        return candidate
    return p  # 让调用方报“不存在”


def load_config(path: str | os.PathLike[str] = DEFAULT_ROUTES_FILE) -> ListenerConfig:
    resolved = _resolve_path(str(path))
    try:
        text = resolved.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"无法读取路由配置 {resolved}: {exc}") from exc
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ConfigError(f"路由配置 JSON 解析失败 {resolved}: {exc}") from exc
    config = parse_config(data, source_path=str(resolved))
    # 环境变量覆盖监听地址/端口/超时（容器与本地复用同一份文件时方便调整）
    host_override = os.getenv("MODBUS_LISTEN_HOST")
    if host_override:
        config.listen_host = host_override
    port_override = os.getenv("MODBUS_LISTEN_PORT")
    if port_override:
        config.listen_port = _port(int(port_override), "MODBUS_LISTEN_PORT")
    timeout_override = os.getenv("LISTENER_REQUEST_TIMEOUT_MS")
    if timeout_override:
        config.request_timeout = float(timeout_override) / 1000.0
    reconnect_override = os.getenv("LINE_RECONNECT_INTERVAL_MS")
    if reconnect_override:
        config.reconnect_interval = float(reconnect_override) / 1000.0
    pool_override = os.getenv("LISTENER_TID_POOL_SIZE")
    if pool_override:
        config.downstream_tid_pool_size = int(pool_override)
    return config


def config_from_env() -> ListenerConfig:
    return load_config(os.getenv("METER_ROUTES_FILE", DEFAULT_ROUTES_FILE))
