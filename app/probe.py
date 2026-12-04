"""HTTP 试读入口使用的 Modbus TCP 探针：作为普通主站连到网关监听口。

``GET /proxy/read`` 会调用 :func:`probe_read`，在网关进程内新建一条到
监听口的真实 TCP 连接、发一帧 03 单寄存器读、收回帧解析。因此该 HTTP
入口的每一次试读都**实际经过新监听口**（loopback TCP），而不是直接调用
路由转发逻辑。
"""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass

from .modbus_codec import (
    build_read_request,
    parse_read_pdu,
    read_frame,
)


@dataclass
class ProbeResult:
    ok: bool
    tid: int
    unit: int
    address: int
    value: int | None = None
    exception_code: int | None = None
    exception_text: str | None = None
    elapsed_ms: float = 0.0
    error: str | None = None
    response_hex: str | None = None

    def to_dict(self) -> dict:
        return {
            "ok": self.ok,
            "transaction": self.tid,
            "virtual_unit": self.unit,
            "address": self.address,
            "value": self.value,
            "modbus_exception_code": (
                f"0x{self.exception_code:02x}"
                if self.exception_code is not None
                else None
            ),
            "exception_code": self.exception_code,
            "exception_text": self.exception_text,
            "elapsed_ms": round(self.elapsed_ms, 2),
            "error": self.error,
            "response_hex": self.response_hex,
        }


def random_tid() -> int:
    return random.randint(1, 65535)


async def probe_read(
    host: str,
    port: int,
    virtual_unit: int,
    address: int,
    timeout: float = 2.0,
    tid: int | None = None,
) -> ProbeResult:
    """对监听口发起一次真实 Modbus TCP 读；任何结果都封装成 ProbeResult。"""
    use_tid = tid if tid is not None else random_tid()
    started = time.monotonic()
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=min(timeout, 3.0)
        )
    except (TimeoutError, OSError) as exc:
        return ProbeResult(
            ok=False,
            tid=use_tid,
            unit=virtual_unit,
            address=address,
            elapsed_ms=(time.monotonic() - started) * 1000,
            error=f"cannot connect to listener {host}:{port}: {type(exc).__name__}: {exc}",
        )

    try:
        frame = build_read_request(use_tid, virtual_unit, address)
        writer.write(frame)
        await writer.drain()
        try:
            resp = await asyncio.wait_for(read_frame(reader), timeout=timeout)
        except TimeoutError:
            return ProbeResult(
                ok=False,
                tid=use_tid,
                unit=virtual_unit,
                address=address,
                elapsed_ms=(time.monotonic() - started) * 1000,
                error=f"no response from listener within {timeout}s",
            )
        except (asyncio.IncompleteReadError, ConnectionError, OSError, ValueError) as exc:
            return ProbeResult(
                ok=False,
                tid=use_tid,
                unit=virtual_unit,
                address=address,
                elapsed_ms=(time.monotonic() - started) * 1000,
                error=f"bad listener response: {type(exc).__name__}: {exc}",
            )

        elapsed = (time.monotonic() - started) * 1000
        parsed = parse_read_pdu(resp.pdu)
        result = ProbeResult(
            ok=parsed.ok,
            tid=resp.tid,  # 实际回包 TID（应等于请求 TID）
            unit=resp.unit,  # 实际回包单元号（应等于虚拟表号）
            address=address,
            value=parsed.value,
            exception_code=parsed.exception_code,
            exception_text=parsed.exception_text,
            elapsed_ms=elapsed,
            response_hex=" ".join(f"{b:02x}" for b in resp.pdu),
        )
        # 协议关联校验：监听口必须原样带回 TID 与虚拟单元号
        if resp.tid != use_tid:
            result.error = f"tid mismatch: sent {use_tid}, got {resp.tid}"
            result.ok = False
        if resp.unit != virtual_unit:
            result.error = (
                f"virtual unit mismatch: sent {virtual_unit}, got {resp.unit}"
            )
            result.ok = False
        return result
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except (ConnectionError, OSError, RuntimeError):
            pass
