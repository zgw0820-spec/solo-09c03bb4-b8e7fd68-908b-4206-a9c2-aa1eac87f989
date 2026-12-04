#!/usr/bin/env python3
"""监听口演示探针：用真实 Modbus TCP 帧访问网关新监听口（默认 127.0.0.1:1502）。

只依赖 Python 标准库，系统 python3 即可运行。

子命令
------
read        单次读：``modbus_probe.py read --unit 101 --addr 100 [--tid 1234]``
concurrent  【同一主站一条连接】并发读两个虚拟表（两路），按回包 TID 配对，
            打印各自耗时与总耗时（慢/故障一路不挡另一路）。
same-tid    【两个不同主站】各开一条 TCP 连接、刻意使用同一个 TID 并发读，
            验证回包按连接隔离、不串包（回包仍带各自的虚拟表号）。
session     【同一条主站连接】周期性连读，用于故障/恢复演练：
            下游线路断掉期间该连接上的读收到 0x0B，恢复后自动重新成功，
            全程不重连监听口。

输出：每个结果一个 JSON 对象（stdout），过程信息走 stderr。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
from dataclasses import dataclass

MBAP_SIZE = 7
FC_READ = 0x03
FC_EXC_BIT = 0x80

EXC_TEXT = {
    0x01: "illegal function",
    0x02: "illegal data address",
    0x03: "illegal data value",
    0x0A: "gateway path unavailable (virtual unit not mapped)",
    0x0B: "gateway target device failed to respond",
}


def log(msg: str) -> None:
    print(f"[probe] {msg}", file=sys.stderr, flush=True)


def build_read(tid: int, unit: int, address: int) -> bytes:
    pdu = bytes([FC_READ]) + address.to_bytes(2, "big") + (1).to_bytes(2, "big")
    return (
        tid.to_bytes(2, "big")
        + (0).to_bytes(2, "big")
        + (len(pdu) + 1).to_bytes(2, "big")
        + bytes([unit])
        + pdu
    )


async def read_frame(reader: asyncio.StreamReader) -> tuple[int, int, bytes]:
    header = await reader.readexactly(MBAP_SIZE)
    tid = int.from_bytes(header[0:2], "big")
    length = int.from_bytes(header[4:6], "big")
    unit = header[6]
    pdu = await reader.readexactly(length - 1)
    return tid, unit, pdu


def parse_pdu(pdu: bytes) -> dict:
    if not pdu:
        return {"kind": "empty"}
    fc = pdu[0]
    if fc == FC_READ | FC_EXC_BIT:
        code = pdu[1] if len(pdu) > 1 else -1
        return {
            "kind": "exception",
            "exception_code": code,
            "exception_hex": f"0x{code:02x}",
            "exception_text": EXC_TEXT.get(code, "unknown"),
        }
    if fc == FC_READ and len(pdu) >= 4 and pdu[1] == 2:
        return {"kind": "ok", "value": int.from_bytes(pdu[2:4], "big")}
    return {"kind": "malformed", "fc": fc, "hex": pdu.hex()}


@dataclass
class FrameResult:
    sent_tid: int
    sent_unit: int
    address: int
    recv_tid: int | None
    recv_unit: int | None
    parsed: dict
    elapsed_ms: float
    error: str | None = None

    def to_dict(self) -> dict:
        d = {
            "sent_tid": self.sent_tid,
            "sent_virtual_unit": self.sent_unit,
            "address": self.address,
            "recv_tid": self.recv_tid,
            "recv_virtual_unit": self.recv_unit,
            "tid_echo_ok": self.recv_tid == self.sent_tid,
            "unit_echo_ok": self.recv_unit == self.sent_unit,
            "elapsed_ms": round(self.elapsed_ms, 1),
            "error": self.error,
        }
        d.update(self.parsed)
        return d


class MasterSession:
    """一条到监听口的主站连接 + 后台收包分发（按 TID 配对）。"""

    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self._pending: dict[int, asyncio.Future[tuple[int, int, bytes]]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self._lock = asyncio.Lock()
        self.closed = False

    async def connect(self) -> None:
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        self._reader_task = asyncio.create_task(self._recv_loop(), name="probe-recv")

    async def _recv_loop(self) -> None:
        assert self.reader is not None
        try:
            while True:
                tid, unit, pdu = await read_frame(self.reader)
                fut = self._pending.pop(tid, None)
                if fut is not None and not fut.done():
                    fut.set_result((tid, unit, pdu))
                else:
                    log(f"收到无在途请求的回包 tid={tid} unit={unit}（丢弃）")
        except asyncio.IncompleteReadError:
            pass
        except (ConnectionError, OSError) as exc:
            log(f"收包连接断开: {exc}")

    async def read(self, unit: int, address: int, tid: int | None = None) -> FrameResult:
        use_tid = tid if tid is not None else random.randint(1, 65535)
        assert self.writer is not None
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[tuple[int, int, bytes]] = loop.create_future()
        self._pending[use_tid] = fut
        started = time.monotonic()
        try:
            async with self._lock:
                self.writer.write(build_read(use_tid, unit, address))
                await self.writer.drain()
            try:
                recv_tid, recv_unit, pdu = await asyncio.wait_for(fut, timeout=self.timeout)
            except TimeoutError:
                self._pending.pop(use_tid, None)
                return FrameResult(
                    use_tid, unit, address, None, None,
                    {"kind": "timeout"}, (time.monotonic() - started) * 1000,
                    error=f"timeout after {self.timeout}s",
                )
            return FrameResult(
                use_tid, unit, address, recv_tid, recv_unit,
                parse_pdu(pdu), (time.monotonic() - started) * 1000,
            )
        except (ConnectionError, OSError) as exc:
            self._pending.pop(use_tid, None)
            return FrameResult(
                use_tid, unit, address, None, None,
                {"kind": "transport_error"}, (time.monotonic() - started) * 1000,
                error=f"{type(exc).__name__}: {exc}",
            )

    async def close(self) -> None:
        self.closed = True
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
            except Exception as exc:  # noqa: BLE001 - 关闭路径
                log(f"收包任务结束异常: {exc}")
        if self.writer is not None:
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except (ConnectionError, OSError, RuntimeError):
                pass


async def cmd_read(args) -> int:
    async with _session(args) as s:
        result = await s.read(args.unit, args.addr, args.tid)
    print(json.dumps(result.to_dict(), ensure_ascii=False))
    return 0 if result.error is None and result.parsed.get("kind") in ("ok", "exception") else 2


class _session:
    def __init__(self, args):
        self.args = args
        self.s = MasterSession(args.host, args.port, args.timeout)

    async def __aenter__(self) -> MasterSession:
        await self.s.connect()
        return self.s

    async def __aexit__(self, *exc) -> None:
        await self.s.close()


async def cmd_concurrent(args) -> int:
    """同一主站一条连接并发读两路。"""
    async with _session(args) as s:
        t0 = time.monotonic()
        ra, rb = await asyncio.gather(
            s.read(args.unit_a, args.addr, tid=args.tid_a or 1001),
            s.read(args.unit_b, args.addr, tid=args.tid_b or 1002),
        )
        total = (time.monotonic() - t0) * 1000
    out = {
        "scenario": "same-master-one-connection-concurrent-two-lines",
        "total_elapsed_ms": round(total, 1),
        "line_a": ra.to_dict(),
        "line_b": rb.to_dict(),
        "pairing_ok": (
            ra.recv_unit == args.unit_a and rb.recv_unit == args.unit_b
            and ra.recv_tid == ra.sent_tid and rb.recv_tid == rb.sent_tid
        ),
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if out["pairing_ok"] else 3


async def cmd_same_tid(args) -> int:
    """两个不同主站（两条 TCP 连接）用同一个 TID 并发读不同虚拟表。"""
    sa = MasterSession(args.host, args.port, args.timeout)
    sb = MasterSession(args.host, args.port, args.timeout)
    await sa.connect()
    await sb.connect()
    try:
        tid = args.tid
        t0 = time.monotonic()
        ra, rb = await asyncio.gather(
            sa.read(args.unit_a, args.addr, tid=tid),
            sb.read(args.unit_b, args.addr, tid=tid),
        )
        total = (time.monotonic() - t0) * 1000
    finally:
        await asyncio.gather(sa.close(), sb.close())
    out = {
        "scenario": "two-masters-same-tid-no-cross",
        "shared_tid": tid,
        "total_elapsed_ms": round(total, 1),
        "master_A_connection": "tcp#1",
        "master_A_request_unit": args.unit_a,
        "master_A_response": ra.to_dict(),
        "master_B_connection": "tcp#2",
        "master_B_request_unit": args.unit_b,
        "master_B_response": rb.to_dict(),
        "no_cross": (
            ra.recv_unit == args.unit_a and rb.recv_unit == args.unit_b
            and ra.recv_tid == tid and rb.recv_tid == tid
        ),
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if out["no_cross"] else 4


async def cmd_session(args) -> int:
    """一条长连接周期性读同一虚拟表，JSONL 输出；故障/恢复演练用。"""
    s = MasterSession(args.host, args.port, args.timeout)
    await s.connect()
    log(f"长连接已建立 {args.host}:{args.port}，每 {args.interval}s 读 unit={args.unit}")
    try:
        for i in range(args.count):
            tid = 2000 + (i % 40000)
            r = await s.read(args.unit, args.addr, tid=tid)
            rec = {"seq": i, "ts": round(time.monotonic(), 3), **r.to_dict()}
            print(json.dumps(rec, ensure_ascii=False), flush=True)
            if i + 1 < args.count:
                await asyncio.sleep(args.interval)
    finally:
        await s.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Modbus 监听口演示探针（stdlib）")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=1502)
    p.add_argument("--timeout", type=float, default=1.5)
    sub = p.add_subparsers(dest="cmd", required=True)

    pr = sub.add_parser("read", help="单次读")
    pr.add_argument("--unit", type=int, required=True)
    pr.add_argument("--addr", type=int, default=100)
    pr.add_argument("--tid", type=int, default=None)
    pr.set_defaults(func=cmd_read)

    pc = sub.add_parser("concurrent", help="同一连接并发读两路")
    pc.add_argument("--unit-a", type=int, default=101)
    pc.add_argument("--unit-b", type=int, default=102)
    pc.add_argument("--addr", type=int, default=100)
    pc.add_argument("--tid-a", type=int, default=1001)
    pc.add_argument("--tid-b", type=int, default=1002)
    pc.set_defaults(func=cmd_concurrent)

    ps = sub.add_parser("same-tid", help="两个主站同 TID 并发")
    ps.add_argument("--unit-a", type=int, default=101)
    ps.add_argument("--unit-b", type=int, default=102)
    ps.add_argument("--addr", type=int, default=100)
    ps.add_argument("--tid", type=int, default=7)
    ps.set_defaults(func=cmd_same_tid)

    pse = sub.add_parser("session", help="同一长连接周期读（故障恢复演练）")
    pse.add_argument("--unit", type=int, default=102)
    pse.add_argument("--addr", type=int, default=100)
    pse.add_argument("--interval", type=float, default=1.0)
    pse.add_argument("--count", type=int, default=12)
    pse.set_defaults(func=cmd_session)
    return p


def main() -> int:
    args = build_parser().parse_args()
    return asyncio.run(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
