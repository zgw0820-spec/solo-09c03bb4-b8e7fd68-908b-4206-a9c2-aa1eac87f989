"""样例 Modbus TCP 电表服务（真实 TCP，功能码 03/06）。

用途
----
- 监听一个 TCP 端口，响应多个单元号（表号），每只表有独立响应延迟，
  慢表/快表共用同一条网关连接时表现出明显速度差。
- **刻意乱序回包**：同一连接上的并发请求各自睡自己的延迟，谁先到点谁先回，
  不按请求顺序回包，用来验证网关按事务号分发而不是按收包顺序配对。
- 单元号 9 为“黑表”：收到请求但永不回包，用于演示超时与迟到回包场景
  （配合 REPLY_AFTER_MS 可改成“迟到回包”模式）。
- 单元号 ``METER_EXCEPTION_UNIT``（默认 8）为“异常表”：对 03 读固定回
  Modbus 异常码 ``METER_EXCEPTION_CODE``（默认 0x02 非法数据地址），
  用于验证网关监听口原样透传下游异常码。
- 两台“同号不同读数”的线路样例表用同一镜像启动两份，靠
  ``METER_READING_OFFSET`` 区分读数（表号/单元号都为 1），
  ``METER_INSTANCE`` 只用于日志标识。

寄存器布局（每只表各自一份）
    address 0..99：固定值 1000 + address
    address 100.. ：固定值 200 + address
    最终再加 ``METER_READING_OFFSET``（多实例读数偏移）并按 16 位回绕。
例如默认实例 unit=1 addr=100 -> 301；OFFSET=100 的同号表 -> 401。
"""

from __future__ import annotations

import asyncio
import logging
import os

LOG = logging.getLogger("sample-meter")

# 实例标识（仅日志）与读数偏移：两台同号表靠偏移给出不同读数
INSTANCE = os.getenv("METER_INSTANCE", "default")
READING_OFFSET = int(os.getenv("METER_READING_OFFSET", "0"))
# 异常表演示单元号 / 异常码（默认 unit=8 回 0x02）
EXCEPTION_UNIT = int(os.getenv("METER_EXCEPTION_UNIT", "8"))
EXCEPTION_CODE = int(os.getenv("METER_EXCEPTION_CODE", "2")) & 0xFF

# unit -> 响应延迟毫秒；单元 9 是黑表（默认永不回）
SPEED_PROFILE_MS = {
    1: int(os.getenv("METER1_DELAY_MS", "50")),     # 快表
    2: int(os.getenv("METER2_DELAY_MS", "800")),    # 慢表
    3: int(os.getenv("METER3_DELAY_MS", "300")),    # 中速表
    9: None,  # 黑表
}
# 黑表改成“迟到回包”时，迟到多少毫秒；<=0 表示永远不回
BLACK_REPLY_AFTER_MS = int(os.getenv("BLACK_REPLY_AFTER_MS", "0"))
BLACK_UNIT = 9


def register_value(unit: int, address: int) -> int:
    # 让不同表的同一地址读数不同，方便肉眼对账；
    # READING_OFFSET 是模块全局，测试可 monkeypatch 模拟不同实例。
    base = 1000 if address < 100 else 200
    return (base + address + unit + READING_OFFSET) & 0xFFFF


def build_frame(tid: int, unit: int, pdu: bytes) -> bytes:
    mbap = (
        tid.to_bytes(2, "big")
        + (0).to_bytes(2, "big")
        + (len(pdu) + 1).to_bytes(2, "big")
        + bytes([unit])
    )
    return mbap + pdu


class MeterServer:
    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self.server: asyncio.AbstractServer | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._conn_seq = 0

    async def start(self) -> None:
        self.server = await asyncio.start_server(self._handle, self.host, self.port)
        LOG.info(
            "sample Modbus meter[%s] serving on %s:%s (reading_offset=%d, exception_unit=%d)",
            INSTANCE, self.host, self.port, READING_OFFSET, EXCEPTION_UNIT,
        )

    async def serve_forever(self) -> None:
        assert self.server is not None
        async with self.server:
            await self.server.serve_forever()

    def _spawn(self, coro) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._conn_seq += 1
        conn_id = self._conn_seq
        peer = writer.get_extra_info("peername")
        LOG.info("conn#%d opened from %s", conn_id, peer)
        try:
            while True:
                header = await reader.readexactly(7)
                tid = int.from_bytes(header[0:2], "big")
                protocol = int.from_bytes(header[2:4], "big")
                length = int.from_bytes(header[4:6], "big")
                unit = header[6]
                if protocol != 0 or length < 2:
                    LOG.warning("conn#%d bad mbap, dropping", conn_id)
                    break
                rest = await reader.readexactly(length - 1)
                fc = rest[0]
                # 每个请求独立任务 + 独立延迟 => 天然乱序回包
                self._spawn(
                    self._respond(writer, conn_id, tid, unit, fc, rest[1:])
                )
        except asyncio.IncompleteReadError:
            pass
        except (ConnectionError, OSError):
            pass
        finally:
            LOG.info("conn#%d closed", conn_id)
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass

    async def _respond(
        self,
        writer: asyncio.StreamWriter,
        conn_id: int,
        tid: int,
        unit: int,
        fc: int,
        payload: bytes,
    ) -> None:
        try:
            if fc == 0x03:
                pdu = await self._handle_read(conn_id, tid, unit, payload)
            elif fc == 0x06:
                # 写单寄存器：原样回显，便于扩展测试
                pdu = bytes([fc]) + payload
            else:
                pdu = bytes([0x80 | fc, 0x01])  # 非法功能码

            if pdu is None:
                return  # 黑表：不回包

            frame = build_frame(tid, unit, pdu)
            # 乱序关键：不持锁、不排队，谁先睡完谁先写
            writer.write(frame)
            await writer.drain()
            LOG.info(
                "conn#%d -> tid=%d unit=%d fc=0x%02x sent", conn_id, tid, unit, fc
            )
        except (ConnectionError, OSError, RuntimeError):
            pass

    async def _handle_read(self, conn_id: int, tid: int, unit: int, payload: bytes) -> bytes | None:
        address = int.from_bytes(payload[0:2], "big")
        quantity = int.from_bytes(payload[2:4], "big")
        if quantity != 1 or address > 0xFFFF:
            return bytes([0x83, 0x02])  # 非法数据地址

        if unit == EXCEPTION_UNIT:
            # 异常表：立即回配置的 Modbus 异常码，供网关透传演示
            LOG.info(
                "conn#%d [%s] exception meter tid=%d unit=%d addr=%d -> 0x%02x",
                conn_id, INSTANCE, tid, unit, address, EXCEPTION_CODE,
            )
            return bytes([0x83, EXCEPTION_CODE])

        if unit == BLACK_UNIT:
            if BLACK_REPLY_AFTER_MS > 0:
                await asyncio.sleep(BLACK_REPLY_AFTER_MS / 1000)
                value = register_value(unit, address)
                LOG.info(
                    "conn#%d black meter late reply tid=%d after %dms",
                    conn_id, tid, BLACK_REPLY_AFTER_MS,
                )
                return bytes([0x03, 0x02]) + value.to_bytes(2, "big")
            LOG.info("conn#%d black meter swallowed tid=%d unit=%d", conn_id, tid, unit)
            return None

        delay_ms = SPEED_PROFILE_MS.get(unit, 100)
        if delay_ms:
            await asyncio.sleep(delay_ms / 1000)
        value = register_value(unit, address)
        LOG.info(
            "conn#%d [%s] read tid=%d unit=%d addr=%d -> %d (delay %sms)",
            conn_id, INSTANCE, tid, unit, address, value, delay_ms,
        )
        return bytes([0x03, 0x02]) + value.to_bytes(2, "big")


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    host = os.getenv("METER_HOST", "0.0.0.0")
    port = int(os.getenv("METER_PORT", "5020"))
    server = MeterServer(host, port)
    await server.start()
    await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
