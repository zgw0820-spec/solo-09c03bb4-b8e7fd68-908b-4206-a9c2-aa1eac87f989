"""Modbus TCP 帧编解码（无第三方依赖，监听口服务端与 HTTP 试读客户端共用）。

帧布局（Modbus TCP / MBAP）::

    TID(2)  Protocol(2,=0)  Length(2, = 后续字节数=Unit(1)+PDU)  Unit(1)  PDU

本模块只处理功能码 0x03（读保持寄存器，单寄存器 quantity=1）以及
Modbus 异常响应（功能码 | 0x80 + 异常码）。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

MBAP_SIZE = 7
PROTOCOL_MODBUS = 0

FC_READ_HOLDING = 0x03
FC_READ_EXCEPTION_BIT = 0x80

# Modbus 标准异常码
EX_ILLEGAL_FUNCTION = 0x01
EX_ILLEGAL_DATA_ADDRESS = 0x02
EX_ILLEGAL_DATA_VALUE = 0x03
# 网关专用：路径不可用 / 目标设备无应答（Modbus 规范定义的网关异常码）
EX_GATEWAY_PATH_UNAVAILABLE = 0x0A
EX_GATEWAY_TARGET_FAILED_TO_RESPOND = 0x0B

EXCEPTION_TEXT = {
    EX_ILLEGAL_FUNCTION: "illegal function",
    EX_ILLEGAL_DATA_ADDRESS: "illegal data address",
    EX_ILLEGAL_DATA_VALUE: "illegal data value",
    EX_GATEWAY_PATH_UNAVAILABLE: "gateway path unavailable (virtual unit not mapped)",
    EX_GATEWAY_TARGET_FAILED_TO_RESPOND: "gateway target device failed to respond",
}


@dataclass(frozen=True)
class ModbusFrame:
    tid: int
    unit: int
    pdu: bytes

    @property
    def fc(self) -> int:
        return self.pdu[0] if self.pdu else 0


def build_frame(tid: int, unit: int, pdu: bytes) -> bytes:
    """按 MBAP 头 + PDU 组帧；Length 自动按 ``unit + pdu`` 计算。"""
    return (
        tid.to_bytes(2, "big")
        + PROTOCOL_MODBUS.to_bytes(2, "big")
        + (len(pdu) + 1).to_bytes(2, "big")
        + bytes([unit])
        + pdu
    )


def build_read_request(tid: int, unit: int, address: int) -> bytes:
    """功能码 03、读 1 个保持寄存器的请求帧。"""
    pdu = (
        bytes([FC_READ_HOLDING])
        + address.to_bytes(2, "big")
        + (1).to_bytes(2, "big")
    )
    return build_frame(tid, unit, pdu)


def build_read_response(tid: int, unit: int, value: int) -> bytes:
    """功能码 03 正常响应：ByteCount=2 + 寄存器值。"""
    pdu = bytes([FC_READ_HOLDING, 0x02]) + (value & 0xFFFF).to_bytes(2, "big")
    return build_frame(tid, unit, pdu)


def build_exception_response(tid: int, unit: int, request_fc: int, code: int) -> bytes:
    """异常响应：回带请求的 TID 与单元号，功能码最高位置 1，后跟异常码。"""
    pdu = bytes([(request_fc & 0x7F) | FC_READ_EXCEPTION_BIT, code & 0xFF])
    return build_frame(tid, unit, pdu)


async def read_frame(reader: asyncio.StreamReader) -> ModbusFrame | None:
    """从流里读一个完整 Modbus TCP 帧；对端干净关闭时返回 None。

    协议头非法（protocol != 0 / length < 2）时抛 ``ValueError``，
    由调用方决定关连接还是丢帧。
    """
    header = await reader.readexactly(MBAP_SIZE)
    tid = int.from_bytes(header[0:2], "big")
    protocol = int.from_bytes(header[2:4], "big")
    length = int.from_bytes(header[4:6], "big")
    unit = header[6]
    if protocol != PROTOCOL_MODBUS or length < 2:
        raise ValueError(f"bad MBAP: protocol={protocol} length={length}")
    pdu = await reader.readexactly(length - 1)  # length 含 unit 字节
    return ModbusFrame(tid=tid, unit=unit, pdu=pdu)


@dataclass(frozen=True)
class ReadPdu:
    ok: bool
    value: int | None = None
    exception_code: int | None = None

    @property
    def exception_text(self) -> str | None:
        if self.exception_code is None:
            return None
        return EXCEPTION_TEXT.get(self.exception_code, f"modbus exception 0x{self.exception_code:02x}")


def parse_read_pdu(pdu: bytes) -> ReadPdu:
    """解析 03 读响应 PDU（正常或异常）。"""
    if not pdu:
        return ReadPdu(ok=False, exception_code=None)
    fc = pdu[0]
    if fc == (FC_READ_HOLDING | FC_READ_EXCEPTION_BIT):
        code = pdu[1] if len(pdu) >= 2 else 0
        return ReadPdu(ok=False, exception_code=code)
    if fc != FC_READ_HOLDING:
        # 非 03 响应：当作协议错误，调用方按无效应答处理
        return ReadPdu(ok=False, exception_code=None)
    if len(pdu) < 4 or pdu[1] != 2:
        return ReadPdu(ok=False, exception_code=None)
    return ReadPdu(ok=True, value=int.from_bytes(pdu[2:4], "big"))


def decode_hex(frame: bytes) -> str:
    return " ".join(f"{b:02x}" for b in frame)
