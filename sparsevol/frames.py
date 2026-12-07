"""复制帧：线上传输的最小单位 + 字节计量。

帧头使用固定布局的二进制结构（大端，无填充），共 27 字节::

    magic   6s   固定 b"SVVOL1"
    kind    B    1=range(脏区间)  2=block(固定块)
    ident   Q    range 模式=起始字节偏移；block 模式=块号
    length  Q    载荷字节数（区间长度 / 块有效长度）
    crc32   I    载荷 CRC32（接收端可校验，演示中用于帧完整性）

帧头固定 ``HEADER_SIZE = struct.calcsize(">6sBQQQI") = 27`` 字节，
后接 ``length`` 字节载荷。字节量统计把帧头开销与净荷分开记账，
便于对比两种策略的真实传输量。
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

from .plan import Unit  # 仅用于类型注解 / 帧构建

MAGIC = b"SVVOL1"
KIND_RANGE = 1
KIND_BLOCK = 2

_HEADER_STRUCT = struct.Struct(">6sBQQI")
HEADER_SIZE = _HEADER_STRUCT.size  # 27 = 6 + 1 + 8 + 8 + 4

_KIND_BY_UNIT = {"range": KIND_RANGE, "block": KIND_BLOCK}
_UNIT_BY_KIND = {KIND_RANGE: "range", KIND_BLOCK: "block"}


class FrameError(ValueError):
    """帧格式 / 校验错误。"""


@dataclass(frozen=True)
class Frame:
    kind: int  # KIND_RANGE / KIND_BLOCK
    ident: int  # 偏移或块号
    payload: bytes

    @property
    def length(self) -> int:
        return len(self.payload)

    @property
    def header_size(self) -> int:
        return HEADER_SIZE

    @property
    def wire_size(self) -> int:
        """该帧上线的总字节数（帧头 + 载荷）。"""
        return HEADER_SIZE + len(self.payload)

    @property
    def unit_kind(self) -> str:
        return _UNIT_BY_KIND[self.kind]

    @classmethod
    def for_unit(cls, unit: Unit, payload: bytes) -> "Frame":
        if unit.length != len(payload):
            raise FrameError(
                f"单元长度 {unit.length} 与载荷长度 {len(payload)} 不一致"
            )
        return cls(kind=_KIND_BY_UNIT[unit.kind], ident=unit.off, payload=payload)

    def encode(self) -> bytes:
        crc = zlib.crc32(self.payload) & 0xFFFFFFFF
        header = _HEADER_STRUCT.pack(
            MAGIC, self.kind, self.ident, len(self.payload), crc
        )
        return header + self.payload

    @classmethod
    def decode(cls, wire: bytes, *, verify_crc: bool = True) -> "Frame":
        if len(wire) < HEADER_SIZE:
            raise FrameError(f"帧长度 {len(wire)} 小于帧头 {HEADER_SIZE}")
        magic, kind, ident, length, crc = _HEADER_STRUCT.unpack_from(wire, 0)
        if magic != MAGIC:
            raise FrameError(f"错误的帧魔数: {magic!r}")
        if kind not in _UNIT_BY_KIND:
            raise FrameError(f"未知帧类型: {kind}")
        if len(wire) < HEADER_SIZE + length:
            raise FrameError(
                f"帧声明载荷 {length} 字节，但实际只有 {len(wire) - HEADER_SIZE}"
            )
        payload = wire[HEADER_SIZE : HEADER_SIZE + length]
        if verify_crc and (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            raise FrameError("载荷 CRC32 校验失败")
        return cls(kind=kind, ident=ident, payload=payload)
