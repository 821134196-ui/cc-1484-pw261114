"""复制计划：把游标之后的变更合并为传输单元。

两种策略
~~~~~~~~
- ``ranges``（按脏区间）：收集游标之后所有 ``W/Z`` 变更的字节区间，
  做重叠合并，每个互不相交区间是一个单元，载荷是源端**当前**字节
  （归零区间读到的就是零，因此归零不会丢）。
- ``blocks``（按固定块）：把变更区间展开到块号并去重，每个脏块是一个
  单元，载荷是该块当前完整内容（块已被打孔删除时读成全零块）。

关键：计划的输入是变更日志（含 ``Z`` 归零记录），而不是“当前仍有数据的
区间 / 块”。所以“过去有数据、现在被归零”的范围一定在计划里。
"""

from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any

from .intervals import Interval, block_ids_for, merge_intervals
from .volume import SparseVolume

MODE_RANGES = "ranges"
MODE_BLOCKS = "blocks"
VALID_MODES = (MODE_RANGES, MODE_BLOCKS)


@dataclass(frozen=True)
class Unit:
    """一个传输单元。

    ``kind="range"`` 时 ``off`` 是字节起始偏移、``length`` 是区间长度；
    ``kind="block"`` 时 ``off`` 是块号、``length`` 是该块有效字节长度。
    """

    kind: str
    off: int
    length: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Unit":
        return cls(kind=str(data["kind"]), off=int(data["off"]), length=int(data["length"]))


def build_plan(
    source: SparseVolume, mode: str, after_seq: int, head_seq: int
) -> list[Unit]:
    """根据 ``(after_seq, head_seq]`` 的变更构建有序传输单元列表。"""
    if mode not in VALID_MODES:
        raise ValueError(f"未知复制模式: {mode!r}，可选 {VALID_MODES}")

    changes = source.journal.between(after_seq, head_seq)
    change_intervals = [Interval(c.offset, c.offset + c.length) for c in changes]

    if mode == MODE_RANGES:
        merged = merge_intervals(change_intervals)
        # Unit.kind 使用单数单元类型 "range"（帧头/链路按它分派）。
        return [Unit("range", iv.start, iv.length) for iv in merged]

    block_ids = block_ids_for(merge_intervals(change_intervals), source.block_size)
    return [Unit("block", bid, source.block_length(bid)) for bid in block_ids]


def unit_payload(source: SparseVolume, unit: Unit) -> bytes:
    """从源卷读取单元对应的当前字节载荷。"""
    if unit.kind == "range":
        data = source.read(unit.off, unit.length)
    elif unit.kind == "block":
        data = source.read_block(unit.off)
    else:
        raise ValueError(f"未知单元类型: {unit.kind!r}")
    if len(data) != unit.length:
        raise RuntimeError(
            f"单元 {unit} 实际载荷长度 {len(data)}，与计划长度 {unit.length} 不符"
        )
    return data
