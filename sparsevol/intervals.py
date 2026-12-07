"""区间工具：半开区间 ``[start, end)`` 的合并、裁剪、块对齐与块号展开。

所有偏移均为字节偏移，区间一律使用半开语义（与 Python 切片一致），
这样 ``[0, 10)`` 的长度就是 ``10``，相邻区间 ``[0, 10)`` 与 ``[10, 20)``
合并后仍是 ``[0, 20)``，不会出现差一错误。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Sequence


@dataclass(frozen=True, order=True)
class Interval:
    """半开字节区间 ``[start, end)``。"""

    start: int
    end: int

    def __post_init__(self) -> None:
        if not isinstance(self.start, int) or not isinstance(self.end, int):
            raise TypeError("区间端点必须是整数")
        if self.start < 0 or self.end < self.start:
            raise ValueError(f"非法区间: [{self.start}, {self.end})")

    @property
    def length(self) -> int:
        """区间覆盖的字节数。"""
        return self.end - self.start

    def __len__(self) -> int:  # 方便 len(interval)
        return self.length

    def contains(self, offset: int) -> bool:
        return self.start <= offset < self.end

    def overlaps(self, other: "Interval") -> bool:
        """两个半开区间是否有正长度交集（端点相接不算重叠）。"""
        return self.start < other.end and other.start < self.end

    def intersection(self, other: "Interval") -> "Interval | None":
        lo = max(self.start, other.start)
        hi = min(self.end, other.end)
        return Interval(lo, hi) if lo < hi else None


def clip_range(offset: int, length: int, size: int) -> Interval:
    """把 ``offset, length`` 裁剪 / 校验到卷大小 ``size`` 内，返回合法区间。"""
    if offset < 0 or length < 0:
        raise ValueError(f"非法范围 offset={offset} length={length}")
    end = offset + length
    if end > size:
        raise ValueError(
            f"范围 [{offset}, {end}) 超出卷大小 {size}（越界 {end - size} 字节）"
        )
    return Interval(offset, end)


def merge_intervals(intervals: Iterable[Interval | tuple[int, int]]) -> list[Interval]:
    """合并所有重叠或首尾相接的区间，返回按起点排序的互不相交区间。

    输入可以是 :class:`Interval` 或 ``(start, end)`` 元组。
    空输入返回空列表；零长度区间被丢弃。

    例::

        >>> merge_intervals([(0, 10), (8, 20), (30, 40), (40, 50)])
        [Interval(start=0, end=20), Interval(start=30, end=50)]
    """
    normalized: list[Interval] = []
    for item in intervals:
        if isinstance(item, Interval):
            iv = item
        else:
            start, end = item
            iv = Interval(start, end)
        if iv.length > 0:
            normalized.append(iv)

    normalized.sort(key=lambda iv: (iv.start, iv.end))

    merged: list[Interval] = []
    for iv in normalized:
        if not merged:
            merged.append(iv)
            continue
        last = merged[-1]
        # 半开区间：last.end == iv.start 时首尾相接，也合并（对复制更省单元）。
        if iv.start <= last.end:
            if iv.end > last.end:
                merged[-1] = Interval(last.start, iv.end)
        else:
            merged.append(iv)
    return merged


def block_ids_for(
    intervals: Iterable[Interval | tuple[int, int]], block_size: int
) -> list[int]:
    """把若干字节区间展开为它们触及的**固定块号**集合（升序去重）。

    块 ``bid`` 覆盖字节 ``[bid * block_size, (bid + 1) * block_size)``；
    即使区间只在块内写了 1 个字节，整个块都算脏（固定块传输策略以此为单位）。
    """
    if block_size <= 0:
        raise ValueError("block_size 必须为正整数")
    ids: set[int] = set()
    for item in intervals:
        iv = item if isinstance(item, Interval) else Interval(*item)
        if iv.length == 0:
            continue
        first = iv.start // block_size
        last = (iv.end - 1) // block_size  # 半开右端点 - 1 才是最后一个字节
        ids.update(range(first, last + 1))
    return sorted(ids)


def align_to_blocks(
    interval: Interval | tuple[int, int], block_size: int, volume_size: int
) -> Interval:
    """把区间向外对齐到块边界，并裁剪到卷末尾（最后一个块可能是短块）。"""
    iv = interval if isinstance(interval, Interval) else Interval(*interval)
    start = (iv.start // block_size) * block_size
    end = ((iv.end + block_size - 1) // block_size) * block_size
    end = min(end, volume_size)
    return Interval(start, end)


def total_length(intervals: Sequence[Interval]) -> int:
    """一组（应为互不相交的）区间的字节总长。"""
    return sum(iv.length for iv in intervals)
