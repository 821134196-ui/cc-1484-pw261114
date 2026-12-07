"""小型稀疏卷后端（sparse volume backend）。

模块划分
--------
- ``intervals``  : 半开区间 ``[start, end)`` 的合并、裁剪与块对齐。
- ``blockstore`` : 定长块的落盘存储（临时文件 + 原子 rename + fsync）。
- ``journal``    : 只追加的变更日志（write / zero），每条变更带单调序号。
- ``volume``     : ``SparseVolume``，面向字节的稀疏卷：任意小范围写、读空洞、归零。
- ``frames``     : 复制线上的二进制帧与字节计量。
- ``replicate``  : 复制器、持久化复制游标、固定块 / 脏区间两种计划与断点续传。
- ``demo``       : 可运行的端到端场景（含故障中断、错误做法对照与逐字节校验）。

设计要点
~~~~~~~~
归零（``zero_range``）也是一条必须复制的变更：它会写入 ``Z`` 日志记录，
即使归零后块被打孔删除（源端不再占块），增量计划仍会覆盖该范围，
因此目的端不会把“曾经有数据、现在已归零”的范围误判为无变化。
"""

from .intervals import Interval, merge_intervals, block_ids_for, align_to_blocks
from .blockstore import BlockStore
from .journal import Change, ChangeJournal
from .volume import SparseVolume
from .frames import Frame, KIND_RANGE, KIND_BLOCK, HEADER_SIZE
from .replicate import (
    Cursor,
    Unit,
    SyncReport,
    Replicator,
    Link,
    LocalLink,
    MeteredLink,
    FaultyLink,
    TransferInterrupted,
    CursorModeMismatch,
)

__version__ = "1.0.0"

__all__ = [
    "Interval",
    "merge_intervals",
    "block_ids_for",
    "align_to_blocks",
    "BlockStore",
    "Change",
    "ChangeJournal",
    "SparseVolume",
    "Frame",
    "KIND_RANGE",
    "KIND_BLOCK",
    "HEADER_SIZE",
    "Cursor",
    "Unit",
    "SyncReport",
    "Replicator",
    "Link",
    "LocalLink",
    "MeteredLink",
    "FaultyLink",
    "TransferInterrupted",
    "CursorModeMismatch",
]
