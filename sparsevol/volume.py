"""稀疏卷本体：字节寻址的固定大小逻辑卷。

语义
~~~~
- 逻辑长度固定为 ``size``，初始全零；未落盘的块读作零（读空洞）。
- :meth:`write` 支持任意小范围、任意对齐的字节写入；内部按块读-改-写，
  只触碰覆盖到的块，并把每个块原子落盘。
- :meth:`zero_range` 把范围显式清零；若某个被覆盖的块因此整体为零，
  则删除块文件（打孔），否则把清零后的块写回。无论是否打孔，都会写一条
  ``Z`` 变更日志，保证增量复制能把归零传到目的端。
- :meth:`read` 跨块拼装，块缺失按零填充，因此“读空洞”和“读到归零”
  对调用方都是确定的零字节。
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from .blockstore import BlockStore
from .intervals import Interval, block_ids_for, clip_range, merge_intervals
from .journal import ChangeJournal

META_FILENAME = "meta.json"
META_VERSION = 1


class SparseVolume:
    """一个稀疏卷。推荐用 :meth:`create` / :meth:`open` 构造。"""

    def __init__(self) -> None:
        # 仅给 open() 的 __new__ 路径之外的安全占位；外部请用 create/open。
        raise RuntimeError("请使用 SparseVolume.create() 或 SparseVolume.open()")

    @classmethod
    def create(
        cls, path: str | Path, size: int, block_size: int = 4096
    ) -> "SparseVolume":
        """在 ``path`` 创建新卷（若目录已存在且含 meta.json 会报错）。"""
        if not isinstance(size, int) or size <= 0:
            raise ValueError("size 必须是正整数")
        if not isinstance(block_size, int) or block_size <= 0:
            raise ValueError("block_size 必须是正整数")
        if block_size > size:
            # 允许但会产生一个短块；这里给出明确提示而非禁止（测试可能用小块）。
            pass
        root = Path(path)
        root.mkdir(parents=True, exist_ok=True)
        meta_path = root / META_FILENAME
        if meta_path.exists():
            raise FileExistsError(
                f"{meta_path} 已存在；如需重新打开请用 SparseVolume.open({root!s})"
            )
        meta = {"version": META_VERSION, "size": size, "block_size": block_size}
        meta_path.write_text(json.dumps(meta, indent=2, ensure_ascii=False), encoding="utf-8")
        obj = cls.__new__(cls)
        obj._setup(root, size, block_size)
        return obj

    @classmethod
    def open(cls, path: str | Path) -> "SparseVolume":
        """从磁盘打开已有卷（读取 meta.json，恢复块存储与变更日志）。"""
        root = Path(path)
        meta_path = root / META_FILENAME
        if not meta_path.exists():
            raise FileNotFoundError(f"找不到卷元数据 {meta_path}")
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        if meta.get("version") != META_VERSION:
            raise RuntimeError(f"不支持的卷元数据版本: {meta.get('version')}")
        size = int(meta["size"])
        block_size = int(meta["block_size"])
        obj = cls.__new__(cls)
        obj._setup(root, size, block_size)
        return obj

    def _setup(self, root: Path, size: int, block_size: int) -> None:
        self.path = root
        self.size = size
        self.block_size = block_size
        self.store = BlockStore(root, block_size)
        self.journal = ChangeJournal(root / "journal.jsonl")

    # ------------------------------------------------------------------ #
    # 基本属性
    # ------------------------------------------------------------------ #
    def block_count(self) -> int:
        """覆盖整个逻辑卷所需的块数（最后一块可能是短块）。"""
        return (self.size + self.block_size - 1) // self.block_size

    def block_length(self, block_id: int) -> int:
        """块 ``block_id`` 的有效字节长度（卷末尾块可能小于 block_size）。"""
        if block_id < 0 or block_id >= self.block_count():
            raise IndexError(f"块号 {block_id} 越界（共 {self.block_count()} 块）")
        start = block_id * self.block_size
        return min(self.block_size, self.size - start)

    # ------------------------------------------------------------------ #
    # 写 / 归零 / 读
    # ------------------------------------------------------------------ #
    def write(self, offset: int, data: bytes | bytearray) -> object:
        """在 ``offset`` 处写入 ``data``（任意小范围，可跨块、可与旧数据重叠）。"""
        if isinstance(data, str):
            raise TypeError("write() 需要 bytes/bytearray，不要传 str")
        payload = bytes(data)
        length = len(payload)
        clip_range(offset, length, self.size)  # 越界直接抛 ValueError
        if length == 0:
            return None
        change = self.journal.append("W", offset, length)

        bs = self.block_size
        for bid in block_ids_for([Interval(offset, offset + length)], bs):
            bstart = bid * bs
            blen = self.block_length(bid)
            bend = bstart + blen

            raw = self.store.read(bid)
            if raw is None:
                buf = bytearray(blen)  # 空洞：按零块做读-改-写
            else:
                buf = bytearray(raw)
                if len(buf) < blen:
                    buf.extend(b"\x00" * (blen - len(buf)))
                elif len(buf) > blen:
                    del buf[blen:]

            lo = max(offset, bstart)
            hi = min(offset + length, bend)
            # 载荷中对应 [lo, hi) 的切片
            src_lo = lo - offset
            src_hi = hi - offset
            buf[lo - bstart : hi - bstart] = payload[src_lo:src_hi]
            self.store.write(bid, bytes(buf))
        return change

    def zero_range(self, offset: int, length: int) -> object:
        """把 ``[offset, offset+length)`` 显式清零。

        与写入全零不同：整块变零时会打孔删除块文件；无论是否打孔都会记录
        ``Z`` 变更，供增量复制传播。
        """
        clip_range(offset, length, self.size)
        if length == 0:
            return None
        change = self.journal.append("Z", offset, length)

        bs = self.block_size
        for bid in block_ids_for([Interval(offset, offset + length)], bs):
            bstart = bid * bs
            blen = self.block_length(bid)
            bend = bstart + blen

            raw = self.store.read(bid)
            if raw is None:
                # 本来就是空洞，无需动块；Z 日志仍已记录（语义上一次归零操作）。
                continue
            buf = bytearray(raw)
            if len(buf) < blen:
                buf.extend(b"\x00" * (blen - len(buf)))
            elif len(buf) > blen:
                del buf[blen:]

            lo = max(offset, bstart)
            hi = min(offset + length, bend)
            buf[lo - bstart : hi - bstart] = b"\x00" * (hi - lo)

            if not any(buf):
                self.store.delete(bid)  # 整块全零 -> 打孔
            else:
                self.store.write(bid, bytes(buf))
        return change

    def read(self, offset: int = 0, length: int | None = None) -> bytes:
        """读取 ``[offset, offset+length)``；缺省读整个卷。

        未落盘块（空洞）与已归零位置都返回 ``0x00``，与真实稀疏卷语义一致。
        """
        if length is None:
            length = self.size - offset
        clip_range(offset, length, self.size)
        if length == 0:
            return b""

        result = bytearray(length)
        end = offset + length
        bs = self.block_size
        for bid in block_ids_for([Interval(offset, end)], bs):
            bstart = bid * bs
            blen = self.block_length(bid)
            bend = bstart + blen
            raw = self.store.read(bid)
            if raw is None:
                continue  # 空洞保持零
            lo = max(offset, bstart)
            hi = min(end, bend)
            chunk = raw[lo - bstart : hi - bstart]
            result[lo - offset : hi - offset] = chunk
        return bytes(result)

    def read_all(self) -> bytes:
        return self.read(0, self.size)

    def read_block(self, block_id: int) -> bytes:
        """读取一个块的完整有效内容；空洞返回全零块（复制 block 模式用）。"""
        blen = self.block_length(block_id)
        raw = self.store.read(block_id)
        if raw is None:
            return b"\x00" * blen
        if len(raw) == blen:
            return raw
        if len(raw) < blen:
            return raw + b"\x00" * (blen - len(raw))
        return raw[:blen]

    def apply_block(self, block_id: int, data: bytes) -> None:
        """复制接收端：直接落盘一个完整块（block 传输模式）。"""
        expected = self.block_length(block_id)
        if len(data) != expected:
            raise ValueError(
                f"块 {block_id} 载荷长度 {len(data)} 与块有效长度 {expected} 不符"
            )
        self.store.write(block_id, bytes(data))

    # ------------------------------------------------------------------ #
    # 视图 / 校验 / 导出
    # ------------------------------------------------------------------ #
    def allocated_block_ids(self) -> list[int]:
        return self.store.list_block_ids()

    def allocated_bytes(self) -> int:
        return self.store.allocated_bytes(self.block_length)

    def allocated_intervals(self) -> list[Interval]:
        """当前仍占盘的块所覆盖区间的合并视图（打孔后会缩小）。"""
        intervals = [
            Interval(bid * self.block_size, bid * self.block_size + self.block_length(bid))
            for bid in self.allocated_block_ids()
        ]
        return merge_intervals(intervals)

    def sha256(self) -> str:
        """整个逻辑卷逐字节内容的 SHA-256（端到端一致性校验用）。"""
        return hashlib.sha256(self.read_all()).hexdigest()

    def export_raw(self, path: str | Path) -> Path:
        """把逻辑卷导出为原始镜像文件（可直接用 ``cmp`` 比对）。"""
        out = Path(path)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_name(out.name + ".tmp")
        tmp.write_bytes(self.read_all())
        import os

        os.replace(tmp, out)
        return out

    def stats(self) -> dict:
        return {
            "path": str(self.path),
            "size": self.size,
            "block_size": self.block_size,
            "block_count": self.block_count(),
            "allocated_blocks": len(self.allocated_block_ids()),
            "allocated_bytes": self.allocated_bytes(),
            "journal_records": len(self.journal.records),
            "head_seq": self.journal.head_seq(),
            "sha256": self.sha256(),
        }

    def __repr__(self) -> str:
        return (
            f"SparseVolume(path={str(self.path)!r}, size={self.size}, "
            f"block_size={self.block_size}, head_seq={self.journal.head_seq()})"
        )
