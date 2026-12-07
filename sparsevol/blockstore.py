"""块落盘存储：每个固定块一个文件，写块走“临时文件 + fsync + 原子 rename”。

目录布局（卷目录 ``<volume_dir>`` 下）::

    meta.json                 # 卷大小、块大小、格式版本
    journal.jsonl             # 只追加变更日志（write/zero + 单调序号）
    blocks/
        000000000000.blk      # 块 0 的当前内容（长度 = 该块有效字节数）
        000000000001.blk
        ...

块文件不存在即表示全零空洞（sparse hole）。归零到整块全零时，
:class:`SparseVolume` 会删除对应块文件（打孔），从而缩小实际落盘占用；
但“发生过归零”这件事仍由 journal 记录，复制时不会丢。
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path


def _fsync_directory(directory: Path) -> None:
    """fsync 目录，保证 rename / unlink 元数据落盘（POSIX）。"""
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        # 某些文件系统不支持目录 fsync，忽略即可。
        pass
    finally:
        os.close(fd)


class BlockStore:
    """以块号寻址的磁盘块存储。线程不安全（本项目单线程使用）。"""

    def __init__(self, root: str | Path, block_size: int):
        self.root = Path(root)
        self.block_size = int(block_size)
        if self.block_size <= 0:
            raise ValueError("block_size 必须为正整数")
        self.blocks_dir = self.root / "blocks"
        self.blocks_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def block_filename(block_id: int) -> str:
        return f"{block_id:012d}.blk"

    def block_path(self, block_id: int) -> Path:
        if block_id < 0:
            raise IndexError(f"非法块号: {block_id}")
        return self.blocks_dir / self.block_filename(block_id)

    def exists(self, block_id: int) -> bool:
        return self.block_path(block_id).exists()

    def read(self, block_id: int) -> bytes | None:
        """读取块的原始字节；块文件不存在（空洞）时返回 ``None``。"""
        path = self.block_path(block_id)
        if not path.exists():
            return None
        return path.read_bytes()

    def write(self, block_id: int, data: bytes) -> None:
        """原子写入一个块的完整内容。

        ``data`` 长度应等于该块的有效长度（满块为 ``block_size``，
        卷末尾的短块更小）。先写同目录临时文件并 fsync，再 ``os.replace``
        原子替换，避免崩溃 / 中断留下半个块。
        """
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("块数据必须是 bytes")
        data = bytes(data)
        path = self.block_path(block_id)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{block_id:012d}.", suffix=".tmp", dir=str(self.blocks_dir)
        )
        tmp_path = Path(tmp_name)
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, path)
            _fsync_directory(self.blocks_dir)
        except BaseException:
            # 替换前失败：清理临时文件；替换后 tmp_path 已不存在。
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise

    def delete(self, block_id: int) -> bool:
        """删除块文件（打孔）。返回是否真的删除了文件。"""
        path = self.block_path(block_id)
        if path.exists():
            path.unlink()
            _fsync_directory(self.blocks_dir)
            return True
        return False

    def list_block_ids(self) -> list[int]:
        """列出当前落盘的所有块号（升序）。"""
        ids: list[int] = []
        for name in self.blocks_dir.iterdir():
            if not name.name.endswith(".blk"):
                continue
            stem = name.name[: -len(".blk")]
            try:
                ids.append(int(stem))
            except ValueError:
                continue
        return sorted(ids)

    def allocated_bytes(self, block_length) -> int:
        """当前落盘块占用的有效字节总数。

        ``block_length(bid)`` 由卷提供（处理末尾短块）。
        """
        return sum(block_length(bid) for bid in self.list_block_ids())
