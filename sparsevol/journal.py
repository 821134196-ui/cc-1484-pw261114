"""只追加的变更日志（change journal）。

每次 ``write`` / ``zero_range`` 产生一条 :class:`Change`，序号 ``seq``
从 1 开始单调递增，并以 JSONL 形式持久化到 ``journal.jsonl``。

复制游标记录“已经在目的端生效的最大 seq”，增量计划就是
``seq > cursor`` 的全部变更所覆盖的范围之并集。归零操作以 ``op="Z"``
同样入日志 —— 这是本后端正确性的关键：不能只记录写、不记录归零。
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from pathlib import Path

OP_WRITE = "W"
OP_ZERO = "Z"
VALID_OPS = (OP_WRITE, OP_ZERO)


@dataclass(frozen=True)
class Change:
    seq: int
    op: str  # "W" = write，"Z" = zero_range（显式归零 / 打孔）
    offset: int
    length: int

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "Change":
        return cls(
            seq=int(data["seq"]),
            op=str(data["op"]),
            offset=int(data["offset"]),
            length=int(data["length"]),
        )


class ChangeJournal:
    """JSONL 追加日志；打开时全量读回（小型后端，日志量可控）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._records: list[Change] = []
        if not self.path.exists():
            # 卷创建时即落盘空日志，保证目录布局完整、可被外部检查。
            self.path.touch()
        if self.path.exists():
            with self.path.open("r", encoding="utf-8") as f:
                for line_no, line in enumerate(f, 1):
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        self._records.append(Change.from_dict(json.loads(line)))
                    except (json.JSONDecodeError, KeyError, ValueError) as exc:
                        raise RuntimeError(
                            f"变更日志损坏: {self.path}:{line_no}: {exc}"
                        ) from exc
        self._validate_sequence()

    def _validate_sequence(self) -> None:
        for expected, change in enumerate(self._records, start=1):
            if change.seq != expected:
                raise RuntimeError(
                    f"变更日志序号不连续: 期望 seq={expected}, "
                    f"实际 seq={change.seq}（{self.path}）"
                )

    @property
    def records(self) -> list[Change]:
        return list(self._records)

    def head_seq(self) -> int:
        """日志最后一条变更的序号；空日志为 0。"""
        return self._records[-1].seq if self._records else 0

    def append(self, op: str, offset: int, length: int) -> Change:
        if op not in VALID_OPS:
            raise ValueError(f"未知变更类型: {op!r}")
        if offset < 0 or length <= 0:
            raise ValueError(f"非法变更范围: offset={offset} length={length}")
        seq = self.head_seq() + 1
        change = Change(seq=seq, op=op, offset=offset, length=length)
        line = json.dumps(change.to_dict(), separators=(",", ":"), ensure_ascii=False)
        with self.path.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
            f.flush()
            os.fsync(f.fileno())
        self._records.append(change)
        return change

    def since(self, seq: int) -> list[Change]:
        """返回序号严格大于 ``seq`` 的全部变更（即游标之后的增量）。"""
        return [c for c in self._records if c.seq > seq]

    def between(self, after_seq: int, head_seq: int) -> list[Change]:
        """返回 ``after_seq < seq <= head_seq`` 的变更。"""
        return [c for c in self._records if after_seq < c.seq <= head_seq]
