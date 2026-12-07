"""增量复制器与持久化复制游标。

游标文件（JSON，原子替换）记录两层进度::

    {
      "version": 1,
      "acked_seq": 7,          # 所有 seq <= acked_seq 的变更已在目的端生效
      "pending": {              # 非空表示有一个传了一半的计划（中断恢复点）
        "mode": "ranges",
        "head_seq": 10,         # 本计划覆盖 (acked_seq, head_seq]
        "units": [ {"kind":"range","off":12,"length":16}, ... ],
        "next_index": 2         # units[0:next_index] 已送达并落游标
      } | null
    }

恢复语义
~~~~~~~~
- 每个单元“发送 + 目的端应用成功”后，立即把 ``next_index`` 落盘；
  之后任何中断 / 进程重启都从 ``next_index`` 继续，已完成单元不重传。
- 若故障发生在应用之后、游标落盘之前（或发送结果未知），恢复时会重发
  该单元；目的端的写入是按偏移覆盖 / 整块覆盖的幂等操作，重放结果一致
  （at-least-once + 幂等接收）。
- 整个计划完成后才把 ``acked_seq`` 推进到 ``head_seq`` 并清空 pending。
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from .frames import Frame
from .plan import MODE_RANGES, VALID_MODES, Unit, build_plan, unit_payload
from .volume import SparseVolume

CURSOR_VERSION = 1


class TransferInterrupted(RuntimeError):
    """模拟 / 真实的传输中断（连接断开、进程被杀等）。"""


class CursorModeMismatch(ValueError):
    """游标里未完成计划的模式与本次请求的模式不一致。"""


class Cursor:
    """复制游标的持久化读写（原子 JSON）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def load(self) -> dict:
        if not self.path.exists():
            return {"version": CURSOR_VERSION, "acked_seq": 0, "pending": None}
        data = json.loads(self.path.read_text(encoding="utf-8"))
        data.setdefault("version", CURSOR_VERSION)
        data.setdefault("acked_seq", 0)
        data.setdefault("pending", None)
        return data

    def save(self, state: dict) -> None:
        state["version"] = CURSOR_VERSION
        payload = json.dumps(state, indent=2, ensure_ascii=False, sort_keys=False)
        fd, tmp_name = tempfile.mkstemp(
            prefix=".cursor.", suffix=".tmp", dir=str(self.path.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    def snapshot(self) -> dict:
        return self.load()


@dataclass
class SyncReport:
    """一次 ``sync()`` 调用的传输计量与结果。"""

    mode: str
    units_total: int = 0
    units_sent: int = 0
    payload_bytes: int = 0
    header_bytes: int = 0
    wire_bytes: int = 0
    resumed: bool = False
    interrupted: bool = False
    idle: bool = False
    acked_seq: int = 0
    head_seq: int = 0

    def add_frame(self, frame: Frame) -> None:
        self.units_sent += 1
        self.payload_bytes += frame.length
        self.header_bytes += frame.header_size
        self.wire_bytes += frame.wire_size

    def merge(self, other: "SyncReport") -> "SyncReport":
        """合并多次（如中断前后两次）运行的计量，得到整个计划的总量。"""
        self.units_total = max(self.units_total, other.units_total)
        self.units_sent += other.units_sent
        self.payload_bytes += other.payload_bytes
        self.header_bytes += other.header_bytes
        self.wire_bytes += other.wire_bytes
        self.resumed = self.resumed or other.resumed
        self.interrupted = self.interrupted or other.interrupted
        self.acked_seq = other.acked_seq or self.acked_seq
        self.head_seq = max(self.head_seq, other.head_seq)
        return self

    def as_dict(self) -> dict:
        return {
            "mode": self.mode,
            "units_total": self.units_total,
            "units_sent": self.units_sent,
            "payload_bytes": self.payload_bytes,
            "header_bytes": self.header_bytes,
            "wire_bytes": self.wire_bytes,
            "resumed": self.resumed,
            "interrupted": self.interrupted,
            "idle": self.idle,
            "acked_seq": self.acked_seq,
            "head_seq": self.head_seq,
        }

    def summary_line(self) -> str:
        tag = "空闲" if self.idle else ("续传" if self.resumed else "全量/增量")
        return (
            f"[{self.mode}] {tag} 单元 {self.units_sent}/{self.units_total}，"
            f"净荷 {self.payload_bytes} B，帧头 {self.header_bytes} B，"
            f"线上合计 {self.wire_bytes} B"
        )


class Link(Protocol):
    """传输链路：把一帧送达并在目的端生效。"""

    def transmit(self, frame: Frame) -> None: ...


class LocalLink:
    """进程内本地链路：直接把帧应用到目的卷（模拟网络投递 + 接收应用）。"""

    def __init__(self, target: SparseVolume):
        self.target = target

    def transmit(self, frame: Frame) -> None:
        if frame.unit_kind == "range":
            # 按偏移覆盖写：幂等，重复投递同一区间结果相同。
            self.target.write(frame.ident, frame.payload)
        elif frame.unit_kind == "block":
            # 整块覆盖：幂等，归零块以全零载荷覆盖。
            self.target.apply_block(frame.ident, frame.payload)
        else:  # pragma: no cover - 由 Frame 构造保证
            raise ValueError(f"未知帧类型: {frame.kind}")


class MeteredLink:
    """包装链路，累计真实投递帧的字节量（故障帧不计）。"""

    def __init__(self, inner: Link):
        self.inner = inner
        self.frames = 0
        self.payload_bytes = 0
        self.header_bytes = 0
        self.wire_bytes = 0

    def transmit(self, frame: Frame) -> None:
        self.inner.transmit(frame)
        self.frames += 1
        self.payload_bytes += frame.length
        self.header_bytes += frame.header_size
        self.wire_bytes += frame.wire_size


class FaultyLink:
    """故障注入链路：在第 ``fail_on_call`` 次调用时中断。

    ``apply_before_fail=False``（默认）：故障在投递前抛出，该帧未应用，
    游标不前进，恢复时从该单元重发。

    ``apply_before_fail=True``：先让内层链路成功应用（目的端已生效），
    再抛出中断，模拟“数据已到、ACK 丢失 / 游标未落盘”的窗口；
    恢复时重发同一单元，靠接收端幂等保证最终一致。
    """

    def __init__(
        self,
        inner: Link,
        fail_on_call: int,
        *,
        apply_before_fail: bool = False,
        error: type[Exception] = TransferInterrupted,
    ):
        if fail_on_call < 1:
            raise ValueError("fail_on_call 必须 >= 1")
        self.inner = inner
        self.fail_on_call = fail_on_call
        self.apply_before_fail = apply_before_fail
        self.error = error
        self.calls = 0

    def transmit(self, frame: Frame) -> None:
        self.calls += 1
        if self.calls == self.fail_on_call:
            if self.apply_before_fail:
                self.inner.transmit(frame)
            raise self.error(
                f"模拟传输中断：第 {self.calls} 帧（{frame.unit_kind} "
                f"ident={frame.ident} len={frame.length}）投递失败"
            )
        self.inner.transmit(frame)


class Replicator:
    """源卷 -> 目的卷 的增量复制器，游标持久化在 ``cursor_path``。"""

    def __init__(
        self,
        source: SparseVolume,
        target: SparseVolume,
        cursor_path: str | Path,
        link: Link | None = None,
    ):
        self.source = source
        self.target = target
        self.cursor = Cursor(cursor_path)
        self.link: Link = link if link is not None else LocalLink(target)

    def _start_or_resume_plan(self, mode: str) -> tuple[dict, list[Unit], bool]:
        state = self.cursor.load()
        pending = state.get("pending")
        if pending is None:
            acked_seq = int(state.get("acked_seq", 0))
            head_seq = self.source.journal.head_seq()
            if head_seq <= acked_seq:
                return state, [], False  # 无增量
            units = build_plan(self.source, mode, acked_seq, head_seq)
            if not units:
                # 有日志但合并后无单元（理论上不会），直接推进游标。
                state["acked_seq"] = head_seq
                state["pending"] = None
                self.cursor.save(state)
                return state, [], False
            pending = {
                "mode": mode,
                "head_seq": head_seq,
                "units": [u.to_dict() for u in units],
                "next_index": 0,
            }
            state["pending"] = pending
            self.cursor.save(state)  # 计划先落盘，再开始传
            return state, units, False

        if pending.get("mode") != mode:
            raise CursorModeMismatch(
                f"游标中存在未完成的 {pending.get('mode')} 计划，"
                f"不能以 {mode} 模式续传；请使用相同模式或清理游标"
            )
        units = [Unit.from_dict(d) for d in pending["units"]]
        resumed = int(pending.get("next_index", 0)) > 0
        return state, units, resumed

    def sync(self, mode: str = MODE_RANGES) -> SyncReport:
        """执行一次复制（可能因故障链路抛 :class:`TransferInterrupted`）。

        中断后用同一游标路径新建 :class:`Replicator` 再次调用即可续传。
        """
        if mode not in VALID_MODES:
            raise ValueError(f"未知复制模式: {mode!r}，可选 {VALID_MODES}")

        state, units, resumed = self._start_or_resume_plan(mode)
        acked_seq = int(state.get("acked_seq", 0))

        if not units:
            return SyncReport(mode=mode, idle=True, acked_seq=acked_seq)

        pending = state["pending"]
        report = SyncReport(
            mode=mode,
            units_total=len(units),
            resumed=resumed,
            acked_seq=acked_seq,
            head_seq=int(pending["head_seq"]),
        )

        next_index = int(pending.get("next_index", 0))
        try:
            while next_index < len(units):
                unit = units[next_index]
                payload = unit_payload(self.source, unit)
                frame = Frame.for_unit(unit, payload)
                self.link.transmit(frame)  # 投递 + 目的端应用
                report.add_frame(frame)

                next_index += 1
                pending["next_index"] = next_index
                self.cursor.save(state)  # 每个单元成功后立即持久化进度
        except TransferInterrupted:
            report.interrupted = True
            raise

        # 整个计划完成：推进复制游标，清除在途计划。
        state["acked_seq"] = int(pending["head_seq"])
        state["pending"] = None
        self.cursor.save(state)
        report.acked_seq = state["acked_seq"]
        return report

    # ------------------------------------------------------------------ #
    # 便于测试 / 演示的辅助
    # ------------------------------------------------------------------ #
    def cursor_state(self) -> dict:
        return self.cursor.load()
