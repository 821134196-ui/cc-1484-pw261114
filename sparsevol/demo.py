"""端到端演示场景：把所有能力串成一条可验证的流水线。

运行::

    python run_demo.py                 # 产物默认在 ./demo-run/
    python -m sparsevol.demo [目录]    # 等价

场景顺序
--------
1. 重叠写 / 归零 / 读边界：每一步都与内存影子模型逐字节比对。
2. 区间合并 + 块号展开展示。
3. 首次全量复制：ranges 与 blocks 两种策略到两个目的端，给出字节量。
4. 关键增量场景：先复制基线，再把“曾经有数据”的范围归零（含整块打孔），
   对比“只记录写、忽略归零”的错误做法与本后端的正确增量。
5. 中断 -> 持久化游标 -> 新实例续传（ranges 与 blocks 各一次）。
6. 导出原始镜像并用 ``cmp`` / SHA-256 验证目的端逐字节一致。
"""

from __future__ import annotations

import filecmp
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from .blockstore import BlockStore
from .intervals import Interval, block_ids_for, merge_intervals
from .journal import OP_WRITE
from .plan import MODE_BLOCKS, MODE_RANGES
from .replicate import (
    Cursor,
    FaultyLink,
    LocalLink,
    MeteredLink,
    Replicator,
    SyncReport,
    TransferInterrupted,
)
from .volume import SparseVolume

MAIN_BLOCK_SIZE = 512
MAIN_SIZE = 8192
RESUME_BLOCK_SIZE = 128
RESUME_SIZE = 4096

LogFn = Callable[..., None]


class DemoVerificationError(RuntimeError):
    """演示中的某项一致性校验失败。"""


@dataclass
class ShadowModel:
    """与卷并行维护的朴素字节数组，用作逐字节参照。"""

    size: int
    buf: bytearray = field(init=False)

    def __post_init__(self) -> None:
        self.buf = bytearray(self.size)

    def write(self, offset: int, data: bytes) -> None:
        self.buf[offset : offset + len(data)] = data

    def zero(self, offset: int, length: int) -> None:
        self.buf[offset : offset + length] = b"\x00" * length

    def bytes(self) -> bytes:
        return bytes(self.buf)


@dataclass
class DemoResult:
    workdir: Path
    shadow_ops_checked: int
    merged_full: list[Interval]
    block_ids_full: list[int]
    full_ranges: SyncReport
    full_blocks: SyncReport
    incr_ranges: SyncReport
    incr_blocks: SyncReport
    idle_ranges: SyncReport
    resume_r1_attempt1: SyncReport
    resume_r1_resume: SyncReport
    resume_b1_attempt1: SyncReport
    resume_b1_resume: SyncReport
    naive_mismatch_runs: list[tuple[int, int]]
    naive_mismatch_bytes: int
    sha256: dict[str, str]
    cmp_results: dict[str, bool]
    all_verified: bool


def _mismatch_runs(expected: bytes, actual: bytes) -> list[tuple[int, int]]:
    """返回两个等长字节串所有不同位置的连续区间 ``[start, end)``。"""
    if len(expected) != len(actual):
        raise DemoVerificationError("比对镜像长度不一致")
    runs: list[tuple[int, int]] = []
    i = 0
    n = len(expected)
    while i < n:
        if expected[i] == actual[i]:
            i += 1
            continue
        start = i
        while i < n and expected[i] != actual[i]:
            i += 1
        runs.append((start, i))
    return runs


def _cmp_files(a: Path, b: Path) -> tuple[bool, str]:
    """优先用系统 ``cmp`` 做逐字节比较，不可用时退回 filecmp。"""
    try:
        proc = subprocess.run(
            ["cmp", "-s", str(a), str(b)], capture_output=True, text=True, timeout=30
        )
        if proc.returncode == 0:
            return True, "cmp: 完全一致"
        return False, f"cmp 不一致: {proc.stderr.strip() or 'returncode=1'}"
    except FileNotFoundError:
        ok = filecmp.cmp(str(a), str(b), shallow=False)
        return ok, "filecmp: 完全一致" if ok else "filecmp: 不一致"


def _report_from_meter(meter: MeteredLink, mode: str, total: int, interrupted: bool) -> SyncReport:
    return SyncReport(
        mode=mode,
        units_total=total,
        units_sent=meter.frames,
        payload_bytes=meter.payload_bytes,
        header_bytes=meter.header_bytes,
        wire_bytes=meter.wire_bytes,
        interrupted=interrupted,
        resumed=False,
    )


class NaiveWriteOnlyReplicator:
    """【错误反例】只复制 ``W`` 记录、完全忽略 ``Z`` 归零记录的增量器。

    它代表题目要排除的错误做法：增量依据是“这次有没有写数据”，
    于是“以前有数据、这次被归零”的范围被当成无变化，目的端残留旧字节。
    """

    def __init__(self, source: SparseVolume, target: SparseVolume, after_seq: int):
        self.source = source
        self.target = target
        self.after_seq = after_seq
        self.payload_bytes = 0
        self.units = 0

    def sync(self) -> None:
        changes = [
            c for c in self.source.journal.since(self.after_seq) if c.op == OP_WRITE
        ]
        intervals = merge_intervals(
            [Interval(c.offset, c.offset + c.length) for c in changes]
        )
        for iv in intervals:
            data = self.source.read(iv.start, iv.length)
            self.target.write(iv.start, data)  # 只传新写，不传归零
            self.payload_bytes += iv.length
            self.units += 1


def run_demo(workdir: str | Path = "demo-run", log: LogFn = print) -> DemoResult:
    work = Path(workdir)
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True, exist_ok=True)

    src_dir = work / "volume-src"
    dst_r_dir = work / "replica-ranges"
    dst_b_dir = work / "replica-blocks"
    naive_dir = work / "replica-naive"
    rs_dir = work / "resume-src"
    rd_r_dir = work / "resume-dst-ranges"
    rd_b_dir = work / "resume-dst-blocks"
    cur_dir = work / "cursors"
    img_dir = work / "images"
    cur_dir.mkdir()
    img_dir.mkdir()

    log("=" * 72)
    log("小型稀疏卷后端 · 端到端验证")
    log(f"工作目录: {work}")
    log(f"主卷参数: size={MAIN_SIZE} B, block_size={MAIN_BLOCK_SIZE} B "
        f"({MAIN_SIZE // MAIN_BLOCK_SIZE} 个固定块)")
    log("=" * 72)

    # ------------------------------------------------------------------ #
    # 场景 1：重叠写 / 归零 / 读边界，影子模型逐字节检查
    # ------------------------------------------------------------------ #
    log("\n【1】重叠写、归零与边界读取（每步与内存影子模型比对整卷）")
    src = SparseVolume.create(src_dir, MAIN_SIZE, MAIN_BLOCK_SIZE)
    shadow = ShadowModel(MAIN_SIZE)

    w3 = bytes((i * 7 + 1) & 0xFF for i in range(40))
    w6 = bytes((i * 3 + 5) & 0xFF for i in range(30))

    phase1_ops: list[tuple[str, int, bytes | int, str]] = [
        ("W", 0, b"A" * 10, "写 [0,10)：卷首 10 个 A"),
        ("W", 8, b"B" * 20, "写 [8,28)：与上一个写重叠 [8,10)，覆盖 A"),
        ("W", 500, w3, "写 [500,540)：跨越 512 块边界（块0→块1）"),
        ("W", 2055, b"X", "写 [2055,2056)：块4 内单字节（2048+7）"),
        ("W", 120, b"Z" * 40, "写 [120,160)：先放入 40 字节 Z"),
        ("Z", 100, 64, "归零 [100,164)：把刚写入的 Z 区整体清零"),
        ("Z", 0, 12, "归零 [0,12)：清掉早先的 A 与 B 头部（曾有数据）"),
    ]
    checked = 0
    for op, off, payload, desc in phase1_ops:
        if op == "W":
            src.write(off, payload)  # type: ignore[arg-type]
            shadow.write(off, payload)  # type: ignore[arg-type]
        else:
            src.zero_range(off, payload)  # type: ignore[arg-type]
            shadow.zero(off, payload)  # type: ignore[arg-type]
        assert src.read_all() == shadow.bytes(), f"第 {checked + 1} 步后整卷不一致"
        checked += 1
        log(f"  ✓ {desc}")
    log(f"  → {checked} 次操作后整卷 {MAIN_SIZE} 字节与影子模型完全一致")

    # 边界探针：跨块缝、块首尾、孤立字节、归零区
    probes = [
        (505, 15, "跨 512 块缝读 [505,520)"),
        (511, 2, "块0/块1 接缝 [511,513)"),
        (2048, 16, "块4 起始 [2048,2064)（含 2055 的 X）"),
        (0, 16, "卷首 [0,16)（前 12 已归零，[12,16) 残留 B）"),
        (100, 64, "归零区 [100,164) 应全零"),
    ]
    for off, length, desc in probes:
        got = src.read(off, length)
        want = shadow.bytes()[off : off + length]
        assert got == want, f"边界探针失败: {desc}"
        preview = got[:12].hex(" ")
        log(f"  ✓ 边界读 {desc}: {preview}{' ...' if length > 12 else ''}")

    # ------------------------------------------------------------------ #
    # 场景 2：范围合并 / 块展开
    # ------------------------------------------------------------------ #
    log("\n【2】范围合并与固定块展开（基于全部变更记录）")
    all_ivs = [Interval(c.offset, c.offset + c.length) for c in src.journal.records]
    merged_full = merge_intervals(all_ivs)
    block_ids_full = block_ids_for(merged_full, MAIN_BLOCK_SIZE)
    for iv in merged_full:
        log(f"  合并脏区间 [{iv.start:>5},{iv.end:>5})  长度 {iv.length:>4} B")
    log(f"  展开为固定块号: {block_ids_full}（每块 {MAIN_BLOCK_SIZE} B）")
    assert [iv.length for iv in merged_full] == [28, 64, 40, 1]
    assert block_ids_full == [0, 1, 4]

    # ------------------------------------------------------------------ #
    # 场景 3：首次全量复制（两种策略 → 两个目的端）
    # ------------------------------------------------------------------ #
    log("\n【3】首次全量复制：固定脏区间(ranges) vs 固定块(blocks)")
    dst_r = SparseVolume.create(dst_r_dir, MAIN_SIZE, MAIN_BLOCK_SIZE)
    dst_b = SparseVolume.create(dst_b_dir, MAIN_SIZE, MAIN_BLOCK_SIZE)

    meter_r0 = MeteredLink(LocalLink(dst_r))
    cursor_r = cur_dir / "main-ranges.json"
    rep_r = Replicator(src, dst_r, cursor_r, link=meter_r0)
    full_ranges = rep_r.sync(MODE_RANGES)

    meter_b0 = MeteredLink(LocalLink(dst_b))
    cursor_b = cur_dir / "main-blocks.json"
    rep_b = Replicator(src, dst_b, cursor_b, link=meter_b0)
    full_blocks = rep_b.sync(MODE_BLOCKS)

    assert meter_r0.wire_bytes == full_ranges.wire_bytes
    assert meter_b0.wire_bytes == full_blocks.wire_bytes

    src_sha = src.sha256()
    sha = {"src": src_sha, "dst_ranges": dst_r.sha256(), "dst_blocks": dst_b.sha256()}
    assert dst_r.read_all() == src.read_all()
    assert dst_b.read_all() == src.read_all()
    src_img = src.export_raw(img_dir / "src.img")
    r_img = dst_r.export_raw(img_dir / "dst-ranges.img")
    b_img = dst_b.export_raw(img_dir / "dst-blocks.img")

    log(f"  {full_ranges.summary_line()}")
    log(f"  {full_blocks.summary_line()}")
    log(f"  字节量对比：净荷 {full_blocks.payload_bytes} B(块) vs "
        f"{full_ranges.payload_bytes} B(区间)，"
        f"块策略多传 {full_blocks.payload_bytes / max(1, full_ranges.payload_bytes):.1f}×；"
        f"含帧头线上 {full_blocks.wire_bytes} B vs {full_ranges.wire_bytes} B")
    log(f"  SHA-256 源/区间目的/块目的 一致: {src_sha[:16]}…")

    # ------------------------------------------------------------------ #
    # 场景 4：归零增量 —— 核心正确性
    # ------------------------------------------------------------------ #
    log("\n【4】增量复制：把“曾经有数据、现在已归零”的范围传过去")
    src.write(300, w6)
    shadow.write(300, w6)
    checked += 1
    log("  ✓ 新写 [300,330) 30 字节（块0）")

    src.zero_range(12, 16)
    shadow.zero(12, 16)
    checked += 1
    log("  ✓ 归零 [12,28)：这 16 字节此前是已复制到目的端的 B 数据")

    src.zero_range(2055, 1)
    shadow.zero(2055, 1)
    checked += 1
    log("  ✓ 归零 [2055,2056)：块4 唯一字节被清零，块文件应被打孔删除")
    assert src.read_all() == shadow.bytes()
    assert not (src_dir / "blocks" / BlockStore.block_filename(4)).exists(), (
        "块4 整体归零后应删除块文件（打孔）"
    )
    log(f"  源卷当前占盘块数={len(src.allocated_block_ids())}，"
        f"占盘字节={src.allocated_bytes()}（归零前为 3 块 / 1536 B）")

    # 4a. 错误做法对照：从与 ranges 目的端相同的基线复制一份 naive 目的端
    shutil.copytree(dst_r_dir, naive_dir)
    dst_n = SparseVolume.open(naive_dir)
    naive = NaiveWriteOnlyReplicator(src, dst_n, after_seq=7)
    naive.sync()
    naive_runs = _mismatch_runs(src.read_all(), dst_n.read_all())
    naive_bytes = sum(e - s for s, e in naive_runs)
    sha["dst_naive_wrong"] = dst_n.sha256()
    n_img = dst_n.export_raw(img_dir / "dst-naive-wrong.img")
    log(f"  ✗ 错误的“只传写、忽略归零”增量：传了 {naive.units} 个区间 / "
        f"{naive.payload_bytes} B，目的端与源出现 {len(naive_runs)} 段不一致 "
        f"共 {naive_bytes} B：")
    for s, e in naive_runs:
        log(f"      残留区间 [{s},{e})：源={src.read(s, min(4, e - s)).hex(' ')}，"
            f"错误目的端={dst_n.read(s, min(4, e - s)).hex(' ')}")
    assert naive_runs == [(12, 28), (2055, 2056)], "naive 反例应恰好漏掉两处归零"
    assert dst_n.read(2055, 1) == b"X"  # 旧数据残留

    # 4b. 正确增量：新建复制会话（模拟新进程），沿用原游标文件
    meter_r1 = MeteredLink(LocalLink(dst_r))
    rep_r2 = Replicator(src, dst_r, cursor_r, link=meter_r1)
    incr_ranges = rep_r2.sync(MODE_RANGES)

    meter_b1 = MeteredLink(LocalLink(dst_b))
    rep_b2 = Replicator(src, dst_b, cursor_b, link=meter_b1)
    incr_blocks = rep_b2.sync(MODE_BLOCKS)

    # 空闲再同步一次：游标已到 head，应 0 传输
    idle = Replicator(src, dst_r, cursor_r, link=MeteredLink(LocalLink(dst_r))).sync(
        MODE_RANGES
    )

    assert dst_r.read_all() == src.read_all()
    assert dst_b.read_all() == src.read_all()
    dst_r.export_raw(r_img)
    dst_b.export_raw(b_img)
    sha["dst_ranges_after_incr"] = dst_r.sha256()
    sha["dst_blocks_after_incr"] = dst_b.sha256()
    log(f"  ✓ 正确增量(ranges) {incr_ranges.summary_line()}")
    log(f"  ✓ 正确增量(blocks) {incr_blocks.summary_line()}")
    log(f"  ✓ 归零区间在 ranges 计划中以全零载荷发出、在 blocks 计划中"
        f"以全零块 {MAIN_BLOCK_SIZE} B 发出（块4 文件虽已删除，仍读为零块）")
    log(f"  ✓ 再次同步为空闲: {idle.summary_line()}")
    assert rep_r2.cursor_state()["acked_seq"] == src.journal.head_seq() == 10
    assert rep_b2.cursor_state()["pending"] is None
    assert incr_ranges.payload_bytes == 47
    assert incr_blocks.payload_bytes == 1024
    assert idle.idle and idle.wire_bytes == 0

    # ------------------------------------------------------------------ #
    # 场景 5：中断 + 断点续传（ranges 与 blocks）
    # ------------------------------------------------------------------ #
    log("\n【5】复制中断后接着传：游标逐单元落盘，新实例从断点继续")
    rsrc = SparseVolume.create(rs_dir, RESUME_SIZE, RESUME_BLOCK_SIZE)
    rshadow = ShadowModel(RESUME_SIZE)
    resume_ops: list[tuple[str, int, bytes | int]] = [
        ("W", 0, b"r0"),                         # [0,2) len2
        ("W", 64, b"OVERLAP-AAAA"),              # [64,76) len12
        ("W", 70, b"BBBB"),                      # [70,74) 与上一条重叠 -> 合并 [64,76)
        ("W", 133, b"r1-data"),                  # 128+5，块1，[133,140) len7
        ("W", 276, b"r2"),                       # 256+20，块2，[276,278) len2
        ("W", 515, b"r3-long"),                  # 512+3，块4，[515,522)
        ("W", 832, b"r4"),                       # 768+64 = 块6 起点
        ("W", 1124, b"r5"),                      # 1024+100，块8
        ("W", 1537, b"r6"),                      # 1536+1，块12
        ("W", 2125, b"r7-payload"),              # 2048+77，块16，len10
        ("W", 3112, b"r8"),                      # 3072+40，块24
        ("W", 3704, b"r9-tail"),                 # 3584+120，块28
        ("W", 3900, b"LAST-DATA"),               # 块30，[3900,3909)
        ("Z", 3902, 3),                          # 与 LAST-DATA 重叠的归零
    ]
    for op, off, payload in resume_ops:
        if op == "W":
            rsrc.write(off, payload)  # type: ignore[arg-type]
            rshadow.write(off, payload)  # type: ignore[arg-type]
        else:
            rsrc.zero_range(off, payload)  # type: ignore[arg-type]
            rshadow.zero(off, payload)  # type: ignore[arg-type]
    assert rsrc.read_all() == rshadow.bytes()
    resume_merged = merge_intervals(
        [Interval(c.offset, c.offset + c.length) for c in rsrc.journal.records]
    )
    resume_bids = block_ids_for(resume_merged, RESUME_BLOCK_SIZE)
    log(f"  续传 workload 合并为 {len(resume_merged)} 个脏区间，"
        f"展开 {len(resume_bids)} 个固定块 {resume_bids}")

    # 5a. ranges 模式：第 5 帧调用时中断（前 4 帧已送达且游标落盘）
    rd_r = SparseVolume.create(rd_r_dir, RESUME_SIZE, RESUME_BLOCK_SIZE)
    cur_resume_r = cur_dir / "resume-ranges.json"
    meter_a = MeteredLink(LocalLink(rd_r))
    fault_a = FaultyLink(meter_a, fail_on_call=5)
    rep_a = Replicator(rsrc, rd_r, cur_resume_r, link=fault_a)
    try:
        rep_a.sync(MODE_RANGES)
        raise DemoVerificationError("应当触发中断")
    except TransferInterrupted as exc:
        log(f"  模拟中断(ranges): {exc}")
    r1_attempt1 = _report_from_meter(meter_a, MODE_RANGES, len(resume_merged), True)
    state_after_crash = Cursor(cur_resume_r).load()
    log(f"  中断后游标: next_index={state_after_crash['pending']['next_index']}"
        f"/{len(resume_merged)}，acked_seq={state_after_crash['acked_seq']}（未推进）")
    assert state_after_crash["pending"]["next_index"] == 4

    # 模拟进程重启：重新打开源 / 目的 / 游标，新链路续传
    rsrc2 = SparseVolume.open(rs_dir)
    rd_r2 = SparseVolume.open(rd_r_dir)
    meter_b = MeteredLink(LocalLink(rd_r2))
    rep_b = Replicator(rsrc2, rd_r2, cur_resume_r, link=meter_b)
    r1_resume = rep_b.sync(MODE_RANGES)
    log(f"  续传完成(ranges): {r1_resume.summary_line()}")
    assert r1_resume.resumed and r1_resume.units_sent == len(resume_merged) - 4

    r_resume_img = rd_r2.export_raw(img_dir / "resume-dst-ranges.img")
    r_src_img = rsrc2.export_raw(img_dir / "resume-src.img")
    assert rd_r2.read_all() == rsrc2.read_all() == rshadow.bytes()
    sha["resume_src"] = rsrc2.sha256()
    sha["resume_dst_ranges"] = rd_r2.sha256()
    final_cursor_r = Cursor(cur_resume_r).load()
    assert final_cursor_r["pending"] is None
    assert final_cursor_r["acked_seq"] == rsrc2.journal.head_seq() == len(resume_ops)

    # 5b. blocks 模式：第 4 帧调用时中断（前 3 块已送达），再续传
    rd_b = SparseVolume.create(rd_b_dir, RESUME_SIZE, RESUME_BLOCK_SIZE)
    cur_resume_b = cur_dir / "resume-blocks.json"
    meter_c = MeteredLink(LocalLink(rd_b))
    fault_c = FaultyLink(meter_c, fail_on_call=4)
    rep_c = Replicator(rsrc, rd_b, cur_resume_b, link=fault_c)
    try:
        rep_c.sync(MODE_BLOCKS)
        raise DemoVerificationError("应当触发中断")
    except TransferInterrupted as exc:
        log(f"  模拟中断(blocks): {exc}")
    b1_attempt1 = _report_from_meter(meter_c, MODE_BLOCKS, len(resume_bids), True)
    state_b_crash = Cursor(cur_resume_b).load()
    assert state_b_crash["pending"]["next_index"] == 3

    rsrc3 = SparseVolume.open(rs_dir)
    rd_b2 = SparseVolume.open(rd_b_dir)
    meter_d = MeteredLink(LocalLink(rd_b2))
    rep_d = Replicator(rsrc3, rd_b2, cur_resume_b, link=meter_d)
    b1_resume = rep_d.sync(MODE_BLOCKS)
    log(f"  续传完成(blocks): {b1_resume.summary_line()}")
    assert b1_resume.resumed and b1_resume.units_sent == len(resume_bids) - 3
    b_resume_img = rd_b2.export_raw(img_dir / "resume-dst-blocks.img")
    assert rd_b2.read_all() == rsrc3.read_all() == rshadow.bytes()
    sha["resume_dst_blocks"] = rd_b2.sha256()

    agg_r = SyncReport(mode=MODE_RANGES)
    agg_r.merge(r1_attempt1).merge(r1_resume)
    agg_b = SyncReport(mode=MODE_BLOCKS)
    agg_b.merge(b1_attempt1).merge(b1_resume)
    log(f"  中断+续传合计(ranges): {agg_r.summary_line()}（两次运行字节相加）")
    log(f"  中断+续传合计(blocks): {agg_b.summary_line()}")
    assert agg_r.payload_bytes == 64  # 2+12+7+2+7+2+2+2+10+2+7+9
    assert agg_b.payload_bytes == len(resume_bids) * RESUME_BLOCK_SIZE == 1408

    # ------------------------------------------------------------------ #
    # 场景 6：外部 cmp 逐字节验证 + 落盘产物
    # ------------------------------------------------------------------ #
    log("\n【6】目的端恢复验证（导出原始镜像，cmp / SHA-256 逐字节核对）")
    src_final_img = src.export_raw(img_dir / "src-final.img")
    sha["src_final"] = src.sha256()
    cmp_pairs = {
        "main-final-vs-ranges": (src_final_img, r_img),
        "main-final-vs-blocks": (src_final_img, b_img),
        "resume-ranges": (r_src_img, r_resume_img),
        "resume-blocks": (r_src_img, b_resume_img),
    }
    cmp_results: dict[str, bool] = {}
    for name, (a, b) in cmp_pairs.items():
        ok, msg = _cmp_files(a, b)
        cmp_results[name] = ok
        log(f"  {'✓' if ok else '✗'} cmp {name}: {a.name} == {b.name} — {msg}")
        assert ok, f"镜像逐字节比对失败: {name}"

    log(f"\n  SHA-256 汇总:")
    for name, digest in sha.items():
        log(f"    {name:<24} {digest}")
    assert sha["src_final"] == sha["dst_ranges_after_incr"] == sha["dst_blocks_after_incr"]
    assert sha["resume_src"] == sha["resume_dst_ranges"] == sha["resume_dst_blocks"]

    block_files = list((src_dir / "blocks").glob("*.blk"))
    log(f"\n  落盘产物示例: 主卷 blocks/ 下 {len(block_files)} 个块文件，"
        f"journal {len(src.journal.records)} 条变更；游标目录 {cur_dir}")
    for p in sorted(cur_dir.glob("*.json")):
        log(f"    cursor: {p.name} ({p.stat().st_size} B)")

    all_verified = all(cmp_results.values()) and bool(naive_runs) and not (
        src.read_all() != dst_r.read_all() or src.read_all() != dst_b.read_all()
    )
    log("\n" + "=" * 72)
    log("全部场景通过：范围合并 / 块落盘 / 游标续传 / 归零增量 / 逐字节一致")
    log("=" * 72)

    return DemoResult(
        workdir=work,
        shadow_ops_checked=checked,
        merged_full=merged_full,
        block_ids_full=block_ids_full,
        full_ranges=full_ranges,
        full_blocks=full_blocks,
        incr_ranges=incr_ranges,
        incr_blocks=incr_blocks,
        idle_ranges=idle,
        resume_r1_attempt1=r1_attempt1,
        resume_r1_resume=r1_resume,
        resume_b1_attempt1=b1_attempt1,
        resume_b1_resume=b1_resume,
        naive_mismatch_runs=naive_runs,
        naive_mismatch_bytes=naive_bytes,
        sha256=sha,
        cmp_results=cmp_results,
        all_verified=all_verified,
    )


def main(argv: list[str] | None = None) -> int:
    import sys

    args = sys.argv[1:] if argv is None else argv
    workdir = Path(args[0]) if args else Path("demo-run")
    try:
        run_demo(workdir)
    except DemoVerificationError as exc:
        print(f"\n[演示校验失败] {exc}", file=__import__("sys").stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
