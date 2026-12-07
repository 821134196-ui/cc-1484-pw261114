"""复制器：两种策略的字节计量、归零增量、中断续传、幂等重放、游标。"""

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sparsevol.frames import Frame, HEADER_SIZE  # noqa: E402
from sparsevol.plan import MODE_BLOCKS, MODE_RANGES  # noqa: E402
from sparsevol.replicate import (  # noqa: E402
    Cursor,
    CursorModeMismatch,
    FaultyLink,
    LocalLink,
    MeteredLink,
    Replicator,
    TransferInterrupted,
)
from sparsevol.volume import SparseVolume  # noqa: E402


MAIN_SIZE = 8192
MAIN_BS = 512
RESUME_SIZE = 4096
RESUME_BS = 128


def main_phase1(v: SparseVolume) -> None:
    v.write(0, b"A" * 10)
    v.write(8, b"B" * 20)  # 与上一条重叠
    v.write(500, bytes((i * 7 + 1) & 0xFF for i in range(40)))  # 跨 512 边界
    v.write(2055, b"X")  # 块4 单字节
    v.write(120, b"Z" * 40)
    v.zero_range(100, 64)  # 归零刚写入的 Z 区
    v.zero_range(0, 12)  # 归零早先有数据的卷首


def main_phase2(v: SparseVolume) -> None:
    v.write(300, bytes((i * 3 + 5) & 0xFF for i in range(30)))
    v.zero_range(12, 16)  # 归零已复制过的 B 残留
    v.zero_range(2055, 1)  # 归零孤立 X -> 块4 打孔


def resume_workload(v: SparseVolume) -> None:
    """12 个合并脏区间 / 11 个脏块的确定性 workload。"""
    v.write(0, b"r0")
    v.write(64, b"OVERLAP-AAAA")
    v.write(70, b"BBBB")  # 与 [64,78) 重叠，合并后仍为 [64,78)
    v.write(133, b"r1-data")
    v.write(276, b"r2")
    v.write(515, b"r3-long")
    v.write(832, b"r4")
    v.write(1124, b"r5")
    v.write(1537, b"r6")
    v.write(2125, b"r7-payload")
    v.write(3112, b"r8")
    v.write(3704, b"r9-tail")
    v.write(3900, b"LAST-DATA")
    v.zero_range(3902, 3)  # 与 LAST-DATA 重叠的归零


class RecordingLink:
    """记录所有帧并把帧投递到目的卷。"""

    def __init__(self, target: SparseVolume):
        self.inner = LocalLink(target)
        self.frames: list[Frame] = []

    def transmit(self, frame: Frame) -> None:
        self.frames.append(frame)
        self.inner.transmit(frame)


class ReplicationTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="sv-rep-"))
        self.src_dir = self.tmp / "src"
        self.cur_dir = self.tmp / "cursors"
        self.cur_dir.mkdir()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def open_src(self, size=MAIN_SIZE, bs=MAIN_BS):
        return SparseVolume.create(self.src_dir, size, bs)

    def open_dst(self, name, size=MAIN_SIZE, bs=MAIN_BS):
        return SparseVolume.create(self.tmp / name, size, bs)

    def cursor(self, name):
        return self.cur_dir / name


class TestFullSyncAccounting(ReplicationTestBase):
    def test_ranges_vs_blocks_bytes_and_identity(self):
        src = self.open_src()
        main_phase1(src)
        dst_r = self.open_dst("dst-r")
        dst_b = self.open_dst("dst-b")

        rep_r = Replicator(src, dst_r, self.cursor("r.json"))
        report_r = rep_r.sync(MODE_RANGES)
        rep_b = Replicator(src, dst_b, self.cursor("b.json"))
        report_b = rep_b.sync(MODE_BLOCKS)

        # 脏区间：[0,28)+[100,164)+[500,540)+[2055,2056)
        self.assertEqual(report_r.units_total, 4)
        self.assertEqual(report_r.payload_bytes, 28 + 64 + 40 + 1)
        self.assertEqual(report_r.payload_bytes, 133)
        self.assertEqual(report_r.header_bytes, 4 * HEADER_SIZE)
        self.assertEqual(report_r.wire_bytes, 133 + 4 * HEADER_SIZE)
        self.assertFalse(report_r.idle)

        # 固定块：块 {0,1,4}，每块 512 B
        self.assertEqual(report_b.units_total, 3)
        self.assertEqual(report_b.payload_bytes, 3 * MAIN_BS)
        self.assertEqual(report_b.payload_bytes, 1536)
        self.assertEqual(report_b.header_bytes, 3 * HEADER_SIZE)
        self.assertEqual(report_b.wire_bytes, 1536 + 3 * HEADER_SIZE)

        # 块策略显著更费字节
        self.assertGreater(report_b.payload_bytes, report_r.payload_bytes * 10)

        # 目的端逐字节一致
        self.assertEqual(dst_r.read_all(), src.read_all())
        self.assertEqual(dst_b.read_all(), src.read_all())
        self.assertEqual(dst_r.sha256(), src.sha256())
        self.assertEqual(dst_b.sha256(), src.sha256())

        # 游标推进到 head_seq=7，pending 清空
        state = rep_r.cursor_state()
        self.assertEqual(state["acked_seq"], 7)
        self.assertIsNone(state["pending"])

    def test_idle_sync_transfers_nothing(self):
        src = self.open_src()
        src.write(0, b"x")
        dst = self.open_dst("dst")
        cur = self.cursor("idle.json")
        Replicator(src, dst, cur).sync(MODE_RANGES)
        again = Replicator(src, dst, cur).sync(MODE_RANGES)
        self.assertTrue(again.idle)
        self.assertEqual(again.wire_bytes, 0)
        self.assertEqual(again.units_sent, 0)


class TestZeroingIncrement(ReplicationTestBase):
    def test_zeroed_range_is_replicated_by_both_modes(self):
        src = self.open_src()
        main_phase1(src)

        dst_r = self.open_dst("dst-r")
        dst_b = self.open_dst("dst-b")
        cur_r, cur_b = self.cursor("r.json"), self.cursor("b.json")
        Replicator(src, dst_r, cur_r).sync(MODE_RANGES)
        Replicator(src, dst_b, cur_b).sync(MODE_BLOCKS)

        main_phase2(src)
        # 块4 的唯一字节被归零 -> 源端打孔
        self.assertFalse((self.src_dir / "blocks" / "000000000004.blk").exists())

        rec_r = RecordingLink(dst_r)
        rep_r = Replicator(src, dst_r, cur_r, link=rec_r)
        inc_r = rep_r.sync(MODE_RANGES)

        rec_b = RecordingLink(dst_b)
        rep_b = Replicator(src, dst_b, cur_b, link=rec_b)
        inc_b = rep_b.sync(MODE_BLOCKS)

        # ranges 增量计量
        self.assertEqual(inc_r.units_total, 3)
        self.assertEqual(inc_r.payload_bytes, 16 + 30 + 1)  # [12,28)[300,330)[2055]
        self.assertEqual(inc_r.wire_bytes, 47 + 3 * HEADER_SIZE)
        # blocks 增量只涉及块 0 与块 4（块4 已打孔，载荷必须是全零块）
        self.assertEqual(inc_b.units_total, 2)
        self.assertEqual(inc_b.payload_bytes, 2 * MAIN_BS)

        # 关键：归零区间以全零载荷出现在帧里
        range_frames = {f.ident: f for f in rec_r.frames if f.unit_kind == "range"}
        self.assertEqual(range_frames[12].payload, b"\x00" * 16)
        self.assertEqual(range_frames[2055].payload, b"\x00" * 1)
        self.assertEqual(range_frames[300].payload, bytes((i * 3 + 5) & 0xFF for i in range(30)))

        block_frames = {f.ident: f for f in rec_b.frames if f.unit_kind == "block"}
        self.assertEqual(set(block_frames), {0, 4})
        self.assertEqual(block_frames[4].payload, b"\x00" * MAIN_BS)  # 打孔块读为零块
        # 块0 中 [12,28) 已零、[300,330) 是新数据
        self.assertEqual(block_frames[0].payload[12:28], b"\x00" * 16)
        self.assertEqual(
            block_frames[0].payload[300:330],
            bytes((i * 3 + 5) & 0xFF for i in range(30)),
        )

        # 两个目的端都恢复出与源逐字节一致的卷
        self.assertEqual(dst_r.read_all(), src.read_all())
        self.assertEqual(dst_b.read_all(), src.read_all())
        self.assertEqual(dst_r.sha256(), src.sha256())
        self.assertEqual(dst_b.sha256(), src.sha256())
        self.assertEqual(rep_r.cursor_state()["acked_seq"], 10)
        self.assertEqual(rep_b.cursor_state()["acked_seq"], 10)

    def test_naive_write_only_replicator_leaves_stale_data(self):
        """复现题目点名的错误：忽略 Z 记录 -> 归零范围在目的端残留。"""
        from sparsevol.demo import NaiveWriteOnlyReplicator

        src = self.open_src()
        main_phase1(src)
        dst_r = self.open_dst("dst-r")
        cur_r = self.cursor("r.json")
        Replicator(src, dst_r, cur_r).sync(MODE_RANGES)  # 正确基线到 seq=7

        # 把基线目的端复制一份给 naive 对照（模拟同一基线的另一个副本）
        naive_dir = self.tmp / "dst-naive"
        shutil.copytree(self.tmp / "dst-r", naive_dir)
        dst_n = SparseVolume.open(naive_dir)

        main_phase2(src)
        NaiveWriteOnlyReplicator(src, dst_n, after_seq=7).sync()

        expected = src.read_all()
        actual = dst_n.read_all()
        diffs = [i for i, (a, b) in enumerate(zip(expected, actual)) if a != b]
        self.assertEqual(diffs[0], 12)
        self.assertEqual(diffs[-1], 2055)
        # 恰好两段：[12,28) 的 B 残留与 [2055] 的 X 残留
        self.assertEqual(actual[12:28], b"B" * 16)  # 注意 [12,28) 原是 B 数据
        self.assertEqual(actual[2055], ord("X"))
        self.assertEqual(expected[12:28], b"\x00" * 16)
        self.assertEqual(expected[2055], 0)
        self.assertEqual(len(diffs), 17)


class TestResume(ReplicationTestBase):
    def _resume_pair(self, mode, fail_on_call, dst_name, cursor_name):
        src = SparseVolume.create(self.src_dir, RESUME_SIZE, RESUME_BS)
        resume_workload(src)
        dst = SparseVolume.create(self.tmp / dst_name, RESUME_SIZE, RESUME_BS)
        cursor = self.cursor(cursor_name)
        meter = MeteredLink(LocalLink(dst))
        faulty = FaultyLink(meter, fail_on_call=fail_on_call)
        rep = Replicator(src, dst, cursor, link=faulty)
        with self.assertRaises(TransferInterrupted):
            rep.sync(mode)
        return src, dst, cursor, meter

    def test_ranges_resume_from_persisted_cursor(self):
        src, dst, cursor, meter = self._resume_pair(
            MODE_RANGES, fail_on_call=5, dst_name="dst-rr", cursor_name="rr.json"
        )
        # 前 4 个单元已送达：[0,2)len2 [64,76)len12 [133,140)len7 [276,278)len2
        self.assertEqual(meter.frames, 4)
        self.assertEqual(meter.payload_bytes, 2 + 12 + 7 + 2)

        state = Cursor(cursor).load()
        self.assertEqual(state["pending"]["next_index"], 4)
        self.assertEqual(len(state["pending"]["units"]), 12)
        self.assertEqual(state["acked_seq"], 0)  # 计划未完成，主游标不推进

        # 模拟进程重启：重新打开所有对象，新链路续传
        src2 = SparseVolume.open(self.src_dir)
        dst2 = SparseVolume.open(self.tmp / "dst-rr")
        rec = RecordingLink(dst2)
        rep2 = Replicator(src2, dst2, cursor, link=rec)
        report = rep2.sync(MODE_RANGES)

        self.assertTrue(report.resumed)
        self.assertEqual(report.units_total, 12)
        self.assertEqual(report.units_sent, 8)
        # 续传部分净荷 = 总 64 - 首批 23 = 41
        self.assertEqual(report.payload_bytes, 64 - 23)
        self.assertEqual([f.ident for f in rec.frames][0], 515)  # 从第 5 单元开始
        self.assertEqual([f.ident for f in rec.frames], [515, 832, 1124, 1537,
                                                         2125, 3112, 3704, 3900])

        self.assertEqual(dst2.read_all(), src2.read_all())
        self.assertEqual(dst2.sha256(), src2.sha256())
        final = Cursor(cursor).load()
        self.assertIsNone(final["pending"])
        self.assertEqual(final["acked_seq"], 14)  # 14 次变更操作

    def test_blocks_resume_from_persisted_cursor(self):
        src, dst, cursor, meter = self._resume_pair(
            MODE_BLOCKS, fail_on_call=4, dst_name="dst-rb", cursor_name="rb.json"
        )
        self.assertEqual(meter.frames, 3)  # 块 0,1,2 已传
        state = Cursor(cursor).load()
        self.assertEqual(state["pending"]["next_index"], 3)

        src2 = SparseVolume.open(self.src_dir)
        dst2 = SparseVolume.open(self.tmp / "dst-rb")
        meter2 = MeteredLink(LocalLink(dst2))
        report = Replicator(src2, dst2, cursor, link=meter2).sync(MODE_BLOCKS)

        self.assertTrue(report.resumed)
        self.assertEqual(report.units_total, 11)
        self.assertEqual(report.units_sent, 8)
        self.assertEqual(meter2.payload_bytes, 8 * RESUME_BS)
        self.assertEqual(dst2.read_all(), src2.read_all())
        self.assertEqual(dst2.sha256(), src2.sha256())
        self.assertIsNone(Cursor(cursor).load()["pending"])

    def test_crash_after_apply_resends_idempotently(self):
        src = self.open_src(size=512, bs=64)
        src.write(0, b"aaaa")
        src.write(100, b"bb")
        src.write(200, b"ccc")
        src.write(300, b"dddd")
        dst = self.open_dst("dst-idem", size=512, bs=64)
        cursor = self.cursor("idem.json")

        # 第 2 帧：目的端已应用，但链路随后中断（ACK/游标窗口）
        faulty = FaultyLink(
            LocalLink(dst), fail_on_call=2, apply_before_fail=True
        )
        rep = Replicator(src, dst, cursor, link=faulty)
        with self.assertRaises(TransferInterrupted):
            rep.sync(MODE_RANGES)
        self.assertEqual(Cursor(cursor).load()["pending"]["next_index"], 1)

        rec = RecordingLink(dst)
        report = Replicator(src, dst, cursor, link=rec).sync(MODE_RANGES)
        self.assertEqual([f.ident for f in rec.frames], [100, 200, 300])  # 重发第2单元
        self.assertEqual(dst.read_all(), src.read_all())  # 重复覆盖无副作用
        self.assertEqual(report.units_sent, 3)

    def test_mode_mismatch_with_pending_plan_raises(self):
        src = self.open_src()
        src.write(0, b"x" * 100)
        dst = self.open_dst("dst-mm")
        cursor = self.cursor("mm.json")
        faulty = FaultyLink(LocalLink(dst), fail_on_call=1)
        with self.assertRaises(TransferInterrupted):
            Replicator(src, dst, cursor, link=faulty).sync(MODE_RANGES)
        with self.assertRaises(CursorModeMismatch):
            Replicator(src, dst, cursor).sync(MODE_BLOCKS)


class TestFrameCodec(unittest.TestCase):
    def test_roundtrip_and_crc_detects_corruption(self):
        payload = b"frame-payload-\x00\x01\x02" * 10
        frame = Frame(kind=1, ident=12345, payload=payload)
        wire = frame.encode()
        self.assertEqual(len(wire), HEADER_SIZE + len(payload))
        decoded = Frame.decode(wire)
        self.assertEqual(decoded, frame)
        corrupt = bytearray(wire)
        corrupt[-1] ^= 0xFF
        from sparsevol.frames import FrameError

        with self.assertRaises(FrameError):
            Frame.decode(bytes(corrupt))

    def test_short_frame_rejected(self):
        from sparsevol.frames import FrameError

        with self.assertRaises(FrameError):
            Frame.decode(b"short")


if __name__ == "__main__":
    unittest.main(verbosity=2)
