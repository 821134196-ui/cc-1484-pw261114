"""SparseVolume 读写 / 归零 / 落盘 / 重开的测试（含随机重叠影子模型）。"""

import random
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sparsevol.blockstore import BlockStore  # noqa: E402
from sparsevol.volume import SparseVolume  # noqa: E402


class VolumeTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="sv-vol-"))
        self.vol_dir = self.tmp / "volume"

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def make_volume(self, size=128, block_size=16):
        return SparseVolume.create(self.vol_dir, size, block_size)


class TestBasicReadWrite(VolumeTestBase):
    def test_initial_volume_is_zero_hole(self):
        v = self.make_volume()
        self.assertEqual(v.read_all(), b"\x00" * 128)
        self.assertEqual(v.allocated_block_ids(), [])
        self.assertEqual(v.allocated_bytes(), 0)
        # 读任意空洞范围都是零
        self.assertEqual(v.read(100, 4), b"\x00\x00\x00\x00")

    def test_write_and_read_within_and_across_blocks(self):
        v = self.make_volume(size=64, block_size=16)
        v.write(0, b"hello")
        self.assertEqual(v.read(0, 5), b"hello")
        # [14,20) 跨块0([0,16)) 与块1([16,32))
        v.write(14, b"abcdef")
        self.assertEqual(v.read(14, 6), b"abcdef")
        # [0,5)=hello，[5,14) 共 9 个空洞零，[14,20)=abcdef（跨块缝）
        self.assertEqual(v.read(0, 20), b"hello" + b"\x00" * 9 + b"abcdef")
        # 两个块文件都落盘，且长度为满块 16
        self.assertTrue((self.vol_dir / "blocks" / BlockStore.block_filename(0)).exists())
        self.assertTrue((self.vol_dir / "blocks" / BlockStore.block_filename(1)).exists())
        self.assertEqual(
            (self.vol_dir / "blocks" / BlockStore.block_filename(0)).stat().st_size, 16
        )

    def test_overlapping_writes_last_writer_wins(self):
        v = self.make_volume()
        v.write(0, b"0123456789")
        v.write(5, b"ABC")  # 覆盖 [5,8)
        self.assertEqual(v.read(0, 10), b"01234ABC89")
        v.write(8, b"XY")  # 再重叠
        self.assertEqual(v.read(0, 10), b"01234ABCXY")

    def test_bounds_checks(self):
        v = self.make_volume(size=32, block_size=8)
        with self.assertRaises(ValueError):
            v.write(30, b"abcd")  # [30,34) 越界 2
        with self.assertRaises(ValueError):
            v.read(31, 2)
        with self.assertRaises(ValueError):
            v.write(-1, b"x")
        with self.assertRaises(TypeError):
            v.write(0, "str-not-bytes")  # type: ignore[arg-type]
        # 越界写入不得产生任何变更日志
        self.assertEqual(v.journal.head_seq(), 0)


class TestZeroing(VolumeTestBase):
    def test_partial_zero_keeps_block_with_other_data(self):
        v = self.make_volume(size=64, block_size=16)
        v.write(0, b"x" * 32)  # 块0、块1 全满
        v.zero_range(5, 10)  # [5,15) 只清块0 中部
        self.assertEqual(v.read(0, 32), b"x" * 5 + b"\x00" * 10 + b"x" * 17)
        # 块0 仍有非零数据 -> 文件保留；块1 保留
        self.assertEqual(v.allocated_block_ids(), [0, 1])

    def test_zero_whole_block_punches_hole(self):
        v = self.make_volume(size=64, block_size=16)
        v.write(16, b"y")  # 块1 只有 1 字节
        self.assertEqual(v.allocated_block_ids(), [1])
        v.zero_range(16, 1)
        self.assertEqual(v.allocated_block_ids(), [])  # 块1 被打孔
        self.assertFalse(
            (self.vol_dir / "blocks" / BlockStore.block_filename(1)).exists()
        )
        self.assertEqual(v.read(16, 1), b"\x00")  # 读空洞仍为零

    def test_zero_span_clears_multiple_blocks_and_punches(self):
        v = self.make_volume(size=64, block_size=16)
        v.write(0, b"a" * 64)
        v.zero_range(0, 64)
        self.assertEqual(v.read_all(), b"\x00" * 64)
        self.assertEqual(v.allocated_block_ids(), [])
        # Z 变更仍然记录（复制正确性的关键）
        ops = [(c.op, c.offset, c.length) for c in v.journal.records]
        self.assertIn(("Z", 0, 64), ops)

    def test_zero_then_write_and_read(self):
        v = self.make_volume()
        v.write(10, b"hello world")
        v.zero_range(10, 5)  # 清掉 "hello"
        self.assertEqual(v.read(10, 11), b"\x00" * 5 + b" world")
        v.write(10, b"HELLO")
        self.assertEqual(v.read(10, 11), b"HELLO world")


class TestPersistence(VolumeTestBase):
    def test_reopen_recovers_blocks_and_journal_seq(self):
        v = self.make_volume(size=256, block_size=32)
        v.write(0, b"persist-me")
        v.write(33, b"across-block")  # 跨块? 33 在块1 [32,64)
        v.zero_range(0, 4)
        head_before = v.journal.head_seq()
        self.assertEqual(head_before, 3)

        v2 = SparseVolume.open(self.vol_dir)
        self.assertEqual(v2.size, 256)
        self.assertEqual(v2.block_size, 32)
        # [0,4) 已归零；[4,10) 是 "ist-me"；[10,11) 从未写过，仍是空洞零
        self.assertEqual(v2.read(0, 11), b"\x00\x00\x00\x00" + b"ist-me" + b"\x00")
        self.assertEqual(v2.read(33, 12), b"across-block")
        self.assertEqual(v2.journal.head_seq(), 3)

        # 重开后继续写，序号单调接续
        ch = v2.write(200, b"new")
        self.assertEqual(ch.seq, 4)
        self.assertEqual(SparseVolume.open(self.vol_dir).read(200, 3), b"new")

    def test_meta_file_and_journal_on_disk(self):
        v = self.make_volume()
        self.assertTrue((self.vol_dir / "meta.json").exists())
        self.assertTrue((self.vol_dir / "journal.jsonl").exists())
        with self.assertRaises(FileExistsError):
            SparseVolume.create(self.vol_dir, 128, 16)


class TestRandomOverlapModel(VolumeTestBase):
    def test_random_overlapping_write_zero_vs_model(self):
        rng = random.Random(20261207)
        size, bs = 512, 32
        v = self.make_volume(size=size, block_size=bs)
        model = bytearray(size)

        def random_range():
            # 一半概率把端点钉在块边界附近，专门制造跨界与接缝
            if rng.random() < 0.6:
                bid = rng.randrange(size // bs)
                off = bid * bs + rng.choice([0, 1, bs - 2, bs - 1])
            else:
                off = rng.randrange(size)
            length = rng.randint(1, 24)
            if off + length > size:
                length = size - off
            return off, length

        for step in range(400):
            off, length = random_range()
            if rng.random() < 0.65:
                data = bytes(rng.randrange(256) for _ in range(length))
                v.write(off, data)
                model[off : off + length] = data
            else:
                v.zero_range(off, length)
                model[off : off + length] = b"\x00" * length
            if step % 25 == 0 or step > 390:
                self.assertEqual(
                    v.read_all(), bytes(model), f"step {step} 后与模型不一致"
                )
        self.assertEqual(v.read_all(), bytes(model))
        # 校验和与整卷导出
        self.assertEqual(v.sha256(), __import__("hashlib").sha256(bytes(model)).hexdigest())


if __name__ == "__main__":
    unittest.main(verbosity=2)
