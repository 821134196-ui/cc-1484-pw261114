"""区间合并 / 裁剪 / 块展开的单元测试。"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sparsevol.intervals import (  # noqa: E402
    Interval,
    align_to_blocks,
    block_ids_for,
    clip_range,
    merge_intervals,
)


class TestIntervals(unittest.TestCase):
    def test_merge_overlapping_and_adjacent(self):
        merged = merge_intervals([(0, 10), (8, 20), (30, 40), (40, 50), (60, 60)])
        self.assertEqual(merged, [Interval(0, 20), Interval(30, 50)])

    def test_merge_unsorted_and_nested(self):
        merged = merge_intervals(
            [Interval(100, 110), Interval(0, 5), Interval(2, 50), Interval(55, 60)]
        )
        self.assertEqual(merged, [Interval(0, 50), Interval(55, 60), Interval(100, 110)])

    def test_merge_empty(self):
        self.assertEqual(merge_intervals([]), [])
        self.assertEqual(merge_intervals([(1, 1), (2, 2)]), [])

    def test_interval_validation(self):
        with self.assertRaises(ValueError):
            Interval(-1, 2)
        with self.assertRaises(ValueError):
            Interval(5, 4)
        self.assertEqual(len(Interval(3, 9)), 6)
        self.assertTrue(Interval(0, 10).contains(9))
        self.assertFalse(Interval(0, 10).contains(10))
        self.assertTrue(Interval(0, 10).overlaps(Interval(9, 20)))
        self.assertFalse(Interval(0, 10).overlaps(Interval(10, 20)))  # 端点相接

    def test_clip_range_bounds(self):
        self.assertEqual(clip_range(0, 10, 100), Interval(0, 10))
        with self.assertRaises(ValueError):
            clip_range(90, 20, 100)  # 越界 10 字节
        with self.assertRaises(ValueError):
            clip_range(-1, 1, 100)

    def test_block_ids_expansion(self):
        bs = 16
        # [0,1) -> 块0；[15,17) 跨块0/1；[32,33) -> 块2
        ids = block_ids_for([Interval(0, 1), Interval(15, 17), Interval(32, 33)], bs)
        self.assertEqual(ids, [0, 1, 2])
        # 半开右端点恰好落在块边界：[16,32) 只触块1
        self.assertEqual(block_ids_for([Interval(16, 32)], bs), [1])
        self.assertEqual(block_ids_for([Interval(15, 16)], bs), [0])

    def test_align_to_blocks(self):
        self.assertEqual(align_to_blocks(Interval(5, 20), 16, 128), Interval(0, 32))
        # 卷末尾短块：size=40, bs=16，最后块只到 40
        self.assertEqual(align_to_blocks(Interval(30, 39), 16, 40), Interval(16, 40))


if __name__ == "__main__":
    unittest.main(verbosity=2)
