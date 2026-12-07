"""运行完整 demo 场景（临时目录），断言所有关键数字与一致性结论。"""

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sparsevol.demo import run_demo  # noqa: E402


class TestDemoEndToEnd(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="sv-demo-"))
        self.work = self.tmp / "demo-run"

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_full_demo_pipeline(self):
        result = run_demo(self.work, log=lambda *_args, **_kw: None)

        # 所有 cmp 镜像对逐字节一致
        self.assertTrue(result.all_verified)
        self.assertTrue(all(result.cmp_results.values()))
        self.assertEqual(set(result.cmp_results), {
            "main-final-vs-ranges",
            "main-final-vs-blocks",
            "resume-ranges",
            "resume-blocks",
        })

        # 主场景首次全量字节量
        self.assertEqual(result.full_ranges.units_total, 4)
        self.assertEqual(result.full_ranges.payload_bytes, 133)
        self.assertEqual(result.full_blocks.units_total, 3)
        self.assertEqual(result.full_blocks.payload_bytes, 1536)

        # 归零增量字节量（核心：Z 记录驱动）
        self.assertEqual(result.incr_ranges.payload_bytes, 47)
        self.assertEqual(result.incr_blocks.payload_bytes, 1024)
        self.assertTrue(result.idle_ranges.idle)

        # 错误反例恰好漏掉两处归零
        self.assertEqual(result.naive_mismatch_runs, [(12, 28), (2055, 2056)])
        self.assertEqual(result.naive_mismatch_bytes, 17)

        # 中断续传：第一段 4 单元 / 续传 8 单元，合计 12 区间 64 净荷字节
        self.assertEqual(result.resume_r1_attempt1.units_sent, 4)
        self.assertTrue(result.resume_r1_attempt1.interrupted)
        self.assertTrue(result.resume_r1_resume.resumed)
        self.assertEqual(result.resume_r1_resume.units_sent, 8)
        agg_r = (
            result.resume_r1_attempt1.payload_bytes
            + result.resume_r1_resume.payload_bytes
        )
        self.assertEqual(agg_r, 64)

        # blocks 续传：3 + 8 = 11 块 * 128 = 1408
        self.assertEqual(result.resume_b1_attempt1.units_sent, 3)
        self.assertEqual(result.resume_b1_resume.units_sent, 8)
        agg_b = (
            result.resume_b1_attempt1.payload_bytes
            + result.resume_b1_resume.payload_bytes
        )
        self.assertEqual(agg_b, 1408)

        # 落盘产物齐备
        self.assertTrue((self.work / "volume-src" / "meta.json").exists())
        self.assertTrue((self.work / "volume-src" / "journal.jsonl").exists())
        self.assertTrue((self.work / "cursors" / "main-ranges.json").exists())
        self.assertTrue((self.work / "cursors" / "resume-ranges.json").exists())
        self.assertTrue((self.work / "images" / "src-final.img").exists())
        self.assertGreater(len(list((self.work / "volume-src" / "blocks").glob("*.blk"))), 0)

        # SHA-256 配对一致
        sha = result.sha256
        self.assertEqual(sha["src_final"], sha["dst_ranges_after_incr"])
        self.assertEqual(sha["src_final"], sha["dst_blocks_after_incr"])
        self.assertEqual(sha["resume_src"], sha["resume_dst_ranges"])
        self.assertEqual(sha["resume_src"], sha["resume_dst_blocks"])

    def test_demo_is_re_runnable_in_fresh_dir(self):
        work = self.tmp / "rerun"
        run_demo(work, log=lambda *_a, **_k: None)
        self.assertTrue((work / "images" / "src-final.img").exists())
        # 再次运行（清理重建）不应报错
        run_demo(work, log=lambda *_a, **_k: None)
        self.assertTrue((work / "images" / "src-final.img").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
