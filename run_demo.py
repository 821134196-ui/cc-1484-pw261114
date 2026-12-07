#!/usr/bin/env python3
"""稀疏卷后端演示入口。

用法:
    python run_demo.py [工作目录]

默认工作目录为脚本同级的 ``demo-run/``（每次运行会清空重建），
里面可以检查落盘的块文件、journal、游标 JSON 与导出的原始镜像。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from sparsevol.demo import main  # noqa: E402

if __name__ == "__main__":
    default_workdir = Path(__file__).resolve().parent / "demo-run"
    args = sys.argv[1:]
    if not args:
        args = [str(default_workdir)]
    raise SystemExit(main(args))
