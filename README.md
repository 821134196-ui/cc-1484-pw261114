# 小型稀疏卷后端（Sparse Volume Backend）

一个纯 Python 标准库实现的小型稀疏卷后端，覆盖题目要求的完整闭环：

- 客户可写入**任意小范围**（任意偏移、任意长度、可跨块、可重叠）；
- 支持**读空洞**（未落盘块读作零）与**显式归零**（`zero_range`，整块全零时打孔删块）；
- 增量副本以**变更日志 + 合并脏区间**为依据：**“过去存在数据、现在已归零”的范围一定会被复制**，不会被当成无变化；
- 实现了**范围合并**、**块原子落盘**和**持久化复制游标**；
- 复制支持**中断后接着传**（逐单元持久化进度，新实例从断点续传，重放幂等）；
- 同时给出**按固定块（blocks）**与**按脏区间（ranges）**两种策略的字节计量；
- 端到端验证目的端恢复出 **SHA-256 一致、`cmp` 逐字节一致**的卷。

无第三方依赖，Python ≥ 3.11（3.10 亦可）。

## 快速开始

```bash
# 运行完整端到端演示（产物在 ./demo-run/，可检查块文件 / journal / 游标 / 镜像）
python3 run_demo.py
# 或指定工作目录
python3 run_demo.py /tmp/my-demo
# 或作为模块运行
python3 -m sparsevol.demo ./demo-run

# 运行全部 30 个单元 / 端到端测试
python3 -m unittest discover -s tests -v
```

演示会真实地：执行 7+3 步重叠写/归零并用内存影子模型逐字节校验；
合并区间、展开块号；用两种策略各复制一份；用一个“只记录写、忽略归零”的
错误实现做对照（它恰好漏掉 `[12,28)` 与 `[2055,2056)` 共 17 字节）；
在第 5 / 4 帧注入中断、重启复制器续传；最后用 `cmp` 比对导出的原始镜像。

## 代码结构

```
sparsevol/
  intervals.py   # 半开区间 [start,end)：合并（重叠/相接）、裁剪、块号展开、块对齐
  blockstore.py  # 块落盘：blocks/<bid:012d>.blk，临时文件+fsync+原子 rename
  journal.py     # 只追加变更日志 journal.jsonl：每条 W/Z 带单调 seq，fsync
  volume.py      # SparseVolume：write / zero_range / read / read_block / 校验 / 导出
  plan.py        # 复制计划 build_plan()：ranges（合并脏区间）与 blocks（脏块去重）
  frames.py      # 二进制帧（魔数/类型/标识/长度/CRC32）与帧大小计量（帧头 27 B）
  replicate.py   # Cursor（原子 JSON）、Replicator、Local/Metered/Faulty Link、SyncReport
  demo.py        # 可运行的端到端场景 run_demo(workdir)
tests/           # 30 个 unittest：区间、卷语义、随机重叠模型、计量、归零、续传、e2e
run_demo.py      # 演示入口
```

## 核心设计

### 1. 归零是变更，不是“没有数据”

每个写 / 归零操作都先在 `journal.jsonl` 追加一条带单调序号的记录：

```jsonl
{"seq":7,"op":"Z","offset":0,"length":12}
{"seq":8,"op":"W","offset":300,"length":30}
{"seq":9,"op":"Z","offset":12,"length":16}
{"seq":10,"op":"Z","offset":2055,"length":1}
```

复制游标 `acked_seq` 表示“seq ≤ acked_seq 的变更已在目的端生效”。
增量计划取 `(acked_seq, head_seq]` 的**全部 W/Z 区间**做合并：

- `ranges`：合并后的每个互不相交区间一个单元，载荷是源端**当前字节**
  —— 归零区间读到的就是全零，载荷自然把零传过去；
- `blocks`：把区间展开到块号去重，每个脏块一个单元，载荷是块当前完整内容
  —— 即使归零导致块文件被打孔删除，`read_block()` 也返回全零块，
  目的端用全零块覆盖，旧数据不会残留。

反例对照（演示场景 4 与 `tests/test_replication.py` 中的
`NaiveWriteOnlyReplicator`）只收集 `W` 记录，于是第二次增量后
目的端在 `[12,28)` 残留 `B`、在偏移 2055 残留 `X`，与源出现 17 字节差异；
本后端的两种正确策略都恢复出一致镜像。

### 2. 范围合并与边界

区间一律半开 `[start, end)`（与 Python 切片一致）。`merge_intervals`
对重叠和首尾相接的区间求并集；`block_ids_for` 用
`start // block_size` 与 `(end - 1) // block_size` 展开，避免右端点
恰好落在块边界时多算一个块。测试用 16/32/64/128/512 等小块和 400 步
随机重叠操作（端点概率性钉在块缝）对照内存 `bytearray` 模型。

### 3. 块落盘

- 每个块一个文件 `blocks/000000000004.blk`，写块走
  `mkstemp → write → flush → fsync → os.replace`，并 fsync 目录；
  中断 / 崩溃不会留下半个块或替换出半成品。
- 块文件不存在 = 全零空洞。`zero_range` 后若块内 `any(buf)` 为假则
  `unlink` 打孔，实际占盘缩小（演示主卷归零后占盘从 3 块 / 1536 B
  降为 2 块 / 1024 B）。
- `meta.json` 记录 `size` 与 `block_size`，`SparseVolume.open()` 可
  跨进程恢复卷、块存储与日志序号。

### 4. 复制游标与断点续传

游标文件 `cursors/<name>.json`（原子替换）：

```json
{
  "version": 1,
  "acked_seq": 10,
  "pending": {
    "mode": "ranges",
    "head_seq": 10,
    "units": [{"kind": "range", "off": 12, "length": 16}, ...],
    "next_index": 2
  }
}
```

状态机：

1. 无 `pending` 且 `head_seq > acked_seq`：构建计划，把计划描述与
   `next_index=0` 先落盘；
2. 逐单元 `发送 → 目的端应用 → 累计计量 → next_index+1 并原子落盘`；
3. 全部完成后 `acked_seq = head_seq`、`pending = null`；
4. 中断后用**同一游标路径**新建 `Replicator` 再次 `sync(mode)`：
   若存在同模式 `pending`，直接从 `next_index` 续传，已完成单元不重发；
5. 若故障发生在“目的端已应用、游标尚未推进”的窗口，恢复会重发该单元；
   range 按偏移覆盖写、block 整块覆盖，均为幂等操作，重放结果不变
   （有专门测试 `test_crash_after_apply_resends_idempotently`）。

### 5. 帧与字节计量

每帧 = 27 字节固定帧头（`magic 6s + kind B + ident Q + length Q + crc32 I`）
+ 载荷。`SyncReport` 分别统计 `payload_bytes`（净荷）、
`header_bytes`（帧头）、`wire_bytes`（线上合计）与单元数；
`MeteredLink` 独立累计实际成功投递的字节，可与报告互相印证。

## API 速览

```python
from sparsevol import (
    SparseVolume, Replicator, Cursor,
    LocalLink, MeteredLink, FaultyLink, TransferInterrupted,
)

src = SparseVolume.create("/data/src", size=8192, block_size=512)
src.write(0, b"hello")                 # 任意小范围 / 跨块 / 重叠
src.write(8, b"BBBBBBBBBBBBBBBBBBBB")
src.zero_range(0, 12)                   # 显式归零（整块空则打孔）
assert src.read(0, 28) == src.read_all()[:28]

dst = SparseVolume.create("/data/dst", size=8192, block_size=512)

# 两种策略任选；游标持久化在 cursor.json
rep = Replicator(src, dst, "/state/cursor.json")
report = rep.sync("ranges")             # 或 rep.sync("blocks")
print(report.summary_line())            # 单元数 / 净荷 / 帧头 / 线上字节

assert dst.read_all() == src.read_all()
assert dst.sha256() == src.sha256()

# 模拟中断并续传
link = FaultyLink(MeteredLink(LocalLink(dst)), fail_on_call=5)
try:
    Replicator(src, dst, "/state/cursor.json", link=link).sync("ranges")
except TransferInterrupted:
    pass
# —— 进程重启：重新 open 卷、用同一游标路径构造新复制器 ——
src2 = SparseVolume.open("/data/src")
dst2 = SparseVolume.open("/data/dst")
report2 = Replicator(src2, dst2, "/state/cursor.json").sync("ranges")
```

## 实测字节量（`python3 run_demo.py`，Python 3.11 / Linux）

主场景：卷 8192 B、块 512 B；7 个初始操作合并出 **4 个脏区间**
（`[0,28)`、`[100,164)`、`[500,540)`、`[2055,2056)`，净荷 133 B），
展开为 **3 个脏块** `{0,1,4}`（1536 B）。

| 阶段 / 策略 | 单元数 | 净荷字节 | 帧头字节 | 线上合计 |
|---|---:|---:|---:|---:|
| 首次全量 · 脏区间 ranges | 4 | **133** | 108 | 241 |
| 首次全量 · 固定块 blocks | 3 | **1536** | 81 | 1617 |
| 归零增量 · ranges（seq 8–10） | 3 | **47** | 81 | 128 |
| 归零增量 · blocks（块 {0,4}） | 2 | **1024** | 54 | 1078 |
| 错误 naive（只传 W，漏掉 Z） | 1 | 30 | — | — |

中断续传 workload：卷 4096 B、块 128 B；14 次操作合并为
**12 个脏区间（净荷 64 B）/ 11 个脏块（1408 B）**。

| 策略 | 首次尝试（中断点） | 续传 | 两次合计净荷 | 合计线上字节 |
|---|---|---|---:|---:|
| ranges（第 5 帧中断，前 4 单元已落游标） | 4 单元 / 23 B | 8 单元 / 41 B | **64 B**（12 帧） | 388 B |
| blocks（第 4 帧中断，前 3 块已落游标） | 3 块 / 384 B | 8 块 / 1024 B | **1408 B**（11 帧） | 1705 B |

两种策略续传完成后，目的端镜像与源端 SHA-256 完全相同，
`cmp` 对 `src-final.img` 与各目的镜像全部返回一致。

## 测试覆盖

`python3 -m unittest discover -s tests`（30 个测试，全部通过）：

- `test_intervals.py`：合并 / 相接 / 嵌套 / 空输入 / 越界 / 块展开 / 对齐；
- `test_volume.py`：跨块读写、重叠覆盖、边界越界、部分归零保块、
  整块归零打孔、重开恢复与序号接续、400 步随机重叠对照影子模型；
- `test_replication.py`：两种策略的**精确字节计量**、归零增量帧内容
  （零载荷 / 全零块）、naive 反例残留、ranges/blocks 中断续传
  （含新实例重开卷）、应用后中断的幂等重放、模式冲突、帧 CRC；
- `test_demo_e2e.py`：整个 demo 流水线在临时目录跑通并断言全部数字与
  `cmp` 结果，以及重复运行的可重入性。

## 范围与取舍

- 面向“小型后端”：journal 与计划在内存中全量持有 / 扫描，适合演示与
  小规模卷；超大卷可把日志换成段式 / 检查点并按游标截断。
- 复制为单连接、单游标、按单元确认的 at-least-once + 幂等接收；
  未实现多目的端 / 多游标并发与网络协议的完整握手（`Link` 接口可替换为
  真实 socket / RPC 实现，帧格式已自带魔数与 CRC）。
- 帧头按实际字段计 27 B；若用于真实网络，可再协商压缩 / 批量打包。
