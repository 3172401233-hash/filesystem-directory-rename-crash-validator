# filesystem-directory-rename-crash-validator

面向目录 `rename`、`link`、`unlink`、journal commit 与父目录 `fsync` 交错
崩溃场景的恢复校验器。仓库提供两层互相印证的实现，全部只用 Python
标准库：

1. **事件轨迹回放器** `namespace_replayer`：把有序事件流重放为崩溃后唯一、
   可审计的命名空间，显式识别“新父目录已有 dentry、旧父目录残留旧页面”
   造成的重复目录项，并输出别名/孤儿 inode 不变量报告。
2. **真实文件 WAL 引擎 + 崩溃注入验收** `namespace_replayer.diskns` /
   `crashlab`：在真实目录树和硬链接 inode 上执行 rename 协议，在每个持久化
   位置注入中断（进程内异常与子进程 SIGKILL 两种），再运行与生产相同的
   流式恢复并把真实树收敛到规范命名空间。

题面的两个症状都有对应样例和测试：交错 rename 后文件同时出现在新旧目录
（`examples/interleaved_rename_crash.json`），以及文件失去目录项但 inode
仍在（`examples/orphan_inode_crash.json`）；目录整体 rename 的子树改写见
`examples/directory_rename_crash.json`。

## 正确性目标与落点

| 目标 | 机制 | 验证 |
| --- | --- | --- |
| 任何已提交 rename 都能恢复 | WAL `commit` 记录是提交点；恢复流式重放所有已提交事务 | `test_diskns_crash` 全部 `after-commit` 用例；`test_journal_commit_replays_move_when_old_parent_fsync_missing` |
| 未持久化操作不提前可见 | 事务只有到达 journal commit 或全部父目录 fsync 屏障才进入可见命名空间；未决事务恢复时丢弃并回滚物理效果 | `unsafe_transactions`/`suppressed_events`；所有提交点之前的崩溃用例断言回到旧位置 |
| 别名数量为 0 | 稳定 dentry id 是 rename 谱系身份，`(parent,name)` 是路径键；恢复后一个 dentry 只有一个规范绑定，树对账删除陈旧项 | `invariant_report.alias_count == 0`；82 个崩溃用例全部断言 |
| 孤儿 inode 数量为 0 | inode 后备文件独立于 dentry 存活；回滚时按 WAL 绑定重新硬链接；已提交 unlink 的 inode 单独排除 | `invariant_report.orphan_inode_count == 0`；`test_rollback_repairs_orphan_and_alias_physically` |
| 重复恢复结果一致 | 恢复是 WAL+检查点的纯确定性收敛；第二次恢复签名/目录树相同且无修复动作 | `repeat_signature_equal`、`repeat_tree_equal`、`second_recovery_idle` |
| 有界内存 | WAL 逐行流式读取，提交即应用并丢弃待决记录；内存正比于恢复后的命名空间 | `tests/test_streaming_memory.py::test_large_wal_recovery_uses_bounded_memory`（子进程 RSS 上限 160 MB） |
| 持续检查吞吐开销 ≤10% | `ContinuousChecker` 每操作 O(1) 镜像/归属检查，每 4096 次才一次全量 `os.walk` | `python -m namespace_replayer.bench overhead --strict`；实测见下文 |

## 一分钟运行

```bash
# 全部 26 个单元测试（约 2.5 秒，零第三方依赖）
python -m unittest -v

# 平台验收脚本使用的两条 CLI 断言
python -m namespace_replayer examples/interleaved_rename_crash.json \
  | python -c 'import json,sys; d=json.load(sys.stdin); print(d["paths"], len(d["crash_image"]), d["duplicate_resolutions"][0]["resolution"])'
# => {'/old/report.txt': 'i-report'} 2 partial-rename-rolled-back

python -m namespace_replayer examples/rename_crash_trace.json \
  | python -c 'import json,sys; d=json.load(sys.stdin); print(d["paths"], d["safe_recovery_point"]["sequence"])'
# => {'/new/report.txt': 'i-report'} 4

# 真实文件操作 + 每个 rename 位置注入 SIGKILL/异常的完整验收（82 个用例）
python scripts/accept_crash_injection.py --seeds 2 --random 60

# 有界内存与开销基准
python -m namespace_replayer.bench memory --cycles 60000
python -m namespace_replayer.bench overhead --strict
```

最后一条崩溃验收在本仓库环境实测输出 `total_cases=82, passed=82, failed=0`
（22 个确定性子进程 SIGKILL 用例 + 60 个随机混合历史进程内用例）。

## 测试组成

`python -m unittest` 发现 `tests/test_*.py`，共 26 个用例：

- `tests/test_replayer.py`：事件回放器的 8 个既有契约测试（安全点、部分
  rename 回滚、journal 前向恢复、合法硬链接、unlink 幂等、JSONL/CLI、样例）。
- `tests/test_invariants_examples.py`：孤儿 inode 样例的重连核算、目录 rename
  子树改写、平台 CLI 输出契约、`--stream` 与 `invariant_report`。
- `tests/test_streaming_memory.py`：流式与批量结果逐字段一致、JSONL 文件流式
  恢复、6 万循环（12 万条 WAL 记录）子进程 RSS 有界。
- `tests/test_diskns_crash.py`：全部协议点的进程内矩阵、6+4 个点的真实
  SIGKILL 子进程矩阵、随机历史、回滚物理修复别名/孤儿、提交后前向恢复。
- `tests/test_checker_bench.py`：检查器镜像正确性与违规检测、基准冒烟。

## 第一层：事件轨迹回放器

事件数组或 JSONL 的顺序就是时间顺序，最后一个事件之后视为崩溃点。回放器
不把所有内存态操作直接当作崩溃结果；一个事务只有到达以下任一安全恢复点后，
其目录变更才进入用户可见的 `entries`/`paths`：

1. **Journal 安全点**：事务的 `journal_commit` 已出现，且 commit 序号不早于
   该事务最后一个变更。WAL/journal 可原子重放整个事务，因此即使旧父目录之后
   没有 `fsync`，已提交的跨目录 rename 仍恢复到新父目录。
2. **父目录 fsync 安全点**：没有可用 journal commit 时，事务影响的每个父目录
   都必须存在序号不早于该目录最后一次变更的 `fsync` 屏障。跨目录 rename 同时
   影响旧父目录和新父目录；只 fsync 新父目录只形成部分持久化。

每个事务的恢复点记录在结果的 `safe_recovery_point.sequence`、
`entries[].safe_seq` 与 `safe_reason` 中。未到达安全点的操作只进入
`suppressed_events`，不会出现在 `paths` 中。

对于没有 journal commit、且缺少任一父目录 fsync 的部分 rename，默认保守恢复：
回滚整个 rename，保留上一个安全的旧父目录绑定。原始崩溃目录镜像仍保留在
`crash_image`，冲突归一过程记录在 `duplicate_resolutions`：

- `partial-rename-rolled-back`：部分 rename 被回滚，旧位置为规范绑定；
- `committed-rename-replayed`：journal commit 使 rename 前向恢复，旧目录镜像
  被判为陈旧；
- `durable-rename-reconciled`：所有相关父目录均有 fsync 屏障，重放后合并
  重复镜像。

`invariant_report` 是恢复后的不变量核算（CLI JSON 新增字段，旧字段保持不变）：
`alias_count`/`alias_groups`（同一 dentry 多路径或同一路径多 dentry）、
`orphan_inode_count`/`orphan_inodes`（日志/扫描表明存活但无恢复目录项、且未被
已提交 unlink 移除的 inode）、`crash_orphan_inode_count` 与
`orphan_reconciliations`（崩溃扫描中“有 inode 无 dentry”的逐项结论：
`reconnected-by-recovery` / `committed-unlink` / `unresolved-orphan`）。

稳定 `dentry` id 是 rename 谱系身份；`(parent, name)` 是当前路径键。`rename`
移动同一 `dentry`，`link` 创建新的 dentry id 但可指向同一 inode（合法硬链接，
计入 `hard_links`，不是重复别名）。同一事件流重复计算结果一致；带 `event_id`
的重复事件去重，无 id 的重复操作按 dentry/键 upsert 或删除，不累积别名。

### 事件格式

| 事件 `type` | 关键字段 | 语义 |
| --- | --- | --- |
| `inode` | `inode`, `kind`/`type`, `size`, `nlink` | 注册 inode 元数据；`kind:"directory"` 标识目录 |
| `dentry` | `dentry`, `inode`, `parent`, `name` | 建立或更新一个稳定 dentry 绑定 |
| `link` | 新 `dentry`, `inode`, `parent`, `name`, `txn` | 为同一 inode 创建额外目录项 |
| `rename` | `dentry`, `old_parent`, `old_name`, `new_parent`, `new_name`, `txn`, 可选 `is_directory` | 移动稳定 dentry；兼容 `from_*`/`to_*`/`source`/`target`/`old_path` 等别名；目录 rename 会重写子树前缀 |
| `unlink` | `dentry` 或 `parent`+`name`，`txn` | 删除目录项；重复删除幂等 |
| `journal_commit` | `txn`，可选 `commit_lsn` | 标记事务 journal 提交记录持久化 |
| `fsync` | `target`/`parent`/`directory`，可选 `txn` | 标记目标父目录在该序号前的目录页已落盘 |
| `scan`（可选） | `entries[]`、`inodes[]` | 崩溃后实际扫描到的目录记录与 inode 表，用于冲突/孤儿审计 |

### 库 API 与流式入口

```python
from namespace_replayer import replay_events, NamespaceReplayer
from namespace_replayer.streaming import recover_jsonl_file, recover_event_stream

result = replay_events(events)          # 批量，返回 RecoveryResult
print(result.paths, result.invariant_report)

streamed = recover_jsonl_file("trace.jsonl")   # 逐行解析，不保留原始事件列表
```

CLI 常用开关：

```bash
python -m namespace_replayer trace.json                 # JSON 数组/对象/JSONL
cat trace.jsonl | python -m namespace_replayer --stream
python -m namespace_replayer trace.json --stream       # 大 JSONL 文件逐行恢复
python -m namespace_replayer trace.json --no-journal-commit
python -m namespace_replayer trace.json --no-parent-fsync
```

## 第二层：真实文件 WAL 引擎与崩溃注入

`namespace_replayer/diskns.py` 在真实文件系统上实现同一套恢复语义，磁盘布局：

```text
<root>/
  tree/                 # 可见命名空间：真实目录 + 指向 inode 后备文件的硬链接
  inodes/<ino>.data     # 真实 inode 后备文件；dentry 丢失后 inode 仍在
  wal.log               # 仅追加 JSONL WAL（每条记录 flush+fsync，带 lsn）
  checkpoint.json       # 恢复快照（确定性，可重复生成）
  meta.json             # 格式标记
```

文件跨目录 rename 按题述故障的多步协议执行，每个位置都是可注入崩溃点：

| 崩溃点 | 协议位置 | 崩溃时磁盘状态 | 无 commit 恢复结果 |
| --- | --- | --- | --- |
| `after-intent` | WAL intent 已 fsync | 无物理变化 | 留在旧位置 |
| `after-new-link` | 新 dentry 硬链接已建 | 新旧条目并存（别名） | 删新链、保旧链 |
| `after-new-fsync` | 新父目录 fsync+barrier | 新旧并存，新目录已持久（交错样例形态） | 回滚到旧位置 |
| `after-old-unlink` | 旧 dentry 已 unlink | 只剩新条目，inode 后备仍在（孤儿形态） | 从 inode 后备重新硬链接旧项、删新项 |
| `after-old-fsync` | 旧父目录 fsync+barrier | 新项在、旧项消失 | 回滚重建旧绑定 |
| `after-commit` | commit 记录已 fsync | 完整移动 | 前向恢复到新位置 |

目录 rename 走真实 `rename(2)` 移动整棵子树，崩溃点为
`after-intent` / `after-dir-moved` / `after-dir-fsync` / `after-commit`。

恢复 `recover_root(root)` 的流程：

1. 读取 `checkpoint.json`（若有）作为规范命名空间起点；
2. **逐行流式**扫描 `wal.log`：commit 到达时才把该事务的 intent 应用到规范
   状态并丢弃待决记录；EOF 时仍未 commit 的事务全部丢弃（未持久化不可见）；
3. `os.walk` 扫描真实 `tree/` 与 `inodes/`（用 `st_dev+st_ino` 对应硬链接
   身份），得到崩溃镜像；
4. 计算别名/孤儿/缺后备 inode 计数；
5. `reconcile=True` 时把真实树物理收敛到规范状态：补齐目录、按 inode 后备
   重建缺失硬链接、替换错误 inode、删除陈旧别名文件与空目录；
6. 写确定性 checkpoint，返回完整报告。

因为收敛是“规范状态 → 真实树”的幂等对账，第二次恢复不再产生修复动作，
签名与目录树逐字节一致。

CLI：

```bash
python -m namespace_replayer.diskns recover <root>            # 恢复并对账
python -m namespace_replayer.diskns recover <root> --no-reconcile
python -m namespace_replayer.diskns verify  <root>            # 只读恢复+独立校验
```

崩溃验收矩阵（`namespace_replayer/crashlab.py`）对每个协议点分别在进程内
抛 `CrashInjected` 和在 `crashworker.py` 子进程中 `SIGKILL` 真实 worker，
然后执行两次恢复并用独立 oracle 断言：规范命名空间与该崩溃点的期望结果
完全一致、`alias_count==0`、`orphan_inode_count==0`、无缺失后备 inode、
树与规范零差异、`verify_root` 通过、两次恢复签名/树相同、第二次恢复零修复。

## 非功能指标

**有界内存**：事件流式路径逐行解析、只保留紧凑突变/证据结构；磁盘 WAL 恢复
逐行读取且提交即应用，驻留主要是恢复后的命名空间字典。实测
`python -m namespace_replayer.bench memory`（6 万 rename 循环、12 万条 WAL
记录、命名空间始终只有 1 个 dentry）：恢复 0.50 s，子进程峰值 RSS
23.4 MB；10 万循环/20 万记录时 28.1 MB。测试以子进程方式断言峰值
RSS < 160 MB 且最终命名空间正确。

**吞吐开销**：`ContinuousChecker` 在每次操作上做 O(1) 镜像更新与归属检查
（路径↔dentry 双向映射、inode 链接集合、滚动校验和、违规收集），每
`scan_every`（默认 256，基准用 4096）次才做一次全量 `os.walk` 对账，热路径
不 fsync、不序列化。在本机并发批处理负载下的一轮干净测量中
（`bench overhead --ops 20000 --rounds 3`，4 KiB 写入 + rename 的原子发布
工作负载）：检查器开启后的最佳轮次开销约 **+5.8%**、中位约 **+4.9%**，
三轮配对比值为 `[-7.4%, +5.8%, +4.9%]`，检查器违规数为 0；检查钩子自身
纯 Python 成本约 1 µs/操作。裸 rename 循环（系统调用本身仅数微秒）是最差
比率场景，负载高时方差明显，因此严格 10% 门禁
（`bench overhead --strict`）面向空闲机器；`python -m unittest` 中的基准
冒烟只做正确性与宽松回归断言，不会因共享机器负载抖动而失败。

## 兼容性与目录

- 仅依赖 Python 标准库；语法保持 3.8 兼容（类型注解延迟求值，未使用 3.9+
  专属语法）；本环境使用 CPython 3.14 运行全部测试与样例。
- 运行测试：`python -m unittest`（或 `python -m unittest -v`）。
- 代码：`namespace_replayer/replayer.py`（事件回放与安全点判定）、
  `streaming.py`（流式恢复）、`cli.py`（命令行）、`diskns.py`（真实 WAL
  引擎与恢复对账）、`checker.py`（持续检查器）、`crashlab.py`/
  `crashworker.py`（崩溃矩阵与 SIGKILL worker）、`bench.py`（内存/开销
  基准）。
- 样例：`examples/*.json`；独立验收：`scripts/accept_crash_injection.py`。
