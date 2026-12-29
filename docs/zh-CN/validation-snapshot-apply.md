# 验证报告（二）：SnapshotApply、NFSv3 PVC 与轻量 metrics（§15–§17）

[English](../validation-snapshot-apply.md) | **简体中文**

本页是验证报告的第二部分，章节编号沿用整份报告的编号。§1–§14 见 [`validation-report.md`](validation-report.md)；§18–§26 见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md)。共同限制见 [`validation-report.md`](validation-report.md) 的「限制」。

## 15. 跨节点 k3s NFS golden case：DeltaStream 增量同步、受限本地存储与冷启动（2026-12-23）

原始数据：`drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`；验证脚本：`drivers/ts-sqlite/bench/deltastream-nfs-e2e.ts`（`npm run bench:nfs-e2e`）；实验清单：`examples/k8s/deltastream-golden-lab.yaml`。

环境：k3s v1.30.5；Ubuntu 24.04 控制面 `10.254.254.105` 上以特权 host-network 容器（`itsthenetwork/nfs-server-alpine`）运行 NFSv4.2 服务端并导出 `/`；CentOS Stream 9 worker `k3s-103`（`10.254.254.103`）挂载 PV；Pod 固定调度到 `k3s-103`（`node:24-bookworm`），`/pvc` 为 NFS 挂载，`/hot` 为 `emptyDir`。挂载行：`10.254.254.105:/ /pvc nfs4 rw,vers=4.2,rsize=1048576,wsize=1048576,hard,proto=tcp,timeo=600,retrans=2,clientaddr=10.254.254.103`；Node v24.24.0，SQLite 3.54.1。

负载：OpenClaw 形态 `sessions` + `messages`（240 会话；1400 条基线消息 × 2.6 KB；seed 库 5.9 MB），48 轮 × 2 波 × 8 并发 `turn` 事务 × 3 条消息 = 768 个 turn / 2304 条新消息，逻辑负载 1.244 MB；每轮等待 140 ms 对应 100 ms 定时窗口。Golden 配置：本地热库 WAL+NORMAL；组提交窗口 5 ms / maxBatch 64；delta flush 100 ms；max_delta_pages 256；max_delta_bytes 1 MiB；compact_delta_count 16；compact_delta_bytes 8 MiB；本地预算 10 MiB + `adaptive_batching=1`；读路径不再等待写组提交窗口/写事务。

| 指标（48 轮） | 全量快照 | Delta 固定策略（compact 16） | Delta golden（自适应，10 MiB） | Delta 不 compaction |
|---|---:|---:|---:|---:|
| 工作负载写入共享目录字节 | 309.51 MB | 10.40 MB | **10.58 MB** | 5.06 MB |
| 含基线导入的总持久字节 | 315.41 MB | 16.30 MB | 16.49 MB | 10.96 MB |
| 相对逻辑负载写放大 | 248.8× | 8.36× | **8.50×** | 4.07× |
| 每轮写阶段均值（2 波共 16 个 turn） | 11.30 ms | 11.42 ms | **8.14 ms** | 12.61 ms |
| 上传次数 / compaction 次数 | 49 次快照 / 0 | 49 / 3 | 50 / 3 | 58 / 0 |
| delta / compaction 上传字节 | — | 3.72 / 6.22 MB | 3.76 / 6.38 MB | 4.25 / 0 MB |
| 最终 delta 链 | — | 1 delta / 0.09 MB | 10 deltas / 0.85 MB | 58 deltas / 4.25 MB |
| 本地压力峰值（10.5 MiB 预算） | — | 0.845 | 0.858 | 0.858 |
| 背压 / 写错误 | — | 0 / 0 | 0 / 0 | 0 / 0 |
| 冷启动从 NFS 读取字节 | 7.0 MB（单文件拷贝） | 7.05 MB | 7.61 MB | 10.14 MB |
| 冷启动内部耗时 | 19.41 ms 拷贝 + 10.40 ms 打开/检查 | **66.94 ms** | 80.14 ms | 144.89 ms |
| 冷启动进程总耗时（含 Node 启动） | 162.11 ms | 247.84 ms | 259.72 ms | 321.24 ms |
| 工作负载历史查询 p50（recent / last-50） | 0.064 / 0.122 ms | 0.062 / 0.106 ms | **0.058 / 0.096 ms** | 0.070 / 0.123 ms |

- **同负载组提交对比（8 轮、128 个 turn 事务）**：逐提交 = 128 次上传 / 3.272 MB / 工作负载持久字节 15.23 MB / 写阶段均值 285.12 ms；组提交 + 100 ms 窗口 = 16 批/提交、8 次上传 / 0.537 MB / 0.60 MB / 11.4 ms。上传次数 **16×**、delta 字节 **6.1×**、持久字节 **25.4×**、写阶段耗时 **25×**；WAL 帧→页合并 1.57×（逐提交 1.0×）。
- **读路径发现与修复**：`GroupCommitDatabase.read()` 之前与写共用组提交队列（等待 `windowMs` 并包在 `BEGIN IMMEDIATE` 中）。5 ms 窗口下历史查询 p50 达 ~5.3 ms（本地热盘）；现改为无排队写时立即执行（仍严格排在已提交写之后），历史查询降至 **0.06–0.11 ms p50**（约 80×），且不再计入组提交统计；已在 `drivers/ts-sqlite/test/driver.test.ts` 增加回归测试。
- **Compaction 取舍**：48 轮不压缩持久写入少（5.06 MB），但冷启动要读 10.14 MB / 144.89 ms；每 16 个 delta 压缩将链限制在 1 个 delta，冷启动 7.05 MB / 66.94 ms，代价是 +5.3 MB compaction 写入。长期积累下 compaction 是冷启动有界的必要条件。
- **冷启动现实**：7 MB 级别时 DeltaStream 全量恢复（27 个分片文件 + 1 个 delta + 校验）内部耗时 66.94 ms，单快照文件拷贝仅 19.41 ms（约 3.4×），进程总耗时还包含 ~120 ms Node 启动。小库单文件拷贝更快，但全量快照 48 轮写入 309.5 MB，是 DeltaStream 的 **29×**。大库/长期运行的 golden 路径需要按需页/分片索引 VFS（`shardvfs`），重启只读 schema/索引/热页；参见 `docs/runtime-ops-and-index-layer.md`。

### 同一跨节点 NFS PVC 上原始 SQLite 操作延迟（p50 ms）

原版 `node:sqlite` `DatabaseSync` + OpenClaw schema；每个配置独立新连接；操作行基于已预热 SQLite 页缓存（未丢弃 OS/NFS client cache）。`quick_check`/`integrity_check` 为重新打开连接后执行。

| 操作 | NFS DELETE+FULL | NFS PERSIST+FULL | NFS PERSIST+FULL+EXCLUSIVE | NFS WAL+NORMAL（不安全参考） | 本地 WAL+NORMAL 参考 |
|---|---:|---:|---:|---:|---:|
| 单行插入（autocommit） | 1.584 | 1.720 | 7.936 | 0.509 | 0.018 |
| 批量 100 行 / 事务 | 2.856（34.5k 行/s） | 2.626（36.9k 行/s） | 2.081（48.8k 行/s） | 1.077（77.8k 行/s） | 0.499（177.6k 行/s） |
| 更新会话（autocommit） | 1.456 | 1.640 | 0.809 | 0.481 | 0.013 |
| OpenClaw turn 事务（3 插 + 1 更） | 1.786（534 tx/s） | 1.969（487 tx/s） | 1.047（748 tx/s） | 0.578（1,468 tx/s） | 0.038（23.4k tx/s） |
| 删除会话及消息事务 | 1.472 | 1.989 | 0.857 | 0.461 | 0.025 |
| 最近会话查询（warm） | 0.050 | 0.331 | 0.040 | 0.053 | 0.042 |
| 单会话最近 50 条消息（warm） | 0.103 | 0.373 | 0.090 | 0.107 | 0.094 |
| 新连接冷查询：最近会话 | 0.10 | 0.47 | 1.44 | 0.13 | 0.16 |
| 新连接冷查询：最近 50 条消息 | 0.18 | 0.59 | 0.23 | 0.21 | 0.30 |
| `quick_check` / `integrity_check` | 3.62 / 2.03 | 3.96 / 8.33 | 3.80 / 2.02 | 3.74 / 2.12 | 5.16 / 3.21 |

- PERSIST+FULL 未加 EXCLUSIVE 时读路径要探测 hot-journal，历史查询比 DELETE+FULL 慢 **3.6–6.6×**（0.331/0.373 ms vs 0.050/0.103 ms）；EXCLUSIVE 恢复读速度（~0.04/0.09 ms）。
- 原始 NFS 直连 OpenClaw turn 写比本地 WAL 慢约 **47×**（1.786 vs 0.038 ms）；本地热库 + 组提交 golden 路径把 8 个并发 turn 摊成一次 ~0.5 ms 批量提交。
- NFS WAL+NORMAL 仅作参考，共享/多写挂载不安全。

限制：负载为合成 OpenClaw 形态（未运行真实 OpenClaw 二进制）；原始冷查询未丢弃 OS/NFS 页缓存；单写者 Pod；未做 NFS 服务端重启/网络分区；10 MiB 本地预算在 full-restore 模式下只能触发 checkpoint/自适应批处理，库大于本地预算需要 C `shardvfs` 按需读；48 轮只是长期积累的有限代理。


### 15.1 写入放大缺陷来源与 Snapshot-apply 路径：增量页直接应用到 PVC 上的物化快照

§15 中仍存在 `compaction` 6.38 MB 的写放大，原因是吸收的 fork 实现把持久层做成“不可变 base shard + delta 链 + manifest JSON”，需要用 `compactDeltaChain` 控制链长，恢复时还要重组 shard；这不是增量提交流本身固有的。按你的设计，持久层应是在 PVC 上物化的 SQLite 快照文件，增量提交直接把页更新应用到该快照：

- 持久文件：`snapshot.db`（最新可用的 SQLite 快照）、`patches/patch-NNNNNNNN.dsp`（页镜像，`DSDELTA1` + CRC）、`state.json`（`seq`、`db_size`、`page_size`）；单写者，已应用 patch 会清理（保留最近 1 个）。
- 写路径：捕获本地 WAL 已提交帧 → 写 patch-ahead 日志到 PVC（fsync + rename）→ 按页偏移 `pwrite` 到 `snapshot.db` + `ftruncate`/`fsync` → 原子推进 `state.json`。若在写 patch 后、应用前崩溃，重启时按 `seq > state.seq` 幂等重放 patch 即可恢复。
- 冷启动：先重放未应用 patch，再把单个 `snapshot.db` 拷贝到 `/hot` 打开；没有 shard 重组、没有 compaction、没有 manifest 链。

同一 48 轮跨节点 NFS 负载（脚本新增 `snapshot_apply` 与 `snapshot_apply_crash` 场景）：

| 指标 | 全量快照 | Delta 分片 golden（compact 16） | **Snapshot-apply** | Snapshot-apply 崩溃变体 |
|---|---:|---:|---:|---:|
| 工作负载持久写入字节 | 309.51 MB | 10.58 MB | **7.33 MB** | 7.24 MB（最后一次应用延后） |
| 组成 | 49 个全量文件 | 3.76 MB delta + 6.38 MB compact + 元数据 | 3.663 MB journal + 3.658 MB apply + 5 KB state | 3.663 MB journal + 3.568 MB apply |
| 相对逻辑负载写放大 | 248.8× | 8.50× | **5.89×** | 5.82× |
| compaction / merge 重写 | 0 | 3 次，6.38 MB | **0** | **0** |
| 最终持久目录 | 2 个快照（约 14 MB） | 16.49 MB / 156 文件 | **7.07 MB / 3 文件** | 恢复前 7.14 MB / 4 文件 |
| 写阶段均值（16 turn） | 11.30 ms | 8.14 ms | 11.47 ms | 11.49 ms |
| patch / 页 / WAL 帧 | 49 次快照 | 50 / 917 / 1476 | 48 / 893 / 1476（合并 1.65×） | 48 / 893 / 1476 |
| 历史读取 p50（recent / last-50） | 0.064 / 0.122 ms | 0.058 / 0.096 ms | 0.080 / 0.121 ms | 0.076 / 0.130 ms |
| 冷启动内部耗时 | 29.88 ms | 80.14 ms | **28.48 ms**（拷贝 15.72 + 打开检查 10.90 + 恢复检查 1.45） | 31.82 ms（重放 1 patch / 22 页 / 90,112 B，耗时 7.63 ms） |
| 冷启动进程总耗时 | 162.11 ms | 259.72 ms | **166.61 ms** | 174.10 ms |
| 冷启动完整性 / 行数 | ok / 3704 | ok / 3704 | ok / 3704 | **ok / 3704**（待应用 patch 重放后） |

- 这条路径完全消除了合并/compaction 写放大，同时冷启动回到单快照拷贝速度（进程总耗时 166.61 ms，分片恢复为 259.72 ms），最终持久目录只有 3 个文件（分片方案 156 个）。
- 剩余写放大可解释且有界：patch-ahead 日志 + 应用页 ≈ 2× 变更页字节（3.663 + 3.658 MB），另加 SQLite 页/索引粒度本身的开销；没有周期全量快照，也没有 shard 重写。要把日志这一份也降到 1×，需要 NFS 上可保证多页应用原子性的存储原语，当前不假设具备。
- 冷启动仍是 O(库大小)（整份快照拷贝）；大库仍需走页/分片按需索引层（`docs/runtime-ops-and-index-layer.md`）。

### 15.2 SnapshotApplyDatabase 策略、OpenClaw 形态端到端与运行时 ops 慢根因追溯

`drivers/ts-sqlite/src/deltastream/snapshot-apply.ts` 把 §15.1 的协议落地成可复用的驱动策略 `SnapshotApplyDatabase` / `openSnapshotApplyDatabase()`：本地热 WAL 库 + patch-ahead 日志 + 页级原地写入 PVC 上物化的 `snapshot.db`，带单写者租约 fencing（`owner.json` + `leases/`）、pending patch 幂等重放、本地预算/背压，以及驱动内 runtime ops 统计。Harness 新增 `snapshot_apply_driver_openclaw` 与 `snapshot_apply_driver_openclaw_crash` 两个场景，直接用策略 API 跑同一 OpenClaw 形态负载（48 轮、768 个 turn 事务、2304 条消息），冷恢复在全新进程中再次打开同一 durable 目录；恢复后执行 20 次最近会话查询和 20 次单会话最近 50 条消息查询（带 `SnapshotApplyOpMeta` 标记），并校验 `integrity_check=ok` 与精确行数。

| 指标（48 轮） | 内联 snapshot-apply（§15.1） | **SnapshotApplyDatabase（OpenClaw 端到端）** | 驱动崩溃变体 |
|---|---:|---:|---:|
| 工作负载持久写入字节 | 7.33 MB | **7.76 MB** | 7.84 MB |
| 构成 | 3.663 MB journal + 3.658 MB apply + 5 KB state | 3.880 MB journal + 3.875 MB apply + 5.4 KB state | 3.922 MB + 3.916 MB + 5.6 KB |
| 相对逻辑负载写放大 | 5.89× | **6.24×** | 6.30× |
| compaction / merge 重写 | 0 | **0** | **0** |
| patches / pages / frames（合并比） | 48 / 893 / 1476 (1.65×) | **52 / 946 / 1476 (1.56×)** | 53 / 956 / 1486 (1.55×) |
| 本地 WAL checkpoint | — | 4 | 4 |
| worker 历史读取 p50（最近会话 / 最近 50 条） | 0.073 / 0.113 ms | **0.072 / 0.119 ms** | 0.102 / 0.157 ms |
| 冷恢复内部耗时（策略 `restoreInfo.elapsed_ms`） | 28.48–34.97 ms | **33.00 ms** | 45.79 ms（重放 1 个 patch / 10 页 / 40,960 B） |
| 含租约与策略加载的 `cold_start` op | — | 64.85 ms | 52.74 ms |
| 恢复后历史查询 p50（最近会话 / 最近 50 条） | 0.046 / 0.079 ms | **0.076 / 0.115 ms** | 0.067 / 0.105 ms |
| 冷恢复完整性 / 行数 | ok / 3704 | **ok / 3704** | **ok / 3707**（240 会话；重放后多 3 条消息） |

驱动场景 `round_write_ms_mean` 为 27.48 ms，是因为策略的 `flush()` 同时包含 WAL 捕获与 NFS patch 应用；内联场景只统计 SQLite 写提交阶段。相比内联路径持久字节多 0.43 MB，来自 20 ms tick 边界多出的捕获与 4 次本地 checkpoint；compaction 始终为 0。冷恢复子进程的 `total_ms`（174.96 ms）与进程总耗时（321.95 ms）还包含租约释放、完整 `integrity_check`、40 次计时历史查询以及 runtime-ops 统计库冲刷/导出；策略自身冷恢复路径是 `restoreInfo` 的 33.00 ms。

#### 运行时 ops 表驱动的慢根因追溯

策略的每次操作写入 `runtime_ops` 与 `runtime_op_spans`；冷启动各阶段写 `cold_start_phases`；相同 SQL 通过 `EXPLAIN QUERY PLAN` 去重写入 `query_plan_stats`。worker 共 52 次 patch 应用、768 个 turn、两组各 144 次历史查询：

| 操作 | n | avg ms | p95 ms | 主瓶颈（占比） | 其余 |
|---|---:|---:|---:|---|---|
| `turn_write` | 768 | 5.477 | 6.728 | `local_fsync` 100% | 组提交 WAL 提交 |
| `patch_apply` | 52 | 13.745 | 25.313 | `nfs_write` 69.4% | `metadata_rpc` 24.8%，`local_io` 5.8% |
| `local_checkpoint` | 4 | 34.062 | 42.291 | `local_fsync` 100% | WAL truncate |
| `cold_start`（bootstrap 导入） | 1 | 31.438 | — | `nfs_write` 81.7% | `metadata_rpc` 14.2% |
| `query_session_last50` | 144 | 0.125 | 0.193 | `sql_table_lookup` 100% | 非覆盖 `(session_id, ts)` 索引回表取 content |
| `query_recent_sessions` | 144 | 0.085 | 0.143 | `temp_sort` 100% | 覆盖索引扫描 + `USE TEMP B-TREE FOR ORDER BY` |

策略记录的冷恢复阶段：

| 阶段 | 正常冷恢复 ms | 崩溃变体冷恢复 ms | 字节/说明 |
|---|---:|---:|---|
| `lease_acquire` | 27.74 | 6.36 | NFS 元数据 + `owner.json`/租约 claim |
| `policy_load` | 4.03 | 0.52 | 读取 `policy.json` |
| `recover_patches` | 2.63 | 9.86 | 崩溃变体重放 1 个 pending patch / 10 页 / 40,960 B |
| `local_copy` | 21.86 | 27.88 | 6,983,680 / 6,987,776 B `snapshot.db` → `/hot` |
| `db_open` | 1.30 | 1.19 | 本地 WAL 连接 |
| `quick_check` | 6.14 | 6.06 | 快照全库校验 |

根因结论：

- **冷启动**主要耗在 NFS 元数据（`metadata_rpc` 54.0%，基本是租约获取）与快照拷贝（`nfs_read` 34.3%），`quick_check` 的 `verify_cpu` 占 9.6%，本地打开仅 2.0%。崩溃变体中拷贝占主导（`nfs_read` 72.8%），因为该次租约获取更快（6.36 vs 27.74 ms）；跨节点 NFS 元数据 RPC 是高方差项，缩短/放宽租约与缓存元数据是第一个冷启动优化点。快照拷贝仍是 O(库大小)，是大库的下一个结构性瓶颈。
- **历史读取**可按查询计划归因：`query_recent_sessions` 走 `(agent, updated_at)` 覆盖索引扫描并用临时 B 树排序（`temp_sort`），印证缺少 `(updated_at DESC)` 索引；`query_session_last50` 命中 `(session_id, ts)` 索引后仍需回表取 2.6 KB 的 `content`（`sql_table_lookup`）。两者在本地热库上均为亚毫秒级，表驱动结论指向索引/覆盖索引改造，而不是 NFS。
- **写入**拆成两段：本地提交 fsync（`turn_write`，`local_fsync`）与持久 patch 应用（`patch_apply`，`nfs_write` + 元数据 RPC）。没有 compaction 桶；剩余约 2× 变更页字节即 journal + 原地应用的成本。
- **崩溃恢复**在真实跨节点 NFS PVC 上重放 1 个 pending patch、推进 `state.seq`、恢复全部数据，`integrity_check` 通过且 3707 条消息完整。

原始产物：`drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`；runtime-ops 导出 `openclaw-snapshot-apply-driver-runtime-ops.json`、`openclaw-snapshot-apply-driver-cold-runtime-ops.json`、`openclaw-snapshot-apply-driver-crash-cold-runtime-ops.json`。复现：`node bench/deltastream-nfs-e2e.ts all ...`（场景 `snapshot_apply_driver_openclaw` / `snapshot_apply_driver_openclaw_crash`）；单元测试：`test/snapshot-apply.test.ts`、`test/runtime-ops.test.ts`。

### 15.3 面向 OpenClaw `node:sqlite`（`DatabaseSync`）的同步 SnapshotApply 门面与 k3s 跨节点复测

OpenClaw 用同步方式调用 `node:sqlite`（`new DatabaseSync(path)`、`prepare().run/all/get`、`exec("BEGIN IMMEDIATE")`/`exec("COMMIT")`），而 `SnapshotApplyDatabase`（§15.2）是异步的（`write(tx => ...)`/`await`）。`drivers/ts-sqlite/src/deltastream/snapshot-apply-sync.ts` 新增 `SnapshotApplySyncDatabase` / `openSnapshotApplyDatabaseSync()`，`src/openclaw-adapter.ts` 新增 `openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, options)`。该门面直接包 `SqliteDriver`，在构造函数内同步完成租约/策略/初始导入或恢复/pending patch 重放/`quick_check`，暴露与 `DatabaseSync` 同形的接口（`prepare`、`exec`、`function`、`aggregate`、`location`、`isOpen`、`isTransaction` 等）。`prepare()` 返回的语句被代理，`run/get/all/iterate` 自动归类成语义操作并采集查询计划；`exec()` 记录 `COMMIT`/`ROLLBACK`。后台定时器（默认 20 ms tick、50 ms flush）捕获已提交 WAL 帧并应用 patch；`flush()` 强制捕获/应用，`close()` 在释放租约前冲刷。定时器与 patch 应用都在主线程执行。

Harness：`bench/openclaw-e2e.ts` 新增 `ported_snapshot_apply_sync` 场景（同步 `DatabaseSync` 调用形态；5 个库；800 会话 × 20 条消息；120 个 turn，每 turn 4 条 state + 2 条 agent 语句；100 次历史读取；15 次删除）。热库放 `/hot`，durable 目录放 `/pvc`；seed 完成后删除本地热目录，使启动阶段测量真实的 NFS 冷恢复。原始数据：`drivers/ts-sqlite/bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`；环境同 §15（k3s 跨节点 NFSv4.2，Node 24.24.0 / SQLite 3.54.1），本次顺序运行了 7 个不依赖 `netvfs.so` 的场景（单次运行；旧场景的 8 次中位区间仍见 [`validation-report.md`](validation-report.md) §12）。

| 场景（同一次运行） | 启动 ms | 历史读取 p50 ms | Turns/s | Turn p50/p95 ms | 删除 p50 ms |
|---|---:|---:|---:|---:|---:|
| 原版 OpenClaw NFS 基线：DELETE+FULL，同步 `DatabaseSync` | 5.66 | 0.095 | 68.4 | 10.223 / 47.073 | 2.569 |
| 移植 NFS：PERSIST+FULL，同步 | 26.63 | 0.737 | 53.8 | 11.334 / 74.903 | 2.301 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 | 9.82 | 0.550 | 681.6 | 11.333 / 15.249 | 4.729 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 + EXCLUSIVE | 9.71 | 0.065 | 386.2 | 19.076 / 41.644 | 5.693 |
| 本地热库 WAL+NORMAL + 250 ms 快照 sidecar（同步） | 5.78 | 0.074 | 2,188.1 | 0.105 / 0.207 | 0.232 |
| 本地 WAL 参考（RWO 形态） | 5.67 | 0.072 | 3,471.7 | 0.100 / 0.212 | 0.227 |
| **SnapshotApply 同步门面：`/hot` WAL+NORMAL + 页增量 → `/pvc` snapshot.db** | **253.69** | **0.099** | **948.1** | **0.133 / 0.314** | **0.304** |

- 启动口径：非快照场景打开的是已存在的库文件（无恢复）；`ported_snapshot_apply_sync` 在 seed 后删除 `/hot`，5 个库都从 `/pvc` 冷恢复。253.69 ms 包含 5 ×（runtimeOps 统计库建表 + 租约 + 快照拷贝 + `quick_check` + 行数统计）。state 库自身恢复路径（`restoreInfo.elapsed_ms`）为 **23.25 ms**（快照 2,011,136 B），包含租约/策略/恢复的 state `cold_start` op 为 **27.21 ms**；每个 agent 恢复约 7–10 ms。
- 写入：同步 turn 延迟 p50 0.133 ms / p95 0.314 ms（相对原版 68.4 turns/s 为 13.9×）。patch 应用在定时器中，不占 turn 路径：state 库写 4 个 patch（journal 205,144 B + 应用 204,800 B + state 408 B；50 页；1,089 个 WAL 帧；480 次提交；0 次 checkpoint；1 次 chain reset；清理 4 个 patch），每个 agent 写 4 个 patch（journal 94,444 B + 应用 94,208 B；23 页；127 帧；60 次提交）。compaction 为 0。
- `close()` 后的持久层校验：5 个 `snapshot.db` 全部 `PRAGMA integrity_check = ok`；state 快照行数与最终结果精确一致（725 会话 / 14,590 消息；`sessionsCountMismatch=0`），最终 state 快照 2,027,520 B，agent 快照合计 360,448 B，`state.seq=6`，agent `seq=5`，agent memory 行数 4,120。
- state 库冷恢复阶段：`lease_acquire` 3.593 ms、`policy_load` 0.327、`recover_patches` 0.994（无 pending patch）、`local_copy` 15.715（2,011,136 B `snapshot.db` → `/hot`）、`db_open` 0.487、`quick_check` 4.878。

#### 同步门面产出的表驱动 runtime-ops 慢根因追溯

每次经代理的 `prepare().run/get/all/iterate` 与 `exec()` 都记录一条 op；相同读 SQL 通过 `EXPLAIN QUERY PLAN` 归类。state 库本次运行（`query_recent_sessions` 112 次 warm + 3 次 cold，`query_session_last50` 98 次 warm + 2 次 cold）：

| 操作 | n | avg ms | p50 / p95 ms | 主瓶颈（占比） | 说明 |
|---|---:|---:|---:|---|---|
| `cold_start` | 1 | 27.209 | — | `nfs_read` 60.5% | `metadata_rpc` 18.9%（租约/策略/恢复），`verify_cpu` 18.8%（`quick_check` 4.88 ms），`local_io` 1.9% |
| `patch_apply` | 4 | 6.069 | 5.944 / 6.626 | `nfs_write` 50.7% | `local_io` 34.1%（WAL 捕获 + delta 编码），`metadata_rpc` 15.1% |
| `insert_message` | 240 | 0.030 | 0.021 / 0.058 | `local_io` 100% | 本地 WAL 提交语句 |
| `update_session` | 120 | 0.017 | 0.016 / 0.025 | `local_io` 100% | — |
| `insert_meta` | 120 | 0.014 | 0.011 / 0.020 | `local_io` 100% | — |
| `commit` | 15 | 0.089 | 0.071 / 0.329 | `local_io` 100% | 删除事务 |
| `query_recent_sessions`（warm） | 112 | 0.025 | 0.024 / 0.033 | `sql_table_lookup` 86.0% | `temp_sort` 14.0%；计划 `SCAN sessions USING INDEX idx_sessions_updated`（取 `id/title/message_count` 需回表） |
| `query_session_last50`（warm） | 98 | 0.038 | 0.035 / 0.046 | `sql_table_lookup` 100% | 计划 `SEARCH messages USING INDEX idx_messages_session (session_id=?)`；content 需回表 |
| `delete_message` | 15 | 0.094 | 0.093 / 0.135 | `local_io` 100% | — |
| `delete_session` | 15 | 0.019 | 0.017 / 0.033 | `local_io` 100% | — |
| `count_sessions` | 3 | 0.311 | 0.015 / 0.908 | `sql_index_lookup` 100% | 计划 `SCAN sessions USING COVERING INDEX idx_sessions_updated`（含一次离群值） |
| `count_messages` | 2 | 0.027 | 0.017 / 0.036 | `sql_index_lookup` 100% | 计划 `SCAN messages USING COVERING INDEX idx_messages_session` |

删除候选查询（`SELECT id FROM sessions ORDER BY updated_at ASC, id ASC LIMIT ?`）的计划是 `SCAN sessions USING INDEX idx_sessions_updated` + `USE TEMP B-TREE FOR LAST TERM OF ORDER BY`；它的 SQL 也会命中 `query_recent_sessions` 分类，所以该 op 计数为 115 而非 100。结论与 §15.2 一致：冷恢复主要受快照拷贝（`nfs_read`）支配，其次是租约元数据和 `quick_check`；历史读取在本地热库上为亚 0.05 ms 回表，下一步杠杆是最近会话列表的覆盖索引而非 NFS；持久写入成本在 `patch_apply`（`nfs_write` ~51%，本地捕获/编码 ~34%）。

同步门面的限制：`ported_snapshot_apply_sync` 只跑了一次；定时器在主线程同步执行 patch 应用（本次每次约 6 ms），完全不向事件循环让出的同步 turn 循环会把 patch 推迟到 `flush()`/`close()`；OpenClaw 的异步 agent turn 之间天然有间隙；patch 发布已在 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2 迁入发布 worker。启动耗时包含 5 次 runtime-ops 建表，`quick_check` 在构造函数内同步执行。未做断电注入。

单元测试：新增 `test/snapshot-apply-sync.test.ts`（同步 `prepare/exec`、冷恢复、崩溃重放、租约、runtime-ops 归因、OpenClaw 适配器），与 `test/snapshot-apply.test.ts`、`test/runtime-ops.test.ts` 一并运行。本地全量：35 通过 / 0 失败 / 4 跳过（Windows 上的 netvfs 专属用例；新增 `test/sqlite-metrics.test.ts` 3 项）。

## 16. NFSv3 PVC 验证（2026-12-23）

**服务端与挂载。** 实验 NFS 服务端容器（`itsthenetwork/nfs-server-alpine`，host network，`10.254.254.105`）镜像默认为仅 v4：`/proc/fs/nfsd/versions` 为 `-3 +4 +4.1 +4.2`，`rpc.nfsd` / `rpc.mountd` 带 `--no-nfs-version 3`。启用 v3 需要从容器内 `/usr/bin/nfsd.sh` 两处调用去掉 `--no-nfs-version 3`（原脚本备份在宿主机 `/tmp/nfsd.sh.v4only.orig`）并重启容器；现在版本为 `+3 +4 +4.1 +4.2`。导出：`/export *(rw,fsid=0,async,no_subtree_check,no_auth_nlm,insecure,no_root_squash)`；`rpcinfo -p` 显示 `nfs` 3/4 在 tcp 2049、`mountd` 在 tcp 49699、`nlockmgr` 3/4 在 tcp 40029 / udp 53567。NFSv4.2 仍保持启用。

清单：`examples/k8s/nfsv3-golden-lab.yaml` 新增 PV `sqlite-dsvfs-v3-pv`（`server: 10.254.254.105`、`path: /export`、mountOptions `vers=3, hard, timeo=600, retrans=2`）、PVC `sqlite-dsvfs-v3-pvc`、Pod `dsvfs-node-v3`（固定 `k3s-103`，`node:24-bookworm`，`/pvc` 挂 PVC，`/hot` 为 emptyDir）。原 v4.2 PV/PVC/Pod 保持不变；服务端改动后 v4.2 Pod 仍成功跑完 metrics 基准。Pod 内挂载行：

```
10.254.254.105:/export /pvc nfs rw,relatime,vers=3,rsize=1048576,wsize=1048576,namlen=255,hard,proto=tcp,timeo=600,retrans=2,sec=sys,mountaddr=10.254.254.105,mountvers=3,mountport=49699,mountproto=tcp,local_lock=none,addr=10.254.254.105
```

v3 PVC 探针：单客户端 `DatabaseSync` 依次用 `DELETE`、`PERSIST`、`WAL` 模式执行 `BEGIN IMMEDIATE`/`COMMIT`，均成功且 `PRAGMA integrity_check = ok`（NFSv3 上的 WAL 仍仅限单客户端，不可用于共享写者）。

### 16.1 OpenClaw 形态同步负载：NFSv3 与 NFSv4.2 对比

原始数据：`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-nfsv3-pvc.json`（7 场景，单次顺序运行，harness 与默认参数同 §15.3）。NFSv4.2 列为 §15.3 的同次运行表。

| 场景（同步 `DatabaseSync`） | v3 启动 ms | v4.2 启动 ms | v3 历史 p50 ms | v4.2 历史 p50 ms | v3 Turns/s | v4.2 Turns/s | v3 Turn p50/p95 ms | v4.2 Turn p50/p95 ms | v3 删除 p50 ms | v4.2 删除 p50 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 原版 OpenClaw NFS：DELETE+FULL | 79.76 | 5.66 | 1.958 | 0.095 | 28.8 | 68.4 | 29.542 / 58.708 | 10.223 / 47.073 | 5.430 | 2.569 |
| 移植 NFS：PERSIST+FULL | 289.02 | 26.63 | 8.832 | 0.737 | 21.1 | 53.8 | 41.812 / 100.424 | 11.334 / 74.903 | 5.582 | 2.301 |
| 移植 NFS：PERSIST+FULL + 组提交 | 592.39 | 9.82 | 6.780 | 0.550 | 113.0 | 681.6 | 67.495 / 113.978 | 11.333 / 15.249 | 20.146 | 4.729 |
| 移植 NFS：PERSIST+FULL + 组提交 + EXCLUSIVE | 348.32 | 9.71 | 0.067 | 0.065 | 668.2 | 386.2 | 9.071 / 33.955 | 19.076 / 41.644 | 4.033 | 5.693 |
| 本地热库 WAL + 250 ms 快照 sidecar | 5.84 | 5.78 | 0.073 | 0.074 | 2,296.3 | 2,188.1 | 0.103 / 0.190 | 0.105 / 0.207 | 0.233 | 0.232 |
| 本地 WAL 参考（RWO 形态） | 5.75 | 5.67 | 0.074 | 0.072 | 3,166.5 | 3,471.7 | 0.101 / 0.210 | 0.100 / 0.212 | 0.214 | 0.227 |
| **SnapshotApply 同步门面** | 336.77 | 253.69 | 0.105 | 0.099 | 597.7 | 948.1 | 0.135 / 0.294 | 0.133 / 0.314 | 0.488 | 0.304 |

NFSv3 的 7 个场景全部以 `integrity_check=ok`、精确行数结束（state 725 会话 / 14,590 消息，agent memory 4,120 行），SnapshotApply 场景 compaction 0。

NFSv3 上 SnapshotApply 同步门面细节：

- state 冷恢复 `restoreInfo.elapsed_ms` **28.50 ms**（2,011,136 B；v4.2 为 23.25 ms），4 个 agent 均从 durable 恢复。阶段：`lease_acquire` 8.715 ms（v4.2 3.593）、`policy_load` 0.524（0.327）、`recover_patches` 3.651（0.994）、`local_copy` 18.372 / 2,011,136 B（15.715）、`db_open` 0.489（0.487）、`quick_check` 3.561（4.878）；state `cold_start` op 37.78 ms（27.21）。5 库总启动 336.77 ms 包含 5 次 runtime-ops 统计库建表（同 §15.3）。
- 持久层计数与 v4.2 完全一致：state 4 个 patch（journal 205,144 B + 应用 204,800 B + state 408 B；50 页；1,089 个 WAL 帧；480 次提交；0 checkpoint；1 次 chain reset），每个 agent 4 个 patch；最终 state 快照 2,027,520 B + agent 快照 360,448 B；`state.seq=6`、agent `seq=5`；5 个持久快照 `PRAGMA integrity_check` 全部通过。
- v3 上的 runtime-ops 根因：`cold_start` → `nfs_read` 52.0%（`local_copy` 18.37 ms）+ `metadata_rpc` 36.5%（租约 8.72 ms + 策略/恢复）+ `verify_cpu` 10.1%（`quick_check` 3.56 ms）+ `local_io` 1.4%；`patch_apply`（4 次 avg 9.20 ms / p95 11.58）→ `nfs_write` 52.7% + `local_io` 27.9% + `metadata_rpc` 19.4%；warm `query_recent_sessions` p50 0.026 ms（`sql_table_lookup` 81.6% + `temp_sort` 18.4%），`query_session_last50` p50 0.037 ms（`sql_table_lookup` 100%）；`insert_message` avg 0.032 ms、`update_session` 0.018、`insert_meta` 0.012、`commit` 0.115、`delete_message` 0.156、`delete_session` 0.032（均 `local_io` 100%）。

### 16.2 NFSv3 上 48 轮 DeltaStream / SnapshotApply harness

原始数据：`drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-nfsv3-pvc.json`（`node bench/deltastream-nfs-e2e.ts all --root /pvc/v3-dsvfs-lab --local-root /hot/v3-dsvfs-lab ...`，harness 默认参数：48 轮、2 波、8 turn、窗口 5 ms、delta flush 100 ms、本地预算 16 MiB、compact 16）。负载同 §15（240 会话、seed 5.9 MB、768 个 turn 事务、2,304 条消息、1.244 MB 逻辑）。

| 场景（48 轮） | 工作负载持久 MB | 总 MB | Compaction | 写阶段均值 ms | 冷恢复内部 ms | 完整性 / 消息数 |
|---|---:|---:|---:|---:|---:|---|
| 全量快照基线（49 次快照） | 309.51 | 315.41 | 0 | 11.39 | 90.58（拷贝 79.84 + 打开检查 10.55） | ok / 3704 |
| Delta golden（自适应，16 MiB 预算） | 5.18 | 11.09 | 1 × 2.16 MB | 16.08 | 509.39（25 shard + 15 delta；进程总耗时 573.44） | ok / 3704 |
| 内联 Snapshot-apply | 7.33 | 12.61 | **0** | 11.54 | 40.34（拷贝 26.06 + 打开检查 11.16） | ok / 3704 |
| 内联 Snapshot-apply 崩溃 | 7.24 | 12.52 | **0** | 11.56 | 59.97（重放 1 patch / 22 页 / 90,112 B，12.01 ms） | ok / 3704 |
| `SnapshotApplyDatabase` 驱动（OpenClaw 形态） | 7.76 | 13.66 | **0** | 21.99 | 48.41（`restoreInfo`；进程总耗时 144.00） | ok / 3704 |
| 驱动崩溃变体 | 7.84 | 13.74 | **0** | 24.18 | 78.60（重放 1 patch / 10 页 / 40,960 B） | ok / 3707 |

NFSv3 PVC 上原生 SQLite `DatabaseSync` 操作 p50（ms，探针同 §15；`local_wal_normal` 在 `/hot`）：

| 操作 | NFSv3 DELETE+FULL | NFSv3 PERSIST+FULL | NFSv3 PERSIST+FULL+EXCLUSIVE | NFSv3 WAL+NORMAL（参考） | 本地 WAL+NORMAL |
|---|---:|---:|---:|---:|---:|
| 单行插入（autocommit） | 2.891 | 9.904 | 2.959 | 6.718 | 0.019 |
| 批量 100 行 / 事务 | 4.800 | 30.562 | 3.987 | 14.175 | 0.529 |
| 更新会话（autocommit） | 2.560 | 8.051 | 2.506 | 8.727 | 0.014 |
| OpenClaw turn 事务（3 插 + 1 更） | 2.969 | 7.634 | 3.667 | 2.357 | 0.045 |
| 删除会话及消息事务 | 7.972 | 7.728 | 2.200 | 2.999 | 0.015 |
| 最近会话查询（warm） | 2.030 | 2.470 | 0.039 | 0.641 | 0.041 |
| 单会话最近 50 条消息（warm） | 1.819 | 3.547 | 0.096 | 0.676 | 0.093 |

结论：NFSv3 PVC 全链路可用，SnapshotApply 的经济性保持不变（零 compaction、每库 4 个 patch、精确行数，597.7 turns/s = v3 原版 28.8 的 20.8×、v3 组提交 113.0 的 5.3×）。该实验环境里 v3 的元数据/RPC 延迟明显高于 v4.2：启动耗时（原版 79.76 vs 5.66 ms，PERSIST 289.02 vs 26.63 ms）、冷恢复 28.50 vs 23.25 ms（租约 8.72 vs 3.59）、`patch_apply` 9.20 vs 6.07 ms，以及直连 NFS 读写（warm 查询 2.03 vs 0.05 ms；全量快照拷贝 79.84 ms vs v4.2 的 16.67–29.88 ms）均更慢；本地热库 turn 路径不变（0.135 vs 0.133 ms p50）。存储类可选协议时优先 NFSv4.2；NFSv3 配合本地热库 + SnapshotApply 已验证可用，但仅支持单写者（NLM 通过 host-network 动态端口 40029/53567 可达；同节点多进程 NLM 竞争见 §16.3，跨节点锁竞争与服务端重启/网络分区未测）。

限制：每种协议仅单次运行；NFSv3 `delta golden` 行使用 harness 默认 16 MiB 本地预算（v4.2 §15 golden 表使用 10 MiB、3 次 compaction，因此只有确定性字节行和同 harness 对比可直接比较）；启用 v3 修改了共享实验服务端配置（v4.2 仍启用可用）；生产 NFSv3 需要 rpcbind/mountd/nlockmgr 动态端口可达；不要用 `nolock` 替代 NLM（未测，且会关闭跨客户端锁互斥）。

### 16.3 NLM 锁与 `local_lock=none` 实测

`local_lock=none` 关闭 NFSv3 客户端的本地 POSIX 字节范围锁，把 SQLite 的 `fcntl` 锁请求转给服务端 NLM（`lockd` / `nlockmgr`）。Pod 挂载行显示 `local_lock=none`，服务端 `rpcinfo -p` 有 `nlockmgr` 3/4（tcp 40029 / udp 53567），导出项含 `no_auth_nlm,insecure`。`examples/k8s/nfsv3-golden-lab.yaml` 已显式写入 `local_lock=none`，不依赖节点内核默认值。

实测（`dsvfs-node-v3`，同一 Pod 内两个独立进程）：

- 进程 A 打开 `/pvc/nlm-lock-test/nlm2.db`，`BEGIN IMMEDIATE` 持锁 20 s（获取 2 ms）。
- 进程 B 以 `PRAGMA busy_timeout=0` 执行 `BEGIN IMMEDIATE`，1 ms 内返回 `database is locked`。
- 持锁期间宿主机 `ss -tn` 显示 `10.254.254.105:40029` 与 `10.254.254.103:970` 的连接处于 `ESTAB`，即到 NLM 端口的连接。
- A 提交后 B 获取锁 4 ms、写入并提交；`COUNT(*)=3`，`PRAGMA integrity_check=ok`。

限制：两个进程都在 `k3s-103`（同一 NFS 客户端主机）；控制面节点缺少 `mount.nfs`，且在运行 NFS 服务端的同一台主机上自挂载 `local_lock=none` 会使 NLM 请求卡住，因此跨节点 NLM 竞争、服务端重启/锁回收（grace/reclaim）未在本实验完成，需要在生产 NAS 与多节点 PVC 上补测。

**生产 NAS 落地检查**

- 优先确认生产 NAS 是否提供 NFSv4.1/4.2；可用时优先 v4.2（内建锁，不依赖 NLM/rpcbind 动态端口，本实验 v4.2 也更快）。
- 只有 NFSv3 时：确认网关启用 NFSv3 且 `rpcinfo -p <nas-vip>` 可见 `nfs` 3（tcp 2049）、`mountd`、`nlockmgr`（3/4）；防火墙放通 rpcbind/mountd/lockd/NSM 所需端口；挂载参数显式写 `vers=3,local_lock=none`。
- 跨节点验收：两个不同节点的 Pod 挂同一 PVC，A `BEGIN IMMEDIATE` 持锁，B 以 `busy_timeout=0` 必须得到 `database is locked`；`/proc/mounts` 确认 `local_lock=none`，持锁时 `ss -tn` 应看到到 nlockmgr 的连接。若 B 也能写，说明 NLM 未生效，禁止多客户端直连 SQLite。
- 不要用 `nolock` 或 `local_lock=all` 规避 NLM；那会关闭跨客户端互斥。SnapshotApply 本身是单写者（租约 + fencing），NLM 是额外防线；网关 failover/重启后的锁回收和 `ESTALE`/`EIO` 处理仍需实测。

### 16.4 NFSv3 PVC 收益总结

| 指标（同一 NFSv3 PVC） | v3 原版 / 基线 | v3 SnapshotApply | 收益 |
|---|---:|---:|---|
| OpenClaw 形态 turns/s | 28.8（原版）、113.0（组提交） | 597.7 | 20.8× / 5.3× |
| turn p50 / p95 | 29.542 / 58.708 ms | 0.135 / 0.294 ms | p50 约 219× 降低 |
| 历史读取 p50 | 1.958 ms | 0.105 ms | 18.6× |
| 删除 p50 | 5.430 ms | 0.488 ms | 11.1× |
| 48 轮总写入字节（内联 / 驱动） | 全量快照 315.41 MB；delta golden 11.09 MB + 1 次 compaction | 12.61 MB / 13.66 MB，0 compaction | 对全量约 25× 更少；去掉 compaction |
| 冷恢复（内联 / 驱动 / 崩溃） | delta golden 509.39 ms；全量 90.58 ms | 40.34 / 48.41 / 59.97–78.60 ms | 对 delta golden 10.5–12.6× 更快 |
| 状态库冷恢复 | — | 28.50 ms（2.01 MB，租约 8.72 + 拷贝 18.37 + `quick_check` 3.56） | 与 v4.2 23.25 ms 同量级 |
| 持久层 | — | 4 patch/库、0 compaction、5 库 `integrity_check=ok`、725 会话 / 14,590 消息 | 行数精确、无合并写放大 |

与 NFSv4.2 对比：v3 吞吐为 v4.2 的 63%（597.7 vs 948.1），冷恢复 28.50 vs 23.25 ms，`patch_apply` 9.20 vs 6.07 ms；v3 的元数据/RPC 开销更高，但本地热库 turn 路径不变（0.135 vs 0.133 ms p50）。成本与注意：5 库总启动 336.77 ms 包含 5 次 runtime-ops 建表与快照拷贝，在该 800 会话规模下高于原版 79.76 ms；冷恢复随快照大小线性增长，启动不是这一规模的收益项，收益在写放大、历史读取、turn 吞吐与可预测恢复。存储可选协议时优先 v4.2；只有 v3（如部分 NAS 配置）时，SnapshotApply 仍把 28.8 turns/s 拉到 597.7，并保持零 compaction。

## 17. 轻量可选 SQLite metrics 与开关开销

`src/sqlite-metrics.ts` 在 runtime-ops 表之外新增内存级、可选的 metrics 收集器：不写额外 SQLite 文件，仅按类别维护固定大小计数器、对数桶直方图和有界环形缓冲，类别为 `cold_start`、`query`、`write`、`commit`、`maintenance`。`openSnapshotApplyDatabase`、`openSnapshotApplyDatabaseSync`、`openOpenClawSnapshotApplyDatabaseSync` 均接受 `metrics?: boolean | SqliteMetrics | SqliteMetricsOptions`：

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  runtimeOps: false,                            // 隔离轻量 metrics 开销
  metrics: {                                    // 也可传 true 或共享 SqliteMetrics 实例
    recentLimit: 64,                            // 0 = 仅聚合（开销最低）
    sqlLength: 80,                              // 事件中附带 SQL 前缀
    onEvent: (e) => { /* 推送到 OTel/Prom/stderr */ },
  },
});
db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(1, Date.now(), "user", "hi");
db.exec("COMMIT");
const snap = db.metricsSnapshot();   // { cold_start{lastPhases}, query, write, commit, maintenance, byOp, recent, total }
db.resetMetrics();
```

同步门面通过既有 `prepare()` 代理与 `exec()` 分类器记录（commit/rollback → `commit`，读 → `query`，写/DDL → `write`，`patch_apply`/`local_checkpoint` → `maintenance`，构造冷初始化 → 带阶段表的 `cold_start`）；异步策略记录 `write()`、`read()`、flush/checkpoint 与冷初始化。未启用时 `metricsSnapshot()` 返回 `null`，语句路径上只多一次布尔判断。

开销用 `bench/metrics-overhead.ts` 测量（`--ops 20000 --rounds 5`，中位数，关闭 runtime-ops，热库在 `/hot`，durable 在 `/pvc`；原始数据 `bench/results/metrics-overhead-k3s-nfsv4.json` 与 `metrics-overhead-k3s-nfsv3.json`）。模式：`off`（关闭）、`on`（`metrics: true`：聚合 + 64 条 recent）、`on_min`（`recentLimit: 0`：仅聚合）、`on_callback`（空 `onEvent` + `sqlLength: 80`，无 recent）。

| NFSv4.2 PVC（us/op，tx 除外） | off | on | Δ on | on_min | Δ on_min | on_callback | Δ on_callback |
|---|---:|---:|---:|---:|---:|---:|---:|
| autocommit 写 | 12.786 | 13.778 | +7.8%（+0.99 us） | 12.988 | +1.6%（+0.20 us） | 13.749 | +7.5%（+0.96 us） |
| 事务内插入 | 2.628 | 3.082 | +17.3%（+0.45 us） | 2.865 | +9.0%（+0.24 us） | 3.007 | +14.4%（+0.38 us） |
| 索引点查询 | 4.820 | 4.995 | +3.6%（+0.18 us） | 5.014 | +4.0%（+0.19 us） | 5.302 | +10.0%（+0.48 us） |
| BEGIN IMMEDIATE + UPDATE + COMMIT（us/tx） | 9.18 | 9.62 | +4.8%（+0.44 us） | 9.58 | +4.3%（+0.40 us） | 9.53 | +3.8%（+0.35 us） |
| `metricsSnapshot()` 调用（us） | — | 10.85 | — | 6.29 | — | 6.33 | — |

| NFSv3 PVC（us/op，tx 除外） | off | on | Δ on | on_min | Δ on_min | on_callback | Δ on_callback |
|---|---:|---:|---:|---:|---:|---:|---:|
| autocommit 写 | 12.954 | 13.445 | +3.8%（+0.49 us） | 13.143 | +1.5%（+0.19 us） | 13.087 | +1.0%（+0.13 us） |
| 事务内插入 | 2.577 | 2.936 | +13.9%（+0.36 us） | 2.964 | +15.0%（+0.39 us） | 2.880 | +11.8%（+0.30 us） |
| 索引点查询 | 4.829 | 5.215 | +8.0%（+0.39 us） | 5.417 | +12.2%（+0.59 us） | 5.144 | +6.5%（+0.32 us） |
| BEGIN IMMEDIATE + UPDATE + COMMIT（us/tx） | 9.06 | 10.20 | +12.6%（+1.14 us） | 9.94 | +9.7%（+0.88 us） | 9.68 | +6.8%（+0.62 us） |
| `metricsSnapshot()` 调用（us） | — | 14.11 | — | 6.94 | — | 7.36 | — |

结论：在该 k3s worker 节点上，可选开关的绝对开销约 **0.2–1.1 us/语句**（5 轮中位数；基线仅数微秒，主机 CPU 噪声可见）。事务内插入的相对增幅最高（`on` 为 13.9–17.3%），因为本地热库无 fsync 时基线只有约 2.6 us；autocommit 写（12.8–13.0 us，主要受 WAL fsync 支配）增幅 1.5–7.8%。`recentLimit: 0`（仅聚合）把写开销压到约 0.2–0.4 us；`metricsSnapshot()` 每次 6–14 us，应采样调用而非逐语句调用；`onEvent` 回调开销由调用方承担。关闭模式下语句路径无记录调用与分配。开销只发生在本地热库连接上，与 NFS 协议无关；v4.2 与 v3 行间差异属于测量噪声。
