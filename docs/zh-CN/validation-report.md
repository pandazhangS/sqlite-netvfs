# 验证报告

[English](../validation-report.md) | **简体中文**

所有数字均来自 `scripts/` 中的脚本与 `benchmarks/results/` 中的原始 JSON。两套环境：

1. **延迟注入配置**（单主机，`netvfs` 注入每次操作延迟）：`sync_us=5000`、`meta_us=1000`、`write_us=10`、`lock_us=200`、`window_us=500`。
2. **真实 NFSv4.2 回环**（Ubuntu 主机，共享宿主机内核的 Docker 容器）：`nfs-server` 导出 `/export`（`rw,sync,no_subtree_check,fsid=0,no_root_squash,insecure`），客户端以 `vers=4.2,hard,timeo=600,retrans=2` 挂载，每个客户端独立 netns。同主机回环，不是跨机网络。

主机：Ubuntu 24.04，内核 6.17.0-14-generic，16 vCPU Xeon Gold 5320，62 GiB 内存，`/dev/sda2` ext4；Python 3.12.3 自带 SQLite 3.45.1；gcc 13.3.0。预编译 `netvfs.so` sha256 `6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991`（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §21 更新；该文 §20.1 构建为 `02ea41a190269dca6d8b997dc272bd9ae414c8e918a83cd6ab3dd36c29d521f1`，原构建 `5908c528…d7fa3bca`）。

**分部。** 本页包含 §1–§14。§15–§17（跨节点 k3s NFS golden case、NFSv3 PVC 与 metrics）见 [`validation-snapshot-apply.md`](validation-snapshot-apply.md)；§18–§26（真实 OpenClaw、发布 worker、原生 sidecar 端到端与 S3）见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md)。

## 1. 真实 NFSv4.2 单操作延迟（`nfs_raw.json`）

| 操作（4KB） | p50 ms | p95 ms | mean ms |
|---|---|---|---|
| pwrite + fsync | 0.330 | 2.967 | 0.720 |
| pwrite + fdatasync | 0.342 | 2.964 | 0.662 |
| pwrite + syncfs | 1.380 | 3.938 | 1.941 |
| create + write + fsync + unlink | **5.607** | 10.189 | 6.572 |

`create+fsync+unlink` 约是单次 fsync 的 17 倍；`syncfs` 约是 fsync 的 4.2 倍。这解释了为什么 NFS 上避免 journal 创建/删除（`PERSIST`）很重要，以及为什么这里 `syncfs` 组提交代价高。

## 2. 单连接 — 延迟注入配置（`bench.json`）

| 场景 | txn/s | p50 ms | p99 ms | syncs/txn | 备注 |
|---|---|---|---|---|---|
| 本地 unix WAL+NORMAL autocommit | 88,331 | 0.01 | 0.04 | — | 参考 |
| 本地 unix DELETE+FULL autocommit | 236.1 | 4.27 | 8.23 | — | 参考 |
| netvfs DELETE+FULL autocommit（基线） | 39.4 | 24.56 | 32.90 | 3.0 | open 1、delete 1、access 2、lock 3、unlock 2、10.07 次写、17.2KB |
| netvfs DELETE+NORMAL autocommit | 48.8 | 19.16 | 43.52 | 2.0 | |
| netvfs PERSIST+FULL autocommit | 29.7 | 29.99 | 140.24 | 4.0 | 该配置下比 DELETE 慢（4 次 sync） |
| netvfs PERSIST+NORMAL autocommit | 40.6 | 23.94 | 29.29 | 3.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE autocommit | 44.0 | 22.16 | 30.52 | 4.0 | 写 7.34 次、9.6KB |
| netvfs DELETE+FULL+EXCLUSIVE autocommit | 43.8 | 22.33 | 27.24 | 4.0 | |
| netvfs DELETE+FULL batch100 | 36.3 commits/s（3,633 行/s） | 26.79 | 33.46 | 3.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE batch100 | 37.5 commits/s（3,752 行/s） | 25.64 | 30.96 | 4.0 | |
| netvfs WAL+NORMAL autocommit | 5,659 | 0.16 | 0.46 | 0.0 | 仅作参考；不适用于共享挂载 |
| netvfs WAL+FULL autocommit | 135.9 | 7.02 | 11.51 | 1.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE ps=64K autocommit | 40.9 | 23.83 | 28.74 | 4.0 | 写入 131.6KB/txn |
| netvfs PERSIST+FULL+EXCLUSIVE ps=64K batch100 | 38.6 commits/s | 24.74 | 31.95 | 4.0 | 写入 261.6KB/txn |

本地磁盘上零延迟包装器开销：DELETE+FULL 248→269 txn/s（噪声），WAL+NORMAL 96.8k→88.3k txn/s（约 −9%）。

## 3. 单连接 — 真实 NFSv4.2（`nfs_single.json`）

除非另有说明，`netvfs` 延迟参数全部为 0（仅计数）。

| 场景 | vfs | txn/s | 行/s | p50 ms | p95 ms | p99 ms | syncs/txn | 备注 |
|---|---|---|---|---|---|---|---|---|
| DELETE+FULL autocommit | netvfs | 95.8 | 95.8 | 10.18 | 15.79 | 17.13 | 3.0 | open 1、delete 1、access 2、lock 3、unlock 2、10.07 次写、17.2KB |
| DELETE+NORMAL autocommit | netvfs | 101.0 | 101.0 | 9.66 | 13.42 | 17.78 | 2.0 | |
| PERSIST+FULL autocommit | netvfs | 145.8 | 145.8 | 6.77 | 9.80 | 11.20 | 4.0 | open 2、access 2、11.07 次写、17.2KB；无 delete |
| PERSIST+NORMAL autocommit | netvfs | 127.0 | 127.0 | 7.25 | 11.30 | 29.82 | 3.0 | |
| PERSIST+FULL+EXCLUSIVE autocommit | netvfs | 315.1 | 318.3 | 2.63 | 5.09 | 6.13 | 4.0 | 写 7.31 次、9.5KB；无 lock/access 调用 |
| DELETE+FULL+EXCLUSIVE autocommit | netvfs | 259.6 | 262.2 | 3.81 | 7.98 | 8.96 | 4.0 | |
| DELETE+FULL batch100 | netvfs | 84.9 commits/s | 8,494 | 11.29 | 15.33 | 17.24 | 3.0 | |
| PERSIST+FULL+EXCLUSIVE batch100 | netvfs | 129.2 commits/s | 12,918 | 7.43 | 11.25 | 11.78 | 4.0 | |
| WAL+NORMAL autocommit | netvfs | 324.9 | 324.9 | 2.28 | 5.37 | 6.44 | 0.0 | 写 2.26 次、无 fsync（NFS 页缓存） |
| WAL+FULL autocommit | netvfs | 180.1 | 180.1 | 5.51 | 8.92 | 9.68 | 1.0 | |
| WAL+NORMAL+EXCLUSIVE autocommit | netvfs | 131,896 | 133,216 | 0.006 | 0.015 | 0.019 | 0.0 | 纯页缓存，不持久 |
| WAL+NORMAL+EXCLUSIVE batch100 | netvfs | 5,480 commits/s | 548,014 | 0.18 | 0.23 | 0.27 | 0.0 | |
| PERSIST+FULL+EXCL autocommit ps=64K | netvfs | 213.7 | 215.9 | 5.16 | 6.86 | 7.93 | 4.0 | 比 4K 慢 32% |
| PERSIST+FULL+EXCL batch100 ps=64K | netvfs | 152.8 commits/s | 15,281 | 6.07 | 10.18 | 11.77 | 4.0 | 比 4K 多 18% 行，但写入量大得多 |
| DELETE+FULL autocommit | unix | 81.5 | 81.5 | 10.59 | 15.36 | 52.89 | — | 原生 VFS 参考 |
| DELETE+FULL batch100 | unix | 79.5 commits/s | 7,951 | 11.55 | 18.77 | 27.03 | — | 原生 VFS 参考 |
| WAL+NORMAL autocommit | unix | 280.7 | 280.7 | 2.34 | 7.50 | 8.10 | — | 原生 VFS 参考 |

### 可重复性检查（`nfs_quick_v42.json`，3 次中位数）

| 场景 | txn/s 中位（范围） | p50 ms 中位 | 行/s 中位 |
|---|---|---|---|
| DELETE+FULL autocommit | 90.0（77.0–94.8） | 10.38 | 90.0 |
| PERSIST+FULL+EXCLUSIVE autocommit | 223.4（191.9–283.9） | 4.39 | 223.4 |
| DELETE+FULL batch100 | 80.5（74.4–88.9） | 11.83 | 8,049.6 |
| WAL+NORMAL autocommit | 263.6（202.9–329.7） | 4.13 | 263.6 |

## 4. 多库并发与组提交（`nfs_multi.json`，8 线程 × 8 库 × 80 commits）

| 场景 | group | txn/s | p50 ms | p99 ms | syncs 总计 | fsync | syncfs | batches | syncs/txn |
|---|---|---|---|---|---|---|---|---|---|
| PERSIST+FULL | 0 | 116.0 | 60.78 | 160.72 | 1,920 | 1,920 | 0 | 0 | 3.00 |
| PERSIST+FULL | 1 | 144.3 | 55.39 | 81.75 | 1,920 | 0 | 1,479 | 1,479 | 2.31 |
| DELETE+FULL | 0 | 150.7 | 52.03 | 82.26 | 1,920 | 1,920 | 0 | 0 | 3.00 |
| DELETE+FULL | 1 | 135.0 | 58.62 | 92.13 | 1,920 | 0 | 1,518 | 1,518 | 2.37 |
| WAL+NORMAL | 0 | 1,144.7 | 5.23 | 11.67 | 24 | 24 | 0 | 0 | 0.04 |
| WAL+NORMAL | 1 | 885.8 | 6.07 | 17.32 | 24 | 0 | 16 | 16 | 0.03 |

模拟多库组提交（`bench.json`，8 线程 × 8 库）：group=0 serialize=1 65.2 txn/s；group=1 serialize=1 150.4 txn/s；syncs/txn 3.00→0.49。真实 NFS 回环上 500 µs 窗口的合并率低得多（2.3 syncfs/txn），且 `syncfs` 自身代价是 `fsync` 的 4.2 倍，因此收益不稳定 → 默认 `group=0`。

这里“组提交”的范围：`netvfs` 的 `group=1` 只在 VFS 层用 `syncfs(2)` 合并 `xSync` 调用；每个提交仍完整执行一次 SQLite 事务、journal 写入/删除和加锁流程。驱动级组提交（例如 liustack/sqlite 把并发 autocommit 语句合并进一个事务）还能消除每事务的 journal 与锁往返，所以实测收益更大。本次 NFS 结果中 PERSIST 有提升（116→144.3 txn/s，p50 60.8→55.4 ms，p99 160.7→81.8 ms），DELETE 与 WAL 退化。

## 5. 崩溃恢复

- 模拟本地单库（`crash.json`）：DELETE+FULL、PERSIST+FULL、PERSIST+FULL+EXCL、PERSIST+FULL group、WAL+NORMAL、WAL+FULL、WAL+NORMAL group：**每种 5/5 轮通过**。
- 模拟本地多库（`crash_multi.json`）：8 线程 × 8 库，PERSIST FULL 无组提交、PERSIST FULL 组提交、组提交+serialize、WAL NORMAL 组提交：**每种 3/3 轮通过**。
- 真实 NFSv4.2（`nfs_crash.json`）：DELETE、PERSIST、PERSIST+EXCL、WAL NORMAL、WAL FULL、PERSIST group、WAL group：**每种 4/4 轮通过**。
- 验收标准：`PRAGMA integrity_check = ok`，行 id 从 1 连续，所有已 ACK 行存在，最多可见 1 条未打印 ACK 的行（ACK 打印竞态）。只覆盖进程崩溃，不含断电。

## 6. 两个独立 NFS 客户端（`race_*.json`）

| 场景 | 结果 | 完整性 |
|---|---|---|
| DELETE+FULL，两个客户端各并发写 200 行 | A 200/200；B 198/200（id 1000、1001：`OperationalError: disk I/O error`） | `ok`，398 行 |
| WAL+NORMAL，两个客户端各并发写 150 行 | A 150/150；B 在 `PRAGMA journal_mode=WAL` 报 `disk I/O error` | `ok`，150 行 |
| PERSIST+FULL + EXCLUSIVE 持有者（6 s），第二客户端写入 | 第二客户端在 `PRAGMA journal_mode=PERSIST` 被拒：`database is locked` | `ok`，1 行 |

## 7. 挂载参数变体（`nfs_quick_v41.json`、`nfs_quick_noac.json`）

| 场景（中位数） | 4.2 默认（3 次） | 4.1（2 次） | 4.2 + `noac`（2 次） |
|---|---|---|---|
| DELETE+FULL autocommit txn/s | 90.0 | 96.2 | 39.9 |
| PERSIST+FULL+EXCLUSIVE autocommit txn/s | 223.4 | 251.6 | 159.1 |
| DELETE+FULL batch100 行/s | 8,049.6 | 8,761.0 | 2,397.6 |
| WAL+NORMAL autocommit txn/s | 263.6 | 220.5 | 132.8 |

`vers=4.1` ≈ `4.2`；`noac` 只有默认吞吐的 0.4–0.7 倍。`nolock` 未测试（视为不安全而拒绝）。

## 8. 本地热库 + 在线快照（`snapshot.json`）

| 指标（2 s 窗口） | 无快照 | 快照循环（250 ms 等待 + 拷贝） |
|---|---|---|
| 写入提交数 | 52,741（26,369 txn/s） | 64,770（32,381 txn/s） |
| 快照数 | 0 | 7 |
| 快照耗时 mean / max | — | 43.5 / 56.6 ms |
| 最后快照完整性 | — | `ok` |
| 快照滞后 | — | 8,049 行 ≈250 ms 写入量；RPO 最坏观测 ≤307 ms（250 ms 等待 + 最大 56.6 ms 拷贝） |

吞吐差异是运行间噪声（磁盘/调度）；重点是写入方保持本地磁盘速度，而快照以 RPO ≈ 间隔 + 拷贝耗时发布（250 ms + 均值 43.5 ms / 最大 56.6 ms；最坏观测 ≤307 ms）。

## 9. 经典 SQLite 行为套件（`test_classic.json`）

`tests/test_classic.py` 覆盖 ACID 提交/回滚、savepoint 与约束原子性、外键、journal 模式（DELETE/TRUNCATE/PERSIST/WAL）与 WAL CHECKPOINT(TRUNCATE)、integrity/quick check、损坏页检测、在线备份/恢复、并发备份一致性、`VACUUM`/`VACUUM INTO`/8K 页、锁竞争与 `busy_timeout`、EXCLUSIVE 保护、多线程组提交正确性，以及 DELETE/PERSIST/WAL/group 模式的 `kill -9` 恢复。预期全部 PASS；原始报告在 `benchmarks/results/test_classic.json`。

## 10. H1–H14 覆盖情况

| ID | 项目 | 状态 | 证据 |
|---|---|---|---|
| H1 | NFS 基线与策略 | 模拟 + 真实 NFS | DELETE FULL 39.4（模拟）/ 95.8（NFS）；每事务 3 次 fsync + journal + 锁 |
| H2 | 强制 WAL 边界 | 模拟 + 真实 NFS | 单客户端可用（NFS WAL+NORMAL 324.9 txn/s，0 fsync）；双客户端 WAL 失败；不适用于 RWX |
| H3 | synchronous 级别 | 模拟 + 真实 NFS | 已对比 FULL/NORMAL；未测断电 |
| H4 | 批处理 / 组提交 | 已验证 | 批量行吞吐 +92×（模拟）/ +41×（NFS）；组提交仅模拟获益；NFS 上保持关闭 |
| H5 | checkpoint / journal 策略 | 模拟 + 真实 NFS | PERSIST 模拟慢、NFS 快（比 DELETE +52%）；checkpoint 扫描不穷尽 |
| H6 | locking_mode=EXCLUSIVE | 已验证并整合 | 模拟 +48%；NFS PERSIST 145.8→315.1（2.2×），DELETE 95.8→259.6；适配层选项 + E2E 组提交 168.8–175.9→222.0–258.2 turns/s |
| H7 | page_size | 模拟 + 真实 NFS | 64K 对小事务无收益，写放大 |
| H8 | cache/mmap/temp_store | 未做 A/B | 基准中固定 cache_size/temp_store；共享挂载禁用 mmap |
| H9 | busy_timeout / 事务模式 / 多写者 | 部分 + 双客户端竞争 | 已测单写者与冲突；未压测完整并发应用负载 |
| H10 | 本地热库 + 快照 | 原型已验证 | 本地 2.6–3.2 万 txn/s，快照 mean 43.5 ms / max 56.6 ms，完整性 ok，RPO 最坏观测 ≤307 ms（250 ms 间隔 + 拷贝）；未部署 Litestream sidecar |
| H11 | 页帧日志 / 组提交原型 | **已实现并实测（TS）** | `syncfs` 组提交完成；§14 增加页级 delta 流（`DSDELTA1`）、增量组提交 + 定时同步、增量 compaction、虚拟分片规划与有界页缓存参考实现；C `shardvfs` 扩展尚未构建 |
| H12 | OpenClaw doctor 路径 | **部分验证（真实二进制）** | OpenClaw 2026.10.9：`doctor --json`（36 项检查，3 个 advisory warning）、`doctor --session-sqlite inspect`（421 MB agent 库 `integrityCheck=ok`）、Gateway WS `health`/`sessions.list`/`chat.history` 与冷重启在本地 XFS 和 NFSv4.2 PVC 均通过（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18）；netvfs shim 接入真实 Gateway 仍受多句柄并发限制 |
| H13 | 多客户端故障模式 | 真实 NFS 双客户端 | DELETE I/O 错误；WAL 第二客户端失败；EXCLUSIVE 拒绝；OpenClaw 拒绝 SSHFS |
| H14 | NFS 挂载参数 | 部分真实 NFS | 4.1≈4.2，`noac` 慢；`nolock` 未测/拒绝 |

## 11. OpenClaw 风格端到端负载（容器回环参考）

`drivers/ts-sqlite/bench/openclaw-e2e.ts`（真实 NFSv4.2 回环，三次顺序运行，原始文件 `drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`）：共享 state 库 + 4 个 per-agent 库，800 会话 × 20 条消息；计时阶段为启动（打开 5 库 + `quick_check`）、历史读取（最近会话 + 最近 50 条消息 × 100）、120 个 turn（每 turn 4 条 state + 2 条 agent 语句，8 并发异步）、15 次历史删除（每事务 5 个会话及其消息）。归档的回环结果标签把直连 NFS 全栈场景记作“Ported 1+1+1 on NFS”；当前术语中 `1+1+1` 只指 §12 的全优化累加组合。本地热库形态额外运行独立快照 sidecar，每 250 ms 把 5 个库快照到 NFS。

“原版 OpenClaw NFS 基线”指沿用 OpenClaw 对网络文件系统的默认策略：`journal_mode=DELETE`、`synchronous=FULL`，使用同步 `DatabaseSync`，不启用驱动组提交，也不加载 `netvfs.so`；它是本表同一 E2E 单连接同步负载的对照。单连接 NFS 基准（`benchmarks/results/nfs_single.json`）单独记录原生 sqlite3 单连接 autocommit 的 `txn/s`。

| 场景 | 启动 ms | 历史读取 p50 ms | Turns/s（p50 ms） | 删除事务均值 ms |
|---|---|---|---|---|
| 原版 OpenClaw NFS 基线：DELETE+FULL，同步 `DatabaseSync`（无组提交/扩展） | 6.1–8.7 | 0.089–0.159 | 13.6–14.8（66–70） | 13.0–14.6 |
| 移植 NFS：PERSIST+FULL 同步 | 22.5–26.9 | 2.277–2.413 | 18.5–20.4（47–52） | 11.0–13.2 |
| 移植 NFS：PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache` 同步 | 6.6–9.4 | 0.061–0.110 | 32.0–36.2（26–29） | 8.1–10.8 |
| 移植 NFS：PERSIST+FULL + TS 驱动组提交 | 21.9–26.7 | 2.422–2.542 | 168.8–175.9（44–45） | 13.7–16.5 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 + EXCLUSIVE | 21.2–22.6 | 0.064–0.116 | 222.0–258.2（29–32） | 9.2–12.0 |
| 移植直连 NFS 全栈：PERSIST+FULL + 驱动组提交 + EXCLUSIVE + netvfs `journal_cache` | 6.5–7.1 | 0.060–0.063 | **245.0–261.6**（30–32） | 10.2–14.4 |
| 本地热库 WAL+NORMAL + 快照 sidecar 到 NFS | 6.2–6.7 | 0.065–0.070 | **1,817.8–1,975.5**（0.09） | 0.24–0.25 |
| 本地 WAL 参考（RWO） | 6.2–7.1 | 0.065–0.079 | 2,284.3–2,776.8（0.08–0.09） | 0.24–0.36 |

- PERSIST 读取惩罚根因：PERSIST 保留清零的 `-journal`，SQLite 每个读事务/打开连接都需打开并读取 journal 头检查热 journal。探针：读取 p50 DELETE 0.010 ms vs PERSIST 1.037 ms；同一连接删除 journal 后 1.025 → 0.010 ms；打开 + `quick_check` 平均 0.27 vs 2.7 ms/库。
- 移植栈修复：`lockingMode: "EXCLUSIVE"`（适配层 PRAGMA，事务间保持锁）把同步 turns 提到 32.0–36.2、组提交 turns 提到 222.0–258.2，读取 p50 降到 0.06–0.12 ms，但启动仍需每库一次探测（21–23 ms）。`netvfs journal_cache=1` 缓存已观察到的冷 journal 头并跳过 `xAccess` 探测（计数器每次运行同步 10 次、组提交 20 次 skip），把启动恢复到 6.5–9.4 ms、读取 p50 降到 0.06 ms。直连 NFS 全栈在各阶段达到或超过原版（容器回环下 turns 245.0–261.6/s，约 17–19×；§12 跨节点 k3s PVC 的结果不同：驱动组提交中位 465.2，组提交 + `EXCLUSIVE` 中位 687.1（约 8.6×），直连 NFS 全优化中位 603.5（约 7.5×）；累加本地热库的 1+1+1 全优化叠加中位 2,518.2（约 31×）），直连 NFS 路径保持 NFS FULL 持久性。
- 两项优化都假设单写者、每库单连接；新进程对每个库仍执行一次真实热 journal 探测，之后才使用内存缓存。子进程 `kill -9` 测试中未掩盖热 journal（回滚成功、`integrity_check=ok`）。
- 快照 sidecar（5 库，三次运行）：均值 88.9–113.1 ms / 最大 90.7–133.9 ms 每轮；最新快照 `integrity_check=ok`。250 ms 间隔下多库 Pod 丢失 RPO 上界约 250 ms + 单轮（~340–400 ms）。这是访问模式模拟，不是 OpenClaw 二进制实测。

## 12. 跨节点 k3s NFS PVC 验证（Ubuntu server + CentOS worker）

第二次验证在 k3s 的两个节点上运行同一个 `openclaw-e2e.ts` 负载：k3s v1.30.5 server 位于 Ubuntu 24.04（`10.254.254.105`），CentOS Stream 9 worker `k3s-103`（`10.254.254.103`）。NFS 服务端运行在 Ubuntu 节点的特权 host-network 容器中（`itsthenetwork/nfs-server-alpine`，导出 `/shared`，`fsid=0`、`sync`、`no_root_squash`）；静态 PV/PVC 通过 NFSv4.2（`10.254.254.105:/`，`vers=4.2,hard,timeo=600,retrans=2`）挂载到固定调度在 CentOS worker 的 Pod。Pod 的 `/proc/mounts` 确认 `nfs4 ... clientaddr=10.254.254.103 ... addr=10.254.254.105`。Node 24.14.0、SQLite 3.51.2、800 会话×20 消息；**连续 8 次运行**（`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`）。所有场景以 `integrity_check=ok` 与 725 会话 / 14,590 消息结束。运行间吞吐有波动（主机/网络抖动），表格给出 8 次的最小–最大与中位数；倍率以本组基线中位（80.3 turns/s）为分母。`1+1+1` 表示全部兼容优化项累加的最终组合：本地热库 `WAL+NORMAL` + 驱动组提交（`windowMs=0`）+ `netvfs.so` + 250 ms 快照 sidecar（不启用 `EXCLUSIVE`，因为它会阻塞快照读连接）。

| 场景 | 启动 ms | 历史读取 p50 ms | Turns/s（最小–最大；中位） | 相对原版（中位） | 删除事务均值 ms |
|---|---|---|---|---|---|
| 原版 OpenClaw NFS 基线：DELETE+FULL，同步 `DatabaseSync`（无组提交/扩展） | 5.8–8.8 | 0.091–0.164 | 34.3–114.6；80.3 | 1× | 2.2–7.3 |
| 移植 NFS：PERSIST+FULL 同步 | 7.3–20.7 | 0.161–0.270 | 42.5–77.2；51.1 | ~0.64× | 2.1–3.3 |
| 移植 NFS：PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache` 同步 | 6.3–10.2 | 0.061–0.097 | 87.7–130.2；102.2 | ~1.3× | 1.4–5.9 |
| 移植 NFS：PERSIST+FULL + TS 驱动组提交 | 7.4–15.1 | 0.160–0.230 | 161.9–688.5；465.2 | ~5.8× | 4.3–14.3 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 + EXCLUSIVE | 6.4–10.1 | 0.061–0.116 | 425.7–1090.6；687.1 | ~8.6× | 3.7–6.7 |
| 移植直连 NFS 全优化：PERSIST+FULL + 驱动组提交 + EXCLUSIVE + netvfs `journal_cache` | 6.5–10.7 | 0.059–0.110 | 425.3–1000.5；603.5 | ~7.5× | 3.8–6.4 |
| 本地热库 WAL+NORMAL + 250 ms 快照 sidecar 到 NFS（同步驱动） | 6.1–8.9 | 0.067–0.078 | 1,706.8–2,357.6；2,102.2 | ~26× | 0.2–0.4 |
| **移植 1+1+1 全优化叠加：本地热库 WAL+NORMAL + 驱动组提交（`windowMs=0`）+ netvfs 扩展 + 250 ms 快照 sidecar** | **6.8–7.2** | **0.067–0.071** | **2,332.2–2,765.9；2,518.2** | **~31×** | **1.4–1.6** |
| 本地 WAL 参考（RWO） | 6.3–7.8 | 0.069–0.083 | 1,496.3–3,525.9；3,418.6 | ~43× | 0.2–0.3 |

- 该路径运行间波动较大。原版基线本身范围 34.3–114.6 turns/s（中位 80.3），所以中位倍率只是近似。组提交 + `EXCLUSIVE` 中位 687.1 turns/s（425.7–1090.6）；直连 NFS 全优化中位 603.5（425.3–1000.5），在该环境下启用组提交后 `journal_cache` 没有稳定增量吞吐。
- 同步 `PERSIST+FULL` 读取 p50 为 0.161–0.270 ms（原版 0.091–0.164 ms），启动 7.3–20.7 ms。加 `EXCLUSIVE` + `journal_cache` 后读取 p50 回到 0.061–0.097 ms，中位 102.2 turns/s（约 1.3×）；仅 PERSIST 对吞吐无帮助。
- 驱动组提交是直连 NFS 的主要收益：中位 465.2 turns/s（约 5.8× 原版）；组提交 + `EXCLUSIVE` 中位 687.1（约 8.6×）。容器回环的直连 NFS 全栈结果（245–261.6 turns/s vs 原版 13.6–14.8，约 17–19×）不能当作通用倍数。
- 本地热库 + 快照达到 1,706.8–2,357.6 turns/s（中位 2,102.2，约 26× 原版中位）。快照 sidecar 5 库周期：均值 33.6–119.2 ms / 最大 36.0–120.4 ms（中位 49.0 / 51.5 ms）。Pod 丢失 RPO ≈ 250 ms + 单轮：中位上界约 300 ms，最坏观测上界约 370 ms。
- 全部优化项累加的 `1+1+1` 组合（本地热库 + 组提交 `windowMs=0` + `netvfs.so` + 快照）达到 2,332.2–2,765.9 turns/s（中位 2,518.2，约 31× 原版中位；约为仅本地热库的 1.2×）。快照 sidecar 周期：均值 34.6–76.6 ms / 最大 36.7–120.2 ms（中位 50.8 / 54.7 ms）；Pod 丢失 RPO 中位上界约 305 ms，最坏观测上界约 370 ms。使用默认 2 ms 组提交窗口时同一本地组合更慢（另一组 8 次运行中位约 1,585 turns/s），因此本地存储使用 `windowMs=0`。`EXCLUSIVE` 与快照 sidecar 读连接不兼容，`journal_cache` 在 WAL 下无作用。
- 无快照本地 WAL（RWO 参考）为 1,496.3–3,525.9 turns/s（中位 3,418.6，约 43×），但没有 PVC 快照。
- 同一跨节点 PVC 上单连接 Node `DatabaseSync` autocommit 诊断（100 次单行提交，3 次运行中位）：DELETE+FULL 675 txn/s（p50 1.42 ms），PERSIST+FULL 856（1.15 ms），PERSIST+FULL+EXCLUSIVE 1,728（0.57 ms），PERSIST+NORMAL+EXCLUSIVE 2,168（0.45 ms）。绝对数字仍依赖环境。
- 这些数字仍不能与 WSL 设计文档（`openclaw-sqlite-hot-nfs-s3-io-optimization-design.md`）直接横比：该实验使用 veth 上的 tmpfs NFS 导出，`nfs_direct_*` 报告单行/混合操作 `tps`（hotstore 数字来自本地热库 + 异步 WAL 架构）。本仓库实现的是 NFS 直连优化与本地热库快照原型；§14 新增 TS 驱动的增量 delta 流运行时（本机文件系统验证，本轮未做 NFS 实测）。

## 13. 后续验证项

- **LSM / 日志结构会话存储**：候选后续项（尚未实现或实测）。假设：会话/消息以追加写为主，memtable + WAL + 后台 compaction 可避免每 turn 的 B-tree 页更新与 rollback journal 抖动，可能提高会话写入吞吐。必须验证：NFS 上 compaction 写放大与 fsync 突发、提交 p50/p99 与 SQLite PERSIST/组提交对比、启动/恢复耗时、最近会话/历史 range 扫描（二级索引）、删除/tombstone 的空间回收、快照/备份一致性、NFS 单写者与锁行为。使用同一个 `openclaw-e2e.ts` 的启动、历史读取、turn、删除阶段，对比 SQLite PERSIST/组提交与本地热库快照。
- **真实 OpenClaw 二进制端到端**：[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18 已在本地 XFS 与 NFSv4.2 PVC 上完成 `openclaw doctor`、`--session-sqlite inspect`、Gateway WS `health`/`sessions.list`/`chat.history` 与冷重启持久性（H12）；持续并发 turn 负载、快照恢复演练与 netvfs shim 多句柄接入仍待完成。
- **把 OpenClaw 写调用点接入 TS 组提交驱动**：修改实际 Kysely/sqlite 封装，验证事务语义后重跑 E2E。
- **断电 / NFS 服务端重启 / 跨主机网络**（dm-flakey、服务端重启、网络分区），以及 RWO 块设备（Ceph RBD/Longhorn）延迟与 `group=1` 行为。
- **DeltaStream C 扩展下推 / 大库冷加载**：编译并验证 `shardvfs`（按需取页 VFS + 有界缓存 + 冷热准入 + 启动预取）与扩展内 WAL 捕获路径，使原版 SQLite 驱动无需包装层；在真实 NFS PVC 上验证后台水合、zstd 冷分片压缩、块级分片以及 RPO/崩溃尾部补传（§14，`deltastream.md` §4/§6）。
- **读路径 journal 开销**：根因已确认并在移植栈中缓解（`lockingMode: "EXCLUSIVE"` + `netvfs journal_cache=1`，见 §11）。剩余：进程重启后每个库仍需一次真实 NFS 热 journal 探测（缓存仅进程内）；需在真实 OpenClaw 调用点及其他 NFS 服务端/客户端实现上复测。

## 14. DeltaStream 增量组提交 + 定时增量同步（已实现并实测）

`drivers/ts-sqlite/src/deltastream/` 用“本地 WAL 页捕获 → 页合并 delta（`DSDELTA1`）→ 共享目录不可变 manifest/LATEST”替代定时全量快照，并用统计表驱动虚拟分片/启动预取与增量 compaction。完整设计、下推到 SQLite 扩展的方案与社区可选策略见 [`deltastream.md`](deltastream.md)；原始数据：`drivers/ts-sqlite/bench/results/deltastream-bench.json`（2026-12-22，Node v24.22.2，SQLite 3.53.4，Windows 本机盘；写字节与文件系统无关，延迟仅为本机值）。

负载：OpenClaw 形态 `sessions` + `messages`（240 会话、1400 行 × 2.6 KB 文本、2 个二级索引；基线库 6,070,272 B）；5 个同步窗口 × 3 个组提交波次 × 8 个并发 turn 事务（15 次提交、120 次 turn 写）。旧方案每窗口用只读连接 `VACUUM INTO` 发布一次全量快照。

| 优化项 | 之前 | 之后 | 收益 |
|---|---:|---:|---:|
| 工作负载写入共享目录字节 | 29,986,816 B（全量快照） | **468,865 B**（5 delta + 5 manifest） | **写字节下降 63.96×** |
| 相对逻辑负载字节（194,396 B）的写放大 | 154.26× | **2.41×** | 降低 64.0× |
| 逐提交上传 vs 组提交 + 定时窗口（12 事务） | 12 次上传 / 443,286 B | **3 次上传 / 145,231 B** | **上传 −4×；字节 −3.05×** |
| delta 窗口内页合并 | 71 WAL 帧 → 71 页 | 43 帧 → **27 页** | **1.59×**（5 轮主负载 1.94×） |
| 元数据原子重写（5 窗口） | 5 次快照发布 | 15 次（每段 delta + manifest + LATEST） | **元数据操作 3×**（取舍） |
| 增量 compaction（负载结束后） | 重写全库 6.07 MB | 9 / 47 分片，1,089,860 B | 比全量重写少 5.6× |
| compaction 后恢复读取 | 6,310,040 B（base + 410 KB 链） | 6,071,964 B | 少 238 KB；本机 240.5→133.3 ms |
| 冷加载参考（201 次页访问） | 全量恢复 6,070,272 B | 按需 430–856 KB（64 KB–1 MB 缓存） | 远程读字节少 7–14× |
| 1 MB 缓存预取命中率 | 47.8%（无预取） | **76.6%**（2 个热分片，256 KB） | +28.8 pp；因预取未用页字节 +5.7% |
| 低压力自适应策略 | 固定 2 ms / 64 / 100 ms | 5 窗口后 6.104 ms / 195 / 305 ms | 字节 470,144 vs 468,865（+0.27%，无回退） |
| 冷压缩（合成文本） | 原始 | zstd 分片 10.62×、单页 5.02×（解压 0.032 ms/页） | 仅作为冷层可选策略 |

- 关键注意：本机从 47 个带校验分片全量恢复比复制单个快照慢（240.5 vs 128.8 ms）；大库应避免全量恢复，走分片按需读/后台水合。冷缓存实验是 TS 页级参考模拟（非编译后的 C VFS）；压缩比来自重复合成文本，是上限估计。C `shardvfs` + 扩展内写捕获、后台水合、冷分片压缩、块级分片均为后续可验证选项；其中“原版驱动 + 可加载扩展”的下推方案见 `deltastream.md` §6。
- 测试：`node --test drivers/ts-sqlite/test/deltastream.test.ts` 覆盖二进制格式、WAL 解析/撕裂尾/超大事务、全量恢复、组提交与页合并、checkpoint、compaction 复用、租约 fencing/GC/损坏检测、虚拟分片计划、参考页缓存、策略联动与本地容量背压；`node bench/deltastream-bench.ts` 复现上述数据。

## 限制

- 真实 NFSv4.2 回环实验（§1–§11）使用同主机 Docker 容器；覆盖内核 NFS 服务端/客户端与真实协议路径，但没有物理网络 RTT、服务端重启或网络分区。
- 未做断电注入（`dm-flakey`、虚拟机断电）；`synchronous=NORMAL` 的断电持久性与组提交在断电下的顺序仍未验证。
- 未压测 RWO 块设备（Ceph RBD / Longhorn）；未压测 Litestream sidecar。真实 OpenClaw 二进制验证（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18）覆盖 Gateway WebSocket 的 `health`/`sessions.list`/`chat.history`、`doctor`/`session-sqlite inspect` 与冷重启持久性（本地 XFS 与 NFSv4.2 PVC），未覆盖模型生成写路径的持续并发 turn、断电或故障注入；真实 Gateway 通过 netvfs SnapshotApply shim 的多句柄并发接入仍失败（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3）。
- k3s 验证（§12）是跨节点的：NFSv4.2 服务端运行在 Ubuntu server 节点 `10.254.254.105` 的特权容器中，PV 由 CentOS Stream 9 worker `10.254.254.103` 挂载，Pod 固定调度在该 worker，流量经过物理 `10.254.254.0/24` 网络。覆盖 PV/PVC 与 Pod 挂载路径、内核 NFS 客户端、单容器 NFS 服务端与固定单写者 Pod；服务端重启、网络分区、断电与外部存储仍未验证。
- [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) 中的形态 B sidecar e2e（§22.2–§22.3）覆盖单个 agent 库（421 MB）、WS health/sessions/chat.history、`chat.send` 追加 user 消息、发布 patch 到 NFS、Gateway 正常关闭后的逐字节一致 durable 快照、restore、Gateway 冷重启，以及确定性的 Node 24 正常关闭 WAL unlink 排空；§22.5 的多 agent 运行覆盖 `agents/` 下 22 个库（含运行期动态创建的 subagent/codex-home 库）、五场景同步门禁、stale WAL 尾帧修复与 4 个恢复样本的 `integrity_check=ok`；§25 的真实 OpenClaw 镜像全新 Pod 运行覆盖全局 `state/openclaw.sqlite` 与 `agents/` 动态库的发现、空 durable 自动 seed、发布及空 `/hot` 自动恢复（8 个库，50/50 断言）。仍未覆盖持续模型 turn、多用户并发、掉电、多副本写入、`openclaw.json` 配置同步，以及单库模式等待运行期才出现的本地库。Pod 删除 e2e（§22.4）使用合成 Node 24 应用，覆盖普通容器基线、K8s 1.29+ 原生 sidecar 与有界 drain fallback；SIGKILL/宽限期到期、掉电与持续负载仍未验证。sidecar Docker 镜像本轮未重建/部署到集群；§25 在 Ubuntu Docker 上以挂载的 Linux release 二进制与真实 OpenClaw 镜像验证。
- [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) 中的 S3 k3s 验证（§26）只覆盖合成单库写入器、单个 MinIO 副本与内存/emptyDir 布局；未覆盖真实 OpenClaw/多 agent 多库、托管 S3（TLS、ETag 引号、限流）、链阈值触发的快照续期与 GC 删除、断电/SIGKILL 与并发接管竞争；S3 写入稳定后的内存/CPU 侧车限额仍是按代码缓冲上界推导的起跑值（见 [`sidecar-resource-limits.md`](sidecar-resource-limits.md)「不同写负载下的 limit 推荐值」）。
- 所有绝对吞吐数字都依赖本主机/磁盘，不能直接当作生产存储的容量规划数据。
