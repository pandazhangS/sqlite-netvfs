# 验证报告

[English](../validation-report.md) | **简体中文**

所有数字均来自 `scripts/` 中的脚本与 `benchmarks/results/` 中的原始 JSON。两套环境：

1. **延迟注入配置**（单主机，`netvfs` 注入每次操作延迟）：`sync_us=5000`、`meta_us=1000`、`write_us=10`、`lock_us=200`、`window_us=500`。
2. **真实 NFSv4.2 回环**（Ubuntu 主机，共享宿主机内核的 Docker 容器）：`nfs-server` 导出 `/export`（`rw,sync,no_subtree_check,fsid=0,no_root_squash,insecure`），客户端以 `vers=4.2,hard,timeo=600,retrans=2` 挂载，每个客户端独立 netns。同主机回环，不是跨机网络。

主机：Ubuntu 24.04，内核 6.17.0-14-generic，16 vCPU Xeon Gold 5320，62 GiB 内存，`/dev/sda2` ext4；Python 3.12.3 自带 SQLite 3.45.1；gcc 13.3.0。预编译 `netvfs.so` sha256 `6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991`（§21 更新；§20.1 构建为 `02ea41a190269dca6d8b997dc272bd9ae414c8e918a83cd6ab3dd36c29d521f1`，原构建 `5908c528…d7fa3bca`）。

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
| H12 | OpenClaw doctor 路径 | **部分验证（真实二进制）** | OpenClaw 2026.10.9：`doctor --json`（36 项检查，3 个 advisory warning）、`doctor --session-sqlite inspect`（421 MB agent 库 `integrityCheck=ok`）、Gateway WS `health`/`sessions.list`/`chat.history` 与冷重启在本地 XFS 和 NFSv4.2 PVC 均通过（§18）；netvfs shim 接入真实 Gateway 仍受多句柄并发限制 |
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
- **真实 OpenClaw 二进制端到端**：§18 已在本地 XFS 与 NFSv4.2 PVC 上完成 `openclaw doctor`、`--session-sqlite inspect`、Gateway WS `health`/`sessions.list`/`chat.history` 与冷重启持久性（H12）；持续并发 turn 负载、快照恢复演练与 netvfs shim 多句柄接入仍待完成。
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

Harness：`bench/openclaw-e2e.ts` 新增 `ported_snapshot_apply_sync` 场景（同步 `DatabaseSync` 调用形态；5 个库；800 会话 × 20 条消息；120 个 turn，每 turn 4 条 state + 2 条 agent 语句；100 次历史读取；15 次删除）。热库放 `/hot`，durable 目录放 `/pvc`；seed 完成后删除本地热目录，使启动阶段测量真实的 NFS 冷恢复。原始数据：`drivers/ts-sqlite/bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`；环境同 §15（k3s 跨节点 NFSv4.2，Node 24.24.0 / SQLite 3.54.1），本次顺序运行了 7 个不依赖 `netvfs.so` 的场景（单次运行；旧场景的 8 次中位区间仍见 §12）。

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

同步门面的限制：`ported_snapshot_apply_sync` 只跑了一次；定时器在主线程同步执行 patch 应用（本次每次约 6 ms），完全不向事件循环让出的同步 turn 循环会把 patch 推迟到 `flush()`/`close()`；OpenClaw 的异步 agent turn 之间天然有间隙；patch 发布已在 §20.2 迁入发布 worker。启动耗时包含 5 次 runtime-ops 建表，`quick_check` 在构造函数内同步执行。未做断电注入。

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

## 18. 真实 OpenClaw 二进制端到端验证：Gateway WebSocket、会话列表与历史消息

§11、§15–§16 使用 OpenClaw 形态的合成负载；本轮在 k3s 实验 Pod `openclaw-quarantine-lab` 中直接运行真实 OpenClaw `2026.10.9 (8b18b55)`（Node `v24.22.2`、SQLite `3.53.4`），验证 Gateway 的 WebSocket 请求路径、`sessions.list` / `chat.history` 功能以及冷重启持久性。同一份状态分别运行在 Pod 本地 XFS（`/hot/oc-stock-state`）与 NFSv4.2 PVC（`/pvc/oc-stock-nfs-state`；`/proc/mounts`：`10.254.254.105:/ /pvc nfs4 rw,relatime,vers=4.2,rsize=1048576,wsize=1048576,hard,proto=tcp,timeo=600,retrans=2,clientaddr=10.254.254.103,local_lock=none,addr=10.254.254.105`）上；agent 库 `openclaw-agent.sqlite` 为 421,224,448 B，state 库约 3.1–3.4 MB。

采集方式：以 `HOME=/hot/ws-lab/home OPENCLAW_STATE_DIR=<state>` 启动 `openclaw gateway run --allow-unconfigured`（`gateway.auth.mode=token`，本地与 NFS 分别使用端口 18789 / 18790），再用 `openclaw gateway call <method> --url ws://127.0.0.1:<port> --token <token> --json` 调用 Gateway 方法。该子命令的 `--url` 即 Gateway WebSocket URL；Gateway 日志记录 `[ws] ⇄ res ✓ health` / `chat.history` 响应。原始响应在 Pod `/hot/oc-stock-*.json` 与 `/hot/oc-stock-nfs-*.json`，汇总归档到 `examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`；可复用探针为 `examples/openclaw-migration/tools/openclaw_gateway_ws_probe.mjs`。

| 运行（state 位置 / 是否冷重启） | `health` | 插件加载/错误 | `sessions.list` | `chat.history` |
|---|---|---|---|---|
| 本地 XFS，初始启动 | `ok=true`，97 ms | 18 / 0 | `count=1`、`totalCount=1`、`hasMore=false`；`key=agent:main:main`、`displayName=Hi`、`sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d` | `totalMessages=1`、`hasMore=false`；`role=user`、`content="hi"`、`timestamp=1798010074001`、`sessionId` 同上 |
| 本地 XFS，停止后冷重启 | `ok=true`，1,690 ms | 18 / 0 | 与初始完全相同 | 与初始完全相同 |
| NFSv4.2 PVC，初始启动 | `ok=true`，96 ms | 18 / 0 | 与初始完全相同（`path=/pvc/oc-stock-nfs-state/agents/main/agent/openclaw-agent.sqlite`） | 与初始完全相同 |
| NFSv4.2 PVC，停止后冷重启 | `ok=true`，110 ms | 18 / 0 | 与初始完全相同 | 与初始完全相同 |

结论：真实 OpenClaw 二进制在本地 XFS 与跨节点 NFSv4.2 PVC 上都能启动 Gateway 并响应 WebSocket `health`、`sessions.list`、`chat.history`；同一条会话 `agent:main:main`、`sessionId` 与消息 "hi" 在停止并重启 Gateway 后保持不变，重启持久化路径已通过真实二进制验证。

2026-12-24T02:19Z 用可复用 WS 探针对 NFS Gateway（`ws://127.0.0.1:18790`、state `/pvc/oc-stock-nfs-state`、Gateway pid 10371）复测：`health.ok=true`，插件 18 个 / 0 错误；`sessions.list` 返回 `key=agent:main:main`、`displayName=Hi`、`sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d`；`chat.history` 返回 `role=user`、`content="hi"` 且 `sessionId` 一致。脱敏探针汇总及 doctor、session inspect、stability 证据归档在 `examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`；`openclaw doctor` 为 3 个 advisory warning（仅 loopback 绑定、配置含明文字段、Control UI 资产过期）与 0 个 error。

### 18.1 OpenClaw doctor 与 session SQLite 检查

`openclaw doctor --json` 在本地与 NFS state 上均为 `checksRun=36`、`checksSkipped=30`、`ok=false`，只有 3 个 advisory warning：`core/doctor/node-hosting-preconditions`（Gateway 仅绑定 loopback）、`core/doctor/security`（`openclaw.json` 含明文字段）、`core/doctor/ui-protocol-freshness`（Control UI 资产与当前 Gateway 构建不一致），没有数据库错误。`openclaw doctor --session-sqlite inspect --session-sqlite-all-agents --json` 在两处均返回 `integrityCheck=ok`、`dbSizeBytes=421224448`、`sqliteEntries=1`、`issues=[]`、`sessionId` 一致（events=2）。这补齐了 H12 的真实二进制路径（advisory warning 属实验配置，不是 SQLite 故障）。

### 18.2 NFS 冷迁移注意：不要把 WAL 模式库原样拷到 NFS

首次把本地 state 目录复制到 NFS 后直接启动 Gateway，启动失败：`Startup failed: required secrets are unavailable. Error: database is locked`（stability bundle `/pvc/oc-stock-nfs-state/logs/stability/openclaw-stability-2026-12-24T01-34-07-408Z-9617-gateway.startup_failed.json`）。检查发现 state 与 agent 库仍是本地运行时留下的 `journal_mode=wal`（且带有/拷贝了 `-shm`/`-wal`）。对两个库执行 `PRAGMA journal_mode=DELETE` 并移除陈旧 `-shm` 后，真实 Gateway 在 NFSv4.2 PVC 上正常启动并完成上述 WS/重启验证（此后库保持 rollback 策略，目录中无 `-shm`/`-wal`）。操作含义：迁移到 NFS 前先停止写者，用 SQLite Online Backup API / `VACUUM INTO` / `sqlite3_rsync` 生成目标库，或在停机下显式切回 `DELETE` 并清理 sidecar；不要只做文件拷贝。

### 18.3 与 netvfs SnapshotApply 驱动接入的差距（未通过）

本轮还尝试用 Node preload 拦截 `node:sqlite`，把 OpenClaw 的 state/agent 库（state `/hot/oc-netvfs-local/state/state/openclaw.sqlite` → durable `/pvc/oc-netvfs-durable-2/state`）路由到 `openOpenClawSnapshotApplyDatabaseSync`，让真实 Gateway 直接使用 SnapshotApply。两次尝试均失败：

- 默认 `verifyRestore`：第二个打开的 `quick_check` 失败，`snapshot restore quick_check failed: *** in database main *** tree 46 page 46 / tree 48 page 48 / tree 49 page 49: unable to get the page. error code=522`（SQLITE_IOERR_READ）；stability bundle 为 `/hot/oc-netvfs-local/state/logs/stability/openclaw-stability-2026-12-24T01-17-59-439Z-7433-gateway.startup_failed.json`。
- 关闭 `verifyRestore`：Gateway 仍失败于 `[state/db] Shared-state WAL maintenance failed error="disk I/O error"` 与 `SqliteIntegrityError: SQLite integrity_check failed for /hot/oc-netvfs-local/state/state/openclaw.sqlite: disk I/O error`；stability bundle 为 `...-01-20-56-251Z-7693-gateway.startup_failed.json`。

日志显示根因：真实 OpenClaw 会在同一时刻从多个 worker 线程/子进程打开同一个 state 库（`sqlite-store.worker.js`、`sqlite-readonly-location.worker.js`、`openclaw-state-ownership.worker.js`、`gateway-state-owner-heartbeat.worker.js` 等），并保持原生只读 `DatabaseSync` 连接；当前 preload 的 `shared` 注册表是 per-thread 的（`globalThis` 在线程间隔离），且只包装读写连接。每次读写打开可能执行全量 restore（覆盖本地库并 unlink `-wal`/`-shm`），与存活的只读/写句柄竞争；clean-close marker 又要求 `-wal` 为空，而只读连接可阻止 WAL 被清空，导致下一次打开反复全量恢复。修复需要进程/Pod 级单写者与句柄复用（所有读写/只读句柄共享一个 owner，restore 在无其他句柄时串行执行，marker 允许 reader 持有非空 WAL），见 [`extension-capabilities.md`](extension-capabilities.md) §3 的 P0 项，Pod 部署前提与接入 schema 见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)；在有该机制前，真实 OpenClaw 的嵌入式 SnapshotApply 接入不计为已验证。§15–§16 的 OpenClaw 形态 harness 结果仍有效，但与本节的真实二进制基线分属不同验证层。

后续（v0.2.5）：嵌入式形态 A 的上述限制仍在；未修改的 Gateway 改由部署形态 B——独立的原生 Rust 发布 sidecar（`sidecar/`）——支持，应用在本地热库上保留标准 SQLite 句柄，并已在 §22.2–§22.3 通过真实 OpenClaw 2026.10.9 k3s 端到端（agent 库、WS 探针、正常关闭 WAL unlink、restore）。面向嵌入式形态 A 的进程/Pod 级 handle broker 仍未实现。

## 19. 增量同步多业务场景稳定性与主线程饿死下的租约心跳（2026-12-24）

### 19.1 七场景稳定性 harness

`drivers/ts-sqlite/bench/incremental-sync-stability.ts` 对两种增量实现（`SnapshotApplySyncDatabase` 与 `DeltaStreamDatabase`）运行 7 个业务场景：`session_chat_lifecycle`（会话创建/更新、历史读取、删除）、`burst_turns`（200 个快速 turn 并穿插读）、`large_payload_messages`（24 条 48 KiB 消息）、`long_import_transaction`（单事务导入 150 个会话 / 1,200 条消息，随后 30 个 turn）、`burst_idle_resume`（写入、flush、空闲超过 stall 阈值后恢复）、`read_heavy_dashboard`（300 次历史/聚合混合读并周期写入）与 `durable_fault_stall_recovery`（把 durable 发布目标替换成普通文件，观察 stall 回调与 `ERR_SYNC_STALE` 写拒绝，恢复目标后用 `flush()` 恢复并继续写）。每轮使用全新的本地与 durable 目录，`syncStallTimeoutMs=1000`；结束后关闭并在新本地路径从 durable 重开，对比行数、`sessions`/`messages`/`meta` 的 SHA-256 digest 与 `PRAGMA integrity_check`。

| 环境 | 结果文件 | 通过 | 非故障场景 stall / 回调 | 故障场景 | 重开 digest + 完整性 |
|---|---|---|---|---|---|
| 本地 Windows（Node 24.14.0） | `bench/results/incremental-stability-local.json` | 14 / 14 | 0 / 0 | 每类 1 次 stall + 1 次回调；被阻断写抛 `ERR_SYNC_STALE`；`flush()` 后恢复 | 一致 / `ok` |
| k3s Pod `/hot`（本地 XFS） | `bench/results/incremental-stability-k3s-hot.json` | 14 / 14 | 0 / 0 | 同上 | 一致 / `ok` |
| k3s Pod `/pvc`（NFSv4.2 PVC） | `bench/results/incremental-stability-k3s-pvc.json` | 14 / 14 | 0 / 0 | 同上 | 一致 / `ok` |

非故障场景全部健康且看门狗零事件；观测到的最大 pending 时间为本地 577 ms、`/hot` 33 ms、`/pvc` 151 ms（均低于 1 s 阈值）。故障场景中看门狗在约 1 s 触发（`maxObservedPendingMs` 990–1,114 ms），被阻断的事务以 `ERR_SYNC_STALE` 失败且未改动本地行；恢复目标后 `flush()` 清除 stall，后续写入与重开对比全部通过。耗时（k3s `/hot` 每场景 214–1,784 ms，`/pvc` 194–1,994 ms）包含策略窗口，不是吞吐对比。harness 曾把 `long_import_transaction` 预期消息数写成 1,230；两种实现实际都产出正确的 1,290，已在正式记录前修正预期值。

### 19.2 租约续期移出主线程（心跳 worker）

内部验证发现：繁忙的同步 Gateway 负载下，主线程租约续期 tick 可能被饿死超过 `leaseTtlMs`，使健康写者的租约过期并被 fence。现在三类增量库在 `acquireLease()` 后都会启动 `LeaseHeartbeat`（`src/deltastream/lease-heartbeat.ts` + `lease-heartbeat-worker.ts`）：worker 线程每 `max(100, ttl/3)` ms 续期 `owner.json`，用 `SharedArrayBuffer` 传递 `STOP`/`DONE`/`LOST`/`LOST_REASON`。写入口同步检查 `fenced` 并用 `Atomics.load(LOST)` 读取丢失标志（不依赖事件循环），必要时内联续期；租约确实丢失时，下一次写在修改本地库前以 `ERR_FENCED`（带原因）拒绝。`close()` 在最终 flush/发布期间保持心跳，在 `finally` 停止 worker，只有确认 worker 退出后才释放 `owner.json`，避免停止后又把租约写回来。

`test/lease-heartbeat.test.ts`（6/6）覆盖三类库：用 `Atomics.wait` 阻塞主线程 2.8 s（TTL 2 s），worker 仍保持租约且竞争者得到 `ERR_LEASE_HELD`；抢占 `owner.json` 后阻塞 1.5 s，不经过任何事件循环回合，紧接的下一次写即以 `ERR_FENCED`（`reason=owner_changed`）拒绝且本地无变化；close 只释放自己的租约且之后不复活 `owner.json`。当轮驱动全量测试 66 项：62 通过、4 跳过（需要 netvfs/shardvfs `.so`）、0 失败；`npm run typecheck` 通过；加入发布 worker 后的最新全量结果见 §20.2。

限制：NFS 系统调用若进入不可中断挂起，主线程与 worker 都无法续期，租约仍会过期并触发 fencing，需要配合进程/Pod 级健康检查与重启。心跳在打开期间每 `ttl/3` 增加一次小文件 `owner.json` 原子写 + fsync（默认 TTL 10 s）；`SnapshotApplySyncDatabase` 的 patch 发布当时仍运行在主线程定时器上，已在 §20.2 迁入 worker。

## 20. C 扩展 P0 能力与增量发布 worker（2026-12-24）

### 20.1 页校验、故障注入与直方图（C 扩展）

`src/netvfs.c` 吸收社区 `cksumvfs` / `vfsstat` / `test_vfs` 的 P0 能力：

- **延迟直方图**：`timing=1` 时对 read/write/sync/truncate/lock/unlock/open/delete/access 9 类 op 记录 32 个固定桶的纳秒直方图（min/p50/p99/max/count/sum，固定存储无动态分配）；`netvfs_hist()` 返回 JSON，`netvfs_reset()` 清零；`netvfs_stats()` 的 `cfg` 增加 `timing`/`page_checksum` 并返回 `fault` 状态。
- **故障注入**：`netvfs_fault(op, after, kind[, count[, path_suffix]])` 对匹配 op（可再按路径后缀过滤）跳过 `after` 次后注入 `count` 次 `eio`/`enospc`/`short_read`/`short_write`/`torn_write`；`netvfs_fault('status')`/`('off')` 查询与解除，注入计数进入 `netvfs_stats().fault` 与 `cnt`。
- **页校验**：`netvfs_reserve_bytes([schema])` 通过 `sqlite3_file_control(... SQLITE_FCNTL_RESERVE_BYTES ...)` 将数据库保留字节设为 8（SQLite 3.45.1 无 `PRAGMA reserve_bytes`）；仅当 DB 页头 byte20==8 时，满页写在页尾写入 CRC32C + `NFCK`（x86_64 上运行时派发 SSE4.2 硬件指令，其余情况回退 slice-by-8 表查，见 §21.1），`page_checksum=1` 时满页读校验失败返回 `SQLITE_IOERR_DATA`（`page_checksum=0` 可用于取证读），非校验数据库计入 `page_checks_skipped`。

实测（Ubuntu 24.04，SQLite 3.45.1，`/tmp/nvbuild`）：`make test-vfs-features` 9/9 通过，覆盖直方图、配置、5 类故障注入、直写与 WAL 模式页校验及单字节损坏检测；`make test-smoke` OK，`make test-classic` 11/11 通过；`make test` 已包含 `test-vfs-features`。仓库预编译 `netvfs.so` 更新为同源构建（§21 优化后的 sha256 见文首）。限制：CRC32C 已使用 x86_64 SSE4.2 运行时派发与 slice-by-8 回退（未用 xxh3）；校验仅覆盖 SQLite 显式使用 reserve bytes 的整页写；故障注入与配置为进程级全局状态，仅用于验证环境。

### 20.2 增量发布 worker（同步与异步 SnapshotApply）

此前 `SnapshotApplySyncDatabase` 的 WAL 捕获/patch 发布运行在主线程定时器，`SnapshotApplyDatabase` 虽为异步 API 也在主线程 tick 中捕获并应用 patch；主线程被同步代码阻塞时，发布被推迟到 `flush()`/`close()`，数据未同步窗口与租约/watchdog 风险扩大。现抽出共享 `PublisherWorkerHost`（`src/deltastream/snapshot-publisher-host.ts`），由 `snapshot-publisher-worker.ts` 在独立 worker 线程执行 WAL 帧捕获、页合并、patch journal 原子写、`snapshot.db` 页应用、`state.json` 推进、patch 清理与 usage 统计，并用 `SharedArrayBuffer` 控制块 + `Atomics`（命令/ACK、`FLUSH`/`PAUSE`/`RESUME`/`STOP`、写入代数 `SP_WRITE_GEN`/`SP_SYNCED_GEN`、fenced/错误文本、`NEED_CHECKPOINT`/`BACKPRESSURED`）与主线程同步，不依赖事件循环；telemetry 通过 `MessageChannel` 合并到 metrics/runtime-ops。主线程在写入口、`flush()`、`checkpointLocal()`、`getState()`/`stats()` 等位置同步共享状态；租约 fencing 仍由 worker 内 `verifyFence` 与写入口 `assertLeaseForWrite()` 双重检查。`checkpointLocal()` 先 flush 并 `PAUSE` worker，再执行 `PRAGMA wal_checkpoint(TRUNCATE)`，随后 `RESUME`。`DeltaStreamDatabase` 的 delta 上传依赖主线程 metrics/manifest，本轮未迁移。

`test/snapshot-publisher-worker.test.ts`（6/6）覆盖同步与异步门面：`Atomics.wait` 阻塞主线程期间 durable `seq` 仍推进、patch 页应用到 `snapshot.db`、计数器合并、关闭重开后行一致；阻塞期间 watchdog 保持健康（pending 清零、stall 0）；抢占 `owner.json` 后 `flush()` 抛 `ERR_FENCED`（`owner_changed`）、后续写被拒且 durable `state.json` 不前进。本地七场景稳定性 harness 已在发布 worker 下重跑：14/14 通过（`bench/results/incremental-stability-local.json`）；其故障目标恢复步骤已适配后台 worker 在恢复期间重建 `patches` 目录（Windows 上会短暂出现 EPERM/EISDIR 并发错误）。驱动全量测试 72 项：68 通过、4 跳过（需要 `netvfs.so` 的 3 项与需要 `shardvfs.so` 的 1 项）、0 失败；`npm run typecheck` 通过。限制：发布 worker 不消除 NFS 系统调用在 worker 内挂起的情况（租约仍会过期并 fence）；异步门面的本地写仍由主线程提交，阻塞主线程期间 worker 只能发布已提交的 WAL 帧。

## 21. 驱动与扩展热路径性能优化（2026-12-24）

对扩展（`src/netvfs.c`）与驱动（`drivers/ts-sqlite/src/deltastream/`）热路径做了一轮有测量的优化，原始结果在 `benchmarks/results/ext-perf-{before,after}.json` 与 `drivers/ts-sqlite/bench/results/metrics-overhead-{before,after}.json`。

### 21.1 C 扩展（`src/netvfs.c`）

- **CRC32C**：x86_64 上用 `pthread_once` + `__builtin_cpu_supports("sse4.2")` 运行时派发到 `__attribute__((target("sse4.2")))` 的硬件 `crc32q` 实现；其他平台或不支持时回退到 8×256 表的 slice-by-8（原为单表逐字节）。标准向量 `0xE3069283` 与 0–70,000 字节抽样在两种实现上均一致。
- **`is_journal` 缓存**：`NetFile.is_journal` 在 `nxOpen` 时按文件名缓存，`nxRead`/`nxWrite`/`nxTruncate` 不再做 `strstr` 判断。
- **写计数去锁**：`nf->writes` 改为 `__atomic_fetch_add(..., __ATOMIC_RELEASE)`，`run_group_batch`/`net_sync` 用 acquire 读取，移除热路径的 `g_mu` 互斥。
- **直方图分桶**：`hist_record` 用 `63 - __builtin_clzll(ns)` 直接算桶。

Benchmark（远程 Ubuntu 24.04，SQLite 3.45.1，`scripts/bench_extension_perf.py --rows 6000 --rounds 5`，WAL 模式，单位 ms，`t0` 为 `timing=0`）：

| 模式 | insert 前 → 后 | scan 前 → 后 | update 前 → 后 |
|---|---:|---:|---:|
| plain_t0 | 55.3 → 58.7 | 7.29 → 6.72 | 13.37 → 12.12 |
| checksum_t0 | 69.1 → 55.1 | 52.05 → 9.30 | 28.21 → 13.27 |

`checksum_t0` 相对 `plain_t0` 的 scan 开销从 +614% 降到 +38%，insert 从 +25% 变为 −6%，update 从 +111% 降到 +9%；`page_checks_written=1,210`、`page_checks_verified=3,612`、`mismatch=0` 优化前后一致。plain 基线在远程共享环境有 ±5–15% 噪声，判断以 checksum 相对 plain 的差值为准。`make netvfs.so` 无警告，`make test-vfs-features` 9/9、`make test-smoke` OK、`make test-classic` 11/11。

### 21.2 TS 驱动（`snapshot-apply-sync.ts` / `snapshot-publisher-host.ts` / `sync-watchdog.ts`）

- `snapshot-apply-sync.ts`：SQL 语句分类改用有界 Map（256 项）的 `classifySqlCached`；Proxy 热方法闭包只解析一次；未启用 metrics/runtime-ops 时跳过 `performance.now()` 与 `recordStatement`；用只读控制块与同步进度的 `workerNeedCheckpoint` 缓存替代每次写调用 `syncWorkerState()`；`applyWorkerSync` 用 `PUBLISHER_COUNTER_KEYS` 循环并调用 `watchdog.noteSuccessIfNewer`。
- `snapshot-publisher-host.ts`：新增 `gate()` / `PublisherGateResult`，用 4 个控制原子加 `nums32` 读取 `SP_SYNCED_GEN`/`SP_LAST_SYNC_OK_AT_MS`，复用单个结果对象，零 BigInt 分配；`sync()` 惰性创建 deltas；`cachedUsage` 未变化时返回 null；导出 `PUBLISHER_COUNTER_KEYS`/`EMPTY_COUNTER_DELTAS`。
- `snapshot-apply.ts` 接入同一套 gate，`sync-watchdog.ts` 新增 `noteSuccessIfNewer`。

Benchmark（本地 Windows，Node 24.14.0，SQLite 3.51.2，`node bench/metrics-overhead.ts --ops 6000 --rounds 3`，`metrics: false`，µs/op）：

| 操作 | 前 | 后 |
|---|---:|---:|
| autocommit write | 72.55 | 57.01 |
| in-transaction write | 9.057 | 2.408 |
| query | 10.761 | 6.054 |
| commit（每事务段） | 18.81 | 11.47 |

临时 probe 在 facade 层测得 `txWrite` 从 10.2 µs/op 降到 5.4 µs/op（原生 driver 约 2.1–2.5 µs/op，`publisher.sync` 单次约 1.0 µs）。本地 Windows 计时噪声较大（同配置波动可达 ±30%），表内为 3 轮中位数，结论以「关闭 metrics 的热路径不再做字符串分类、每写状态同步与重复定时器读取」为准，绝对值只作数量级参考。验证：`npm run typecheck` 通过；`node --test test/*.test.ts` 72 项中 68 通过、4 跳过（原生 `.so`）、0 失败；`bench/incremental-sync-stability.ts` 14/14 通过。

### 21.3 部署前提

Pod 中嵌入属主进程（通常为容器 PID 1）的部署前提、Kubernetes 约束、`state.json`/`owner.json`/`policy.json` 与驱动配置的 schema 形式见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)。形态 B（原生 Rust 发布 sidecar）的 CLI/控制面、资源声明与端到端结果见 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)、[`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 与下文 §22。

## 22. 原生 Rust 发布 sidecar：跨语言互通、Docker 构建与真实 OpenClaw k3s 端到端（2026-12-24）

### 22.1 实现、测试矩阵、MSRV 与容器构建

`sidecar/` 实现形态 B（[`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3）：原生 Rust 发布器（`netvfs-sidecar 0.1.0`，edition 2021，`rust-version = "1.71"`，`Cargo.lock` 为 v3 格式，仅依赖 `serde 1` + `serde_json 1`），提供 `seed`、`run`、`restore`、`ctl` 子命令。磁盘协议与 TS 驱动一致：`.dsp`（`DSDELTA1` + IEEE CRC-32 尾校验——与 `netvfs.so` 页校验的 CRC32C 不同）、`state.json`、`owner.json`/`leases/`、`policy.json`、原子写 + fsync + rename，以及复刻 TS `captureWalChanges` 的 WAL 捕获（pending 跨提交保留、提交边界限额、salt 变化重置链、16,000,000 帧上限）。

| 测试集 | Windows（rustc 1.94.0） | Ubuntu 24.04（rustc 1.98.0） | 覆盖内容 |
|---|---:|---:|---|
| lib 单元测试 | 3 / 3 | 3 / 3 | CRC-32 标准向量、时间/格式辅助 |
| `control_tcp` | 2 / 2 | 2 / 2 | TCP 控制面生命周期与错误回复 |
| `control_unix` | 0（cfg unix） | 2 / 2 | Unix socket 生命周期、不支持的 `tcp:` 前缀拒绝 |
| `ctl_cli` | 6 / 6 | 7 / 7 | `ctl` status/ping/gate/flush/错误/未知命令、`--require-gate`、drain 参数转发 + unix 往返 |
| `dynamic_agents` | 2 / 2 | 2 / 2 | 多 agent 模式动态发现 subagent 库、缺失本地库自动恢复、仅嵌套 codex-home 库 |
| `gate` | 7 / 7 | 7 / 7 | 零库/零写入保持 open、未读 WAL 超窗与 flush 恢复、staged 停滞、多库聚合、stale WAL 尾帧与复用帧槽、fence、ping/live 锁隔离 |
| `golden` | 7 / 7 | 7 / 7 | TS 实现生成的 17 个 WAL fixture 与 delta/state/owner/policy fixture |
| `lease` | 7 / 7 | 8 / 8 | 获取/续期/接管、epoch 递增、同进程域死 PID 回收、fence 原因 |
| `publisher` | 14 / 14 | 14 / 14 | 捕获/flush、恢复、清理、fencing、扩缩、暂停/恢复、损坏 patch 拒绝 |
| `restore` | 2 / 2 | 2 / 2 | 重放未完成 patch + 替换目标并删除 `-wal`/`-shm`；大小不匹配时目标不被改动 |
| `shutdown` | 0（cfg unix） | 5 / 5 | `ctl stop`/SIGTERM 最终排空 + 释放租约、SIGTERM 后 drain 超时继续发布、`ctl drain` quiet/timeout |
| `wal_unlink` | 0（cfg unix） | 2 / 2 | 排空已 unlink 的 WAL fd；SQLite 正常关闭前最后提交仍被发布 |
| **合计** | **50** | **61** | 全部通过，0 失败 |

- **MSRV**：`rustc 1.65.0` 无法构建当前依赖树（`serde_json` → `zmij` 要求 1.71）；`Cargo.toml` 设为 `rust-version = "1.71"`，`Cargo.lock` 改为 v3 格式以被旧 Cargo 解析。上一版 51 项测试用 `cargo vendor` + 目录源覆盖在 `rustc 1.71.0` 完成 release 构建并通过；本轮新增的 gate/dynamic_agents 测试未在 MSRV 1.71.0 重跑。
- **Node 24 互通**（`cargo build` 后运行 `node sidecar/test/node-interop.ts`）：`{"ok":true,"flow":"sidecar-node-interop","seq":5,"db_size":16384,"page_size":4096,"patch_files":["patch-00000005.dsp"],"lease_released":true,"checkpoints_verified":5}`。
- **正常关闭时 WAL 被删除**：Unix 上 sidecar 在 tick 之间保持 `-wal` 文件描述符打开。SQLite 在最后一个连接关闭时 checkpoint 并 unlink `-wal`，follower 发现路径消失后从已 unlink 的 inode 读完剩余已提交帧再释放描述符；新建 WAL 的 salt 不同会触发 chain reset。路径被换成不同 inode（例如测试里的原子 rename）时直接切换到新文件。`tests/wal_unlink.rs` 同时覆盖 follower 与 publisher 回归：`-wal` 被 unlink 前追加的最后一次提交仍发布为 `seq=2`。同一条路径已在 §22.3 的 k3s Pod 内做了端到端验证。
- **Dockerfile**：`sidecar/Dockerfile`（构建阶段 `rust:1.98-slim-bookworm` + `cargo build --release --locked`，运行阶段 `debian:bookworm-slim`，`ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]`）在 Ubuntu Docker 29.6.1 构建成功；镜像 115 MB；`docker run --rm netvfs-sidecar:0.1.0-test --version` 输出 `netvfs-sidecar 0.1.0`。

### 22.2 真实 OpenClaw 2026.10.9 k3s 端到端（形态 B）

Pod `sqlite-dsvfs-lab/openclaw-quarantine-lab`（node `v24.22.2`，OpenClaw `2026.10.9 (8b18b55)`），把 `/hot/ws-lab/{state,home}` 复制到 `/hot/sidecar-e2e`，Gateway 端口 18791，agent 库 `openclaw-agent.sqlite` 为 421,224,448 B。Ubuntu 24.04（rustc 1.98.0）构建的 release sidecar 在 Pod 内运行，本地热卷为 `/hot`，`/pvc/sidecar-e2e/agent-durable` 位于 NFSv4.2 PVC（`--ttl-ms 10000 --tick-interval-ms 20 --flush-interval-ms 100`，控制面 `unix:/tmp/sidecar-e2e.sock`）。

| 步骤 | 命令 / 方法 | 结果 |
|---|---|---|
| Seed | `netvfs-sidecar seed --snapshot <agent db> --durable-dir /pvc/sidecar-e2e/agent-durable --page-size 4096` | 421,224,448 B 复制为 `snapshot.db`，耗时 1,599 ms；`state.json` `seq=0`；`policy.json` 默认值 |
| 启动 sidecar | `run`，租约 token `oc-sidecar-e2e` | `ready` 且 `state.seq=0`；`owner.json` epoch 1、TTL 10,000 ms；`control_listening unix:/tmp/sidecar-e2e.sock` |
| Gateway 启动 + WS 探针 | `openclaw gateway run --allow-unconfigured`；探针 `health`/`sessions.list`/`chat.history` | 启动后约 19 s 监听；探针 `ok=true`（health 1,415.5 ms，18 插件 / 0 错误）；会话 `agent:main:main`、`sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d`；`totalMessages=1`、内容 `"hi"`；sidecar 已发布 `seq=1`（1 个 patch、2 页、8,192 B） |
| 通过 WS 追加消息 | `openclaw gateway call chat.send --params '{"sessionKey":"agent:main:main","message":"sidecar e2e follow-up","idempotencyKey":"sidecar-e2e-followup-1"}'` | `{"runId":"sidecar-e2e-followup-1","status":"started","messageSeq":2}`；实验环境无模型凭据，无 assistant 回复（user 消息已落库） |
| 追加后 WS 探针 | 同一探针，`limit=10` | `totalMessages=2`：`[user "hi", user "sidecar e2e follow-up"]`（第二条时间戳 1798089194448）；sidecar `seq=8`，写入 8 个 patch / 清理 7 个（保留 `patch-00000008.dsp`，41,036 B），应用 88 页，`snapshot_apply_bytes=360,448`，`db_size=421,228,544` |
| 停止 sidecar | `ctl flush`（flushed 0，已追平）后 `ctl stop` | `event=stopped`、`seq=8`、`fenced=false`；`owner.json` 已删除；`claim-1` 保留；`state.json` `updated_at=2026-12-24T05:13:20.211Z` |
| 校验 durable 快照 | Node `node:sqlite` 只读打开 `/pvc/.../snapshot.db` | `PRAGMA integrity_check` → `ok`；SHA-256 `fc8c1c9d347b2937aeb4052b521980736dd39160705f19c7e36b8b09393430ff` |
| 恢复 | 停 Gateway 后执行 `netvfs-sidecar restore --durable-dir /pvc/sidecar-e2e/agent-durable --target <本地 agent 库>` | 1,699 ms；`bytes=421,228,544`，`recovered_patches=0`，删除目标 `-wal`/`-shm`，释放租约；恢复后的本地库 SHA-256 与 durable 快照一致 |
| 冷重启 + WS 探针 | 从恢复后的本地库重启 Gateway，带 session/content 期望运行探针 | 17 s 后监听；探针 `ok=true`，5 项检查全过；`totalMessages=2`，内容 `["hi", "sidecar e2e follow-up"]` |

归档：[`../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`](../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json)（探针摘要、消息、计数、哈希；未记录 Gateway token）。范围与限制：只同步 agent 库，较小的 state 库留在本地 `/hot`；实验环境无模型凭据，`chat.send` 的 run 没有产生 assistant 消息；`flush`/`stop` 与 restore 在 Gateway 停止前完成，正常关闭删除 WAL 的路径由单元/集成测试而非本次运行验证；未覆盖持续模型 turn 负载与掉电；运行后已清理 Pod 内测试目录与二进制。

### 22.3 v0.2.5 发布二进制复跑与正常关闭 WAL unlink 端到端（2026-12-24）

在 Pod 内下载已发布资产 `netvfs-sidecar-0.1.0-linux-x86_64`（SHA-256 `c0f62987…e86379781`），对全新的 `/hot/sidecar-e2e-v3` 与 `/pvc/sidecar-e2e-v3/agent-durable` 复跑（Gateway 端口 18793/18794）。基线 WS 探针 `totalMessages=1`（`"hi"`）；`chat.send` 传入 `message="sidecar e2e compare v3b"`、`idempotencyKey="sidecar-e2e-compare-v3b-1"` 返回 `messageSeq=2`。异步模型请求仍返回 HTTP 403（地区不支持），OpenClaw 追加了一条 `custom` 错误消息；最终历史包含两条 user 消息与该 custom 消息。sidecar 从 `seq=1` 恢复，捕获 12 次提交并写成 9 个 patch（128 页，`snapshot_apply_bytes=524,288`），达到 `seq=10`、`db_size=421,240,832`。SIGTERM 后 Gateway 日志记录 10,515 ms 正常关闭，`-wal` 从 354,352 B 截断为 0 B。`snapshot.db` 与正常关闭后的本地 agent 库逐字节一致（`SHA-256 9b429fbd…ab4d66f5`，102,842 页中 0 页不同）。`restore` 耗时 1,024 ms 且 SHA-256 一致；冷重启后的 Gateway WS 探针 5 项检查全过，`totalMessages=3`。

同一 Pod 内的确定性 Node 24 `node:sqlite` 测试直接覆盖了 unlink 路径：sidecar tick 设为 2,000 ms，应用提交 `row1` 后保持连接打开，让 sidecar 打开 WAL 并捕获 row1；随后提交 `row2` 并调用 `DatabaseSync.close()`，在下一个 tick 前删除了 `-wal`（关闭前 8,272 B）与 `-shm`（`walExists=false`、`shmExists=false`）。sidecar 下一 tick 从已 unlink 的 inode 排空提交（`captured_commits=2`、`patches_written=2`、`seq=2`、2 页）；`restore` 返回 `seed`、`row1`、`row2` 三行且 `integrity_check=ok`。

归档：[`../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`](../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json)。本次复跑替代了前一次“WAL unlink 未在真实运行中验证”的限制；剩余限制为单个 agent 库、无持续模型负载、无并发会话、无掉电验证、未同步 state 库。

### 22.4 Pod 删除终止顺序：sidecar 退出后主容器仍在写（已修复并验证，2026-12-24）

**复现的故障。** Kubernetes 普通容器会并发收到 SIGTERM。按此前推荐的清单（sidecar `preStop: ctl stop`），sidecar 可能在主容器仍处于优雅关闭写入期时退出；这些已提交 WAL 帧随后随 Pod 的 `emptyDir` 一起丢失。旧 `ctl stop` 也会在排空/flush pending WAL 之前返回。下面基线特意用已修复的二进制搭配旧普通容器清单，以把终止顺序问题与最终 flush 修复隔离开。

**修复。** Unix SIGTERM/SIGINT 退出前执行最终 `drain_all_and_flush` + 租约释放；`--drain-timeout-ms`（默认 0，仅最终 flush）、`--drain-quiet-ms`（默认 1000，WAL 缺失/0 字节且无变化后提前结束）、`--finish-timeout-ms`（默认 5000，收尾/回复等待）约束收尾时间。`ctl stop` 与 `ctl drain` 只在最终排空/flush 且释放租约后回复；`ctl drain` 在应用关闭期间持续发布，直到超时或静默窗口（`ctl` 默认 15000/1000 ms）。`status` 含 `draining`；`stopped` 含 `flushed`、`final_flush_ok`、`released`；`drain_complete` 报告 `reason`（`quiet`/`timeout`）、`elapsed_ms`、`seq`、`wal_bytes`。主循环退出前等待最终回复刷新；最终 flush 不会被中途截断，硬边界是 `terminationGracePeriodSeconds`。部署建议：K8s 1.29+ 原生 sidecar（`initContainers` + `restartPolicy: Always`，最后终止）只需默认 drain 超时；普通容器使用 `run --drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` 并用相同预算的 `preStop: ctl ... drain`，同时 `terminationGracePeriodSeconds` 大于 drain + finish + 余量。普通容器不再推荐仅 `preStop: ctl stop`。

**验证。** k3s `v1.30.5+k3s1`（`k3s-103`，namespace `sqlite-dsvfs-lab`，RWX NFS PVC `sqlite-dsvfs-pvc`），`terminationGracePeriodSeconds=30`，`kubectl delete pod --wait=true`。合成 Node 24 应用在 `/hot`（`emptyDir`，`WAL` + `synchronous=NORMAL`）上使用 `node:sqlite` `DatabaseSync`：seed 建 1 行；应用插入 3 条 start 行，收到 SIGTERM 后每 200 ms 写 1 条 shutdown 行、共 24 条（约 4.6 s），再 `DatabaseSync.close()` 删除 `-wal`/`-shm` 并退出 0。sidecar 为 `v0.2.5` 之后工作树的本地 release 构建（SHA-256 `0933f4a314b3acf4bf4e92506386e2f5891333454c334862b917fd5ba8a95076`，非已发布资产）。校验 Pod 在 restore 前确认没有 `owner.json`，将 `snapshot.db` 恢复到独立路径，执行 `PRAGMA integrity_check`，统计行数并比较快照与恢复库 SHA-256。

| 场景 | sidecar 与应用关闭时序 | durable 状态 / 恢复行数 | 快照与恢复校验 | `delete pod` 耗时 |
|---|---|---|---|---:|
| 基线：普通容器 + `preStop: ctl stop` | 应用 SIGTERM `16:51:58.187+08:00`，关闭 `16:52:02.803`；sidecar 于 `16:51:58.215` 停止（早 4,588 ms） | `seq=2`、`flushed=1`、`updated_at=08:51:58.208Z`；24 条 shutdown 行仅持久化 1 条（丢 23 条；总计 5 行 = seed 1 + start 3 + shutdown 1） | 12,288 B，SHA-256 `83c20fbe…b9b7`，`integrity_check=ok`，快照与恢复库一致，恢复前 owner 不存在 | 5,819 ms |
| K8s 1.29+ 原生 sidecar（`initContainers`、`restartPolicy: Always`，无 `preStop`） | 应用 SIGTERM `16:51:23.073+08:00`，关闭 `16:51:27.690`；sidecar 于 `16:51:27.774` 收到信号，`16:51:27.775` 停止（应用关闭后 84 ms） | `seq=25`、`final_flush_ok=true`、`released=true`、`updated_at=08:51:27.716Z`；24/24 条 shutdown 行持久化（总计 28 行，24 个不同 seq） | 12,288 B，SHA-256 `f23ebf63…b12`，`integrity_check=ok`，快照与恢复库一致，恢复前 owner 不存在 | 5,879 ms |
| 普通容器 + 预算 `12000`/`1000`/`5000` ms + `preStop: ctl drain` | 应用 SIGTERM `16:52:32.694+08:00`，关闭 `16:52:37.310`；`drain_complete` `16:52:38.333`（`reason=quiet`、`elapsed_ms=5617`、`wal_bytes=0`），`16:52:38.335` 停止 | `seq=25`、`final_flush_ok=true`、`released=true`、`updated_at=08:52:37.326Z`；24/24 条 shutdown 行持久化（总计 28 行，24 个不同 seq） | 12,288 B，SHA-256 `64cd5ed9…506c`，`integrity_check=ok`，快照与恢复库一致，恢复前 owner 不存在 | 6,419 ms |

Rust 验证：Ubuntu 24.04（rustc 1.98.0）51/51、MSRV 1.71.0 + vendored 依赖 51/51、Windows（rustc 1.94.0）40/40（跳过 5 项仅 Unix 测试）。新增 `sidecar/tests/shutdown.rs`（5/5）覆盖 `ctl stop` 最终 flush/租约释放、SIGTERM 最终 flush、SIGTERM + `--drain-timeout-ms` 在信号后继续写入、`ctl drain` quiet 完成与 `ctl drain` 超时。归档：[`../../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json`](../../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json)。范围：使用合成 Node 24 应用而非 OpenClaw（OpenClaw sidecar 运行见 §22.2–§22.3）；未覆盖 SIGKILL、宽限期到期、断电、持续负载与多副本写入。

### 22.5 同步门禁、动态多 agent 库与 stale WAL 尾帧修复（2026-12-25）

**背景与实现。** OpenClaw `2026.10.9` 的 `agents/<id>/agent/codex-home/` 下会按 agent 动态创建 `state_5/logs_2/goals_1/memories_1/queue_1/thread_history_1.sqlite`，`openclaw agents add <id>` 在 Gateway 运行期间热加载并创建新 agent 的库，首次 `chat.send` 才创建 legacy `openclaw-agent.sqlite` 与 `thread_history_1.sqlite`。只盯固定 `--wal-path` 会漏掉这些库，因此 sidecar 增加多 agent 模式（`run --agents-root DIR --durable-root DIR`）：

- 启动时与每 `--discover-interval-ms`（默认 100，最小 5）递归扫描 `agents/` 下深度 ≤ 8 的 `*.sqlite`/`*.db`，校验 SQLite 文件头后纳入管理；运行期新库在下一次扫描时自动 seed（`seeded_new_agent_db`）并加入聚合门禁。
- legacy `agents/<id>/agent/openclaw-agent.sqlite` → id `<id>`、durable `<durable-root>/<id>`；其它嵌套路径 → id 为相对路径、durable `<durable-root>/.dbs/<relative-path>`。
- 启动时遍历 durable 顶层 legacy 目录与 `.dbs` 递归项，本地缺失的库自动恢复（`restored_missing_local`）。
- `--gate-listen ADDR` 提供 `GET /ready`（门禁开启 200 / 关闭 503，JSON 含 `gate`）与 `GET /live`（始终 200）。每库 `pending_bytes = max(实时未读 WAL 字节, 最近捕获提示) + staged 估算字节`；`pending_bytes>0` 持续超过 `--sync-stall-timeout-ms`（默认 30000）或 `fenced`/`stopping` 时门禁关闭；零库/零写入保持 open。聚合 `reason` 优先级 `stopping` > `fenced` > `sync_stalled` > `pending` > `ok`。`ping`、`gate` 与 HTTP 探针读取无锁快照，不取 publisher 锁；`status` 取 `Shared.dbs` 锁，不用于 liveness。`ctl` 新增 `gate` 命令与 `--require-gate` 断言。
- 门禁是 readiness/Service 信号（主容器 NotReady、从 Service 摘流量），不阻塞未修改应用进程内的本地写入。

**真实 OpenClaw stale WAL 尾帧缺陷与修复。** SQLite 的 `PASSIVE`/`RESTART` checkpoint 不截断 WAL，新 generation 只覆盖前 N 帧，尾部残留旧 salt 的 stale frames（本次真实样本 WAL 1.37 MB，仅 5 帧有效）。旧实现按 `wal_size - cursor` 计算 pending，publisher 捕获到最后一个有效帧后仍把 stale 尾部计为未读，空闲 3 s 后误报 `sync_stalled` 并使主容器 NotReady。修复：`sidecar/src/wal.rs` 新增 `unread_wal_bytes`（解析 WAL 头与游标处 24 字节帧头；`pgno==0` 或帧 salt 与 WAL 头 salt 不一致时返回 0）与 `WalFollower::unread_bytes`（Unix 优先用 held fd，路径被替换时重开）；`publisher.rs` 的 `pending_wal_bytes` 与 `control.rs` 的 `DbGate::live_wal_unread` 改为使用该逻辑，并与 `pending_wal_hint` 取最大值。`tests/gate.rs` 新增 `gate_ignores_stale_wal_tail_and_detects_reused_frame_slots` 回归。

**k3s 实测。** Pod `sqlite-dsvfs-lab/openclaw-sidecar-gate-lab`（node `k3s-103`，IP `10.42.1.11`，`startedAt=2026-12-25T03:10:41Z`，k3s `v1.30.5+k3s1`），OpenClaw `2026.10.9 (8b18b55)`，Node `v24.22.2`。sidecar 为 `v0.2.6` 之后工作树构建（SHA-256 `37d678e74ba234efea87276c9dbaef74ee32da7e55cd7ef3101c71730705b900`，1,352,384 B，rustc 1.98.0），多 agent 模式 `--agents-root=/hot/oc-gate-lab/state/agents --durable-root=/pvc/sidecar-gate-lab/durable --control=tcp:0.0.0.0:19091 --gate-listen=0.0.0.0:19090 --sync-stall-timeout-ms=3000 --ttl-ms=30000 --discover-interval-ms=200 --flush-interval-ms=100`；主容器 readiness 指向 `/ready:19090`，sidecar readiness/liveness 指向 `/live:19090`。

| 场景 | 操作 | 观测结果 |
|---|---|---|
| 1. 库未创建 | agents 目录与 DB 均不存在，等待 4.5 s（> 3 s 窗口） | `/ready` 200、`/live` 200；`ctl --require-gate ping` pid=1 `gate_open=true` pending 0、`heartbeat_age_ms=16`、`db_count=0`；Pod Ready，restarts=0 |
| 2. 主容器暂无写入 | 启动 Gateway，生成 main/helper 各 5 个 codex-home DB；空闲 4.5 s | 发现 10 库并全部 seed（`seq=1`），`pending=0`、gate open；空闲后 `/ready` 200、Pod Ready |
| 3. 动态 subagent 建库 | `openclaw agents add sub2`，再对 main/helper/sub2 执行 `chat.send` | 3 s 内发现 sub2 的 5 个 codex-home DB（共 15）；2 s 内新增 3 个 legacy `openclaw-agent.sqlite`（id `main`/`helper`/`sub2`）与 3 个 `thread_history_1.sqlite`（共 21，加样本库共 22）；durable 映射为顶层 `<id>` 与 `.dbs/<relative>`；gate open、pending 0、`/ready` 200 |
| 4. 正常写入 | 对 main `chat.send`，对 `gate-lab` 样本写 2 行 | main `seq` 8→16（`db_size` 684,032→708,608），`gate-lab` `seq` 1→2（2 次提交合并为 1 个 patch）；gate open、pending 0、`/ready` 200 |
| 5. 发布停滞 | 将 `durable/gate-lab/patches` 改名并 `touch patches`，写 `pubstall-1` | 2 s 内 `/ready` 503、Pod Ready False、主容器 ready=false、sidecar ready=true restarts=0、`/live` 200；`ping` `heartbeat_age_ms=12`、`gate_open=false`；`gate-lab` `pending=4136`（`wal_unread=0`、`staged=4136`）、`unsynced_ms=4084`、`reason=sync_stalled`、`seq` 停在 2；日志 `publish_failed ERR_PATCH_WRITE`（`File exists (os error 17)`）；恢复目录后 1 s 内 `/ready` 200、Pod Ready、`seq=3`、pending 0 |
| 6. 捕获停摆 | `ctl pause` 后写 `capstall-1` | 2 s 内 `/ready` 503、Pod Ready False、主容器 ready=false、sidecar ready=true restarts=0、`/live` 200；`ping` `heartbeat_age_ms=8`、`gate_open=false`；`gate-lab` `pending=4120`（`wal_unread=4120`、`staged=0`）、`unsynced_ms=4113`、`paused=true`、`seq` 停在 3；`ctl resume` 后 1 s 内 `/ready` 200、Pod Ready、`seq=4`、pending 0（resume 同步回复仍可能带 pre-resume pending 快照，下一 tick 恢复） |

结束状态：`status` 22 个库全部 `reason=ok`、`gate_open=true`、pending 0；Pod Ready 2/2、restarts=0、`startedAt` 全程未变；`ctl stop` 返回 `ok=true`、`flushed=0`、`final_flush_ok=true`、`released=true`，22 个库全部释放。

**恢复校验。** 删除 lab Pod 后，在 `openclaw-quarantine-lab` 用同一二进制对 4 个 durable 样本执行 `restore`（`recovered_patches=0`，无残留 sidecar），比较快照与恢复库 SHA-256 并执行 `PRAGMA integrity_check`。样本取自 Pod 删除后的最终 durable：`ctl stop` 后 lab Pod 仍在运行，sidecar 容器按 `restartPolicy: Always` 重启并继续发布 OpenClaw 的后续写入（含重启后重扫 WAL），因此样本 `seq`/大小略高于 stop 时刻（例如 `main` 17→18、`helper/logs_2` 18→20、`gate-lab` 4→5）：

| durable | 恢复目标 | bytes | seq | SHA-256（快照=恢复库） | `integrity_check` |
|---|---|---:|---:|---|---|
| `gate-lab` | `/hot/restore-check-20261225/gate-lab/agent/openclaw-agent.sqlite` | 8,192 | 5 | `6c37ad50…28a61a7` | ok；`notes` 5 行：`seed`、`normal-2`、`normal-1`、`pubstall-1`、`capstall-1` |
| `main` | `/hot/restore-check-20261225/main/agent/openclaw-agent.sqlite` | 708,608 | 18 | `7e15ec66…27827d5` | ok |
| `.dbs/sub2/agent/codex-home/state_5.sqlite` | `/hot/restore-check-20261225/sub2/agent/codex-home/state_5.sqlite` | 278,528 | 5 | `662e9796…d553247` | ok |
| `.dbs/helper/agent/codex-home/logs_2.sqlite` | `/hot/restore-check-20261225/helper/agent/codex-home/logs_2.sqlite` | 581,632 | 20 | `9e70a3e8…db1407de` | ok |

Rust 验证：Ubuntu 24.04（rustc 1.98.0）61/61、Windows（rustc 1.94.0）50/50。新增 `sidecar/tests/gate.rs`（7）与 `sidecar/tests/dynamic_agents.rs`（2），覆盖零库/零写入、未读 WAL 超窗与 flush 恢复、staged 停滞、多库聚合、stale WAL 尾帧与复用帧槽、fence、ping/live 锁隔离，以及动态 subagent 库发现/缺失本地恢复和仅嵌套 codex-home 场景。归档：[`../../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`](../../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json)；清单：[`../../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`](../../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml)。范围：本节运行当时尚未管理全局 `state/openclaw.sqlite`（该缺口已由 §25 补齐并验证）；未覆盖持续模型 turn 负载、SIGKILL/宽限期到期、掉电与多副本写入；运行后已删除 lab Pod 与测试状态。

## 23. k3s 上原生裸库 ↔ SnapshotApply 部署切换的 WebSocket 端到端验证（2026-12-26）

**范围与集成修复。** 将原生迁移提交 `ec53578`（快照内容身份校验、`durableDbPath` 接管、handoff 辅助函数、`shutdownSignals`）与 `7efe09f`（SIGTERM/租约竞争测试稳定化）合并到 `main` 后，在 k3s 实验环境验证。合并暴露出与 §20.2 发布 worker 的集成缺口：`snapshot-publisher-worker.ts` 写 `state.json` 时未带新的 `snapshot` 身份，且 `applyWorkerSync()` 会把内存状态中的身份丢掉，导致干净关闭写出的对齐标记在下次打开时被判 `durable state identity missing`，跳过恢复测试失败。现已让 worker 通过 `snapshotIdentityForPath()` 计算身份（跨 flush 复用 page-1 头缓存）并写入 `state.json`，async/sync 两条 `applyWorkerSync()` 在收到 worker 状态更新后按持久化 `state.json` 刷新 `state.snapshot`。

在 k3s Pod `openclaw-quarantine-lab`（Node `v24.22.2`、SQLite `3.53.4`）中的驱动验证：`node --test test/*.test.ts` 共 **82 tests / 78 pass / 0 fail / 4 skipped**（需要原生 `.so` 的用例），21,136 ms；`snapshot-apply.test.ts` 14/14、`snapshot-apply-sync.test.ts` 19/19；`npm run typecheck` 通过。将仓库内的 Linux x86_64 `netvfs.so`（44,472 B，sha256 `6dda4664…d30ac991`）挂入 Pod 并设置 `NETVFS_SO` 重跑同一套测试：**82 tests / 81 pass / 0 fail / 1 skipped**，21,142 ms，3 项 netvfs 用例（`inline netvfs integration…`、`netvfs inline group=1…`、`netvfs journal_cache…`）全部通过。唯一剩余跳过项是 `sharded mode against the compiled shardvfs extension`；`shardvfs.c`/`shardvfs.so` 在仓库中仅有设计、尚未实现，因此暂时无法补该 `.so`。本地 Windows 运行（无法加载 Linux ELF）保持相同的 4 项跳过。

**WebSocket 端到端环境。** 单副本 `strategy.type: Recreate` 的 Deployment（`native-switch-ws-lab`，`k3s-103`，镜像 `agentteams-harness-openclaw:v1.2.8`，PVC `sqlite-dsvfs-pvc` 以 NFSv4.2 挂载到 `/pvc`，本地热副本用 `emptyDir` 挂 `/hot`）运行一个带 JSON WebSocket 接口的合成 Node 24 应用（ClusterIP Service：`ws://native-switch-ws-lab.sqlite-dsvfs-lab.svc.cluster.local:18820`）。`MODE=native` 用 `node:sqlite` 直接打开 `/pvc/native-switch-20261226/state/state.db`（`journal_mode=PERSIST`、`synchronous=FULL`）；`MODE=snapshot-apply` 使用 `openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/.../state/.snapshot-apply", { durableDbPath: "../state.db", fastLocalPath: true, shutdownSignals: true })`。探针通过 WebSocket 调用 `health`、`chat.send`、`chat.history`。可复用脚本：`examples/k8s/native-switch-ws-app.mjs`、`native-switch-ws-probe.mjs`、`native-switch-handoff-check.mjs`。

| 步骤 | 操作与观察 |
|---|---|
| 1. 原生基线 | 原生 Deployment 就绪；WS 探针 `native-1` 通过（`health.mode=native`，1 条消息）；原生在 20,480 B 的 `state.db` 旁留下 21,032 B `state.db-journal` |
| 2. 切到 SnapshotApply | 对同一 Deployment 应用 `MODE=snapshot-apply`，Pod `...-dkq8q` 被替换为 `...-cpz5c`；应用接管 `state.db`，删除 `state.db-journal`，写出 `seq=0` 且带 `snapshot` 身份（`dev/ino/size/mtime_ns/ctime_ns/change_counter/header_sha256`）的 `state.json`，从 durable 恢复 20,480 B（`restoreInfo.source=durable`、`patches=0`）；WS 探针 `snapshot-apply-1` 返回 `["native-1","snapshot-apply-1"]`，state `seq=1` |
| 3. 活跃租约拦截 | 在 SnapshotApply Pod 持有租约期间运行 `native-switch-handoff-check.mjs`，返回 `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`（`lease_active=true`） |
| 4. 切回原生 | 旧 SnapshotApply Pod 经默认 SIGTERM 处理器干净退出（冲刷 patch、释放租约、写对齐标记）；原生模式 initContainer handoff 校验返回 `ok=true`（`clean SnapshotApply handoff state`、`lease_active=false`、无 durable sidecar）；新 Pod `...-rhx89` 启动，WS 探针 `native-2` 返回 3 条消息（`["native-1","snapshot-apply-1","native-2"]`） |
| 5. 原生写入后重新接管 | 原生 Pod `...-ph764` 留下 21,032 B `state.db-journal`；再次切回 SnapshotApply 后 Pod `...-nkjs2` 刷新快照身份（`change_counter` 3→4、新 `header_sha256`）；WS 探针 `snapshot-apply-2` 返回全部 4 条消息，`seq=2`，清理后仅保留 `patch-00000002.dsp` |
| 6. 再次干净切换 | 原生 initContainer 校验通过（`seq=2`）；WS 探针 `native-3` 返回 5 条消息（`["native-1","snapshot-apply-1","native-2","snapshot-apply-2","native-3"]`）；最终 `PRAGMA integrity_check=ok`、5 行 |
| 7. 副本负向校验 | 在 PVC 的状态副本上：干净副本通过；伪造 pending patch 被拒（`1 pending patch(es) with seq > 2`）；原生改动后的快照被拒（`durable snapshot content differs from the identity recorded in state.json`）；缺少身份被拒（`ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING`）；存在 pending patch 且快照被原生改动时打开 SnapshotApply 抛 `ERR_DURABLE_SNAPSHOT_MODIFIED` |
| 7b. pending patch + 身份不变 WAL 专项 | 新增聚焦回归测试：WAL 模式下的原生写者在 `wal_autocheckpoint=0` 下修改既有页后被 SIGKILL，主库大小、change counter 与头部哈希均保持不变，只有 `state.db-wal`/`-shm` 携带提交。测试先断言打开前主库身份字段未变，再断言存在 pending patch 时打开抛 `ERR_DURABLE_SNAPSHOT_MODIFIED`（`pending_patches=1`），原生 WAL 提交被保留且 pending patch 留给人工恢复。拦截依赖 `resolveDurableSnapshotStartup` 中的 `recovery.recovered` 分支（只要检测/恢复过 sidecar，即使 `sameSnapshotContentIdentity` 仍相等也拒绝 pending 重放），而不仅靠内容身份字段比对。k3s `snapshot-apply.test.ts` 14/14 通过；全量（`NETVFS_SO`）82 tests / 81 pass / 1 skipped |
| 8. 原生 Pod 重启发现 | 原生写入后再删除原生 Pod，长期无条件运行的 initContainer handoff 校验失败（`Init:CrashLoopBackOff`）：原因为 PERSIST 留下的 `durable snapshot has SQLite sidecar files (-wal/-shm/-journal)`；且原生写入后的内容身份与 `state.json` 不一致（步骤 7 已证）。重新应用 SnapshotApply 可接管 5 条消息并刷新身份，之后切回原生 initContainer 再次通过（探针 `10-final-native-clean-handoff.json`）。`docs/migration-runbook.md`、`docs/zh-CN/migration-runbook.md` 与 `examples/k8s/snapshot-apply-switch.yaml` 已改为在切换前用一次性 Job/preflight 执行校验，不再建议长期原生 Deployment 使用无条件 initContainer |

范围：验证对象是真实 k3s Recreate Deployment 生命周期与 NFSv4.2 PVC 上的合成 Node 24 WebSocket 应用（非真实 OpenClaw Gateway；真实 Gateway 内嵌 SnapshotApply 仍受 §18.3 多句柄限制）。k3s WebSocket 端到端本轮未做 SIGKILL/崩溃注入；崩溃恢复与身份冲突由 82 项驱动测试（含 killed native WAL writer 专项回归）及 PVC 副本负向校验覆盖。归档：[`../examples/k8s/results/native-switch-ws-k3s-20261226.json`](../examples/k8s/results/native-switch-ws-k3s-20261226.json)。

## 24. 真实 OpenClaw 镜像端到端：pending patch + 身份不变的 native WAL 提交（2026-12-26）

**环境。** 基于真实 OpenClaw 基础镜像 `higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8@sha256:19253e45…531a3` 构建派生镜像 `sqlite-netvfs-openclaw-lab:e2e-20261226`（镜像 ID `sha256:0ba3b5d3…f5713`；OpenClaw `2026.10.9 (8b18b55)`、Node `v24.22.2`、SQLite `3.53.4`、驱动 `0.2.7`）。运行在 Ubuntu Docker 主机（Docker `29.6.1`，ext4 bind mount，`docker run --init`）：Ubuntu k3s containerd 没有该基础镜像，CentOS k3s worker 根盘仅剩 6.2 GB 放不下 8.1 GB 镜像；所用基础镜像 digest 与 k3s 实验 Pod 镜像一致。Runner（`examples/openclaw-migration/tools/openclaw_native_handoff_e2e.mjs`）以 `OPENCLAW_STATE_DIR=/work/run/durable-state` 启动真实 Gateway；Gateway 停止期间由独立 Node 进程驱动 SnapshotApply（`durableDir=.snapshot-apply`、`durableDbPath=../agents/main/agent/openclaw-agent.sqlite`、`fastLocalPath: true`）；通过 `openclaw gateway call chat.send|chat.history` 走 WebSocket。54 项断言全部通过；归档：[`../../examples/openclaw-migration/results/openclaw-real-image-native-handoff-e2e-20261226.json`](../../examples/openclaw-migration/results/openclaw-real-image-native-handoff-e2e-20261226.json)。

| 步骤 | 操作与观察 |
|---|---|
| 1. 原生基线 | Gateway 13.5 s 到达 `[gateway] ready`；基线 `chat.send` 落盘并出现在 `chat.history`。SIGTERM 干净退出（exit 0，17.9 s）。durable agent 库：696,320 B、`change_counter=4`、头部 `b95f0600…`；干净关闭留下 0 字节 `-wal` 与 32,768 B `-shm`（OpenClaw 正常关闭行为）。用户消息事件以 zstd 压缩在 `event_zstd` 中；runner 同时解码 `event_json` 与 `event_zstd`。 |
| 2. SnapshotApply 接管 | 新 local path 打开：`restoreInfo.source=durable`、`seq=0`，恢复 696,320 B。向 `nv_handoff_probe` 插入一行并 `flush()`：`seq=1`，durable 库 700,416 B、`change_counter=5`、头部 `f2e89c67…`，`patch-00000001.dsp` 20,536 B；关闭后 durable 无 sidecar。复制最新 patch 为 `patch-00000002.dsp`（20,536 B，sha256 同为 `c933e325…`），构造领先 `seq=1` 的 1 个 pending patch。 |
| 3. 原生旁路 WAL 提交 | 原生 Gateway 在同一 durable state 目录重启，发送旁路消息，`chat.history` 同时显示 baseline 与 bypass。133 ms 后 SIGKILL 整个进程组。主库身份从 ready 到 send 再到 kill 始终不变：700,416 B、`change_counter=5`、头部 `f2e89c67…`；ready 到 kill 的 mtime/ctime 也未变化，说明旁路 chat 本身没有触碰主库文件。sidecar：`-wal` 251,352 B（61 帧、5 个 commit 帧、最大 DB 171 页）、`-shm` 32,768 B。主库 + WAL + SHM 的副本 `integrity_check=ok`，包含 baseline、bypass 与 probe 行。 |
| 4. pending patch 拒绝 | 新 local path 打开 SnapshotApply 抛 `ERR_DURABLE_SNAPSHOT_MODIFIED`（`pending_patches=1`）；失败的打开未创建新的本地热库。恢复流程 checkpoint WAL 并清理全部 sidecar；`state.json` 与 pending patch 前后逐字节一致。恢复后的 durable 库 `integrity_check=ok`，baseline、bypass 与 probe 行均保留。**关键观察：** checkpoint 之后内容身份仍不变（700,416 B、`change_counter=5`、头部 `f2e89c67…`），只有 `mtime_ns`/`ctime_ns` 变化（`1798263073087326775` → `1798263096917771777`）。拒绝由 `resolveDurableSnapshotStartup` 的 `recovery.recovered` 分支触发，而非内容身份漂移。 |
| 5. 移除 pending 后重新对齐 | 将 `patch-00000002.dsp` 移到 `.snapshot-apply/quarantine/`。新 local path 打开成功：`restoreInfo.source=durable`、`recovered_patches=0`、`patches=1`（保留已应用的 `seq=1`），`seq` 仍为 1。由于内容身份仍相等，`state.json` 通过变化的 stat 字段（`mtime_ns`/`ctime_ns`）刷新 snapshot 身份；`integrity_check=ok`，baseline + bypass + probe 行均在。 |
| 6. 对齐后原生重启 | 原生 Gateway 重启（15.5 s ready），最终写入前 `chat.history` 显示 baseline + bypass，写入后显示 baseline + bypass + final；SIGTERM 干净退出（exit 0，0.8 s）。durable 库：724,992 B、`change_counter=6`、头部 `b5773c36…`；副本 `integrity_check=ok`，baseline/bypass/final 标记均存在（计数随 OpenClaw 上下文事件变化，断言要求 ≥1），probe 行仍为 1。`state.json` 保持 `seq=1` 与步骤 5 的 snapshot 身份；隔离的 pending patch 仍在。 |

**对 E 场景的确认。** 真实 OpenClaw Gateway 复现了身份不变的 WAL 旁路：纯数据 WAL 提交不改变主库大小、change counter 与头部哈希，甚至 checkpoint 后也只改变 mtime/ctime。存在 pending patch 时，SnapshotApply 因 sidecar recovery 而拒绝；移除 pending patch 后，下一次打开接管原生提交并刷新 stat 身份。这确认 §23 步骤 7b 的聚焦回归测试与真实 OpenClaw 行为一致。

**范围与限制。** 本测试使用真实 OpenClaw 镜像与真实 Gateway，但 SnapshotApply 在 Gateway 停止期间由独立 Node 进程驱动（§18.3 的真实 Gateway 内嵌 preload 多句柄限制仍存在）。主机是 Ubuntu Docker + ext4 bind mount，不是 k3s/NFS；基础镜像 digest 与 k3s 实验镜像一致。pending patch 通过复制最新已应用 patch 构造，与聚焦回归测试一致。未配置模型 provider：`chat.send` 会触发 embedded run 并在模型端点返回 403，但用户消息在该失败前已落盘；模型生成不在范围内。干净关闭留下 0 字节 `-wal` 与 32 KiB `-shm`；SIGKILL 留下非空 WAL。容器使用 `docker run --init` 运行；没有 init 进程时，OpenClaw 的 spawn-broker 清理会留下僵尸进程，Gateway 在写完 clean-close receipt 后以 exit 1 退出，但 WAL 仍被截断。若某个通用 WAL 写者在重启前 checkpoint 并删除全部 sidecar，纯数据提交只会留下 mtime/ctime 漂移，当前 pending-patch 守卫不会把它当作内容变化；当前拒绝依赖 sidecar recovery（`recovery.recovered`）。可复用文件：`examples/openclaw-migration/tools/openclaw_native_handoff_e2e.mjs`、`examples/openclaw-migration/image/Dockerfile`、`examples/openclaw-migration/image/README.md`。

## 25. 全新 OpenClaw Pod：空 durable 动态 seed、全局 state 库与空 emptyDir 自动恢复（2026-12-26）

**问题复现。** 全新 OpenClaw Pod 的 `/hot` 与 PVC durable 均为空，sidecar 作为原生 init container 先于 Gateway 启动。真实 OpenClaw 镜像启动时先在 `$OPENCLAW_STATE_DIR/state/openclaw.sqlite` 创建全局 state 库（实测启动后约 1.4 MB，并伴随 WAL），首次 `chat.send` 才在 `agents/main/agent/` 下创建 legacy agent 库及 `codex-home/*.sqlite`。旧多 agent 模式只扫描 `--agents-root=/hot/state/agents`，因此启动时 `db_count=0`，Gateway 写出全局库后 durable 目录仍没有任何对象，PVC 缺少 state 库的持久化副本；单库 `run` 在空 durable 下则报 `durable dir ... is not initialized (missing state.json/snapshot.db); run seed first`，且旧逻辑在报错前已获取租约并遗留 `leases/claim-1`。

**实现。**
- 多 agent 模式自动管理全局 state 库：当 `--agents-root` 目录名为 `agents` 时，默认管理 `DIR/../state/openclaw.sqlite`，id 为 `state/openclaw.sqlite`，durable 映射到 `<durable-root>/.state/openclaw.sqlite`；`--state-db PATH` 可覆盖路径，`--no-state-db` 关闭。它与 `agents/` 下的库共享启动恢复、运行期动态发现、首次 seed、`status`/`ready` 展示与聚合门禁；WAL 从文件头开始捕获。
- 单库 `run` 自动 bootstrap：在获取租约前检查 durable；若 `state.json`/`snapshot.db` 均缺失且本地库（默认由 `--wal-path` 去掉 `-wal` 推导，可用 `--local-db` 覆盖）是有效 SQLite，则复制为 `snapshot.db`、写入 `state.json`/`policy.json` 并输出 `seeded_durable_from_local`，随后才取租约并捕获已有 WAL 帧；本地库缺失或不合法时直接失败且不遗留租约，durable 只缺一半时拒绝覆盖。单库模式要求本地库在启动时已存在，不等待运行期才出现的库；全新 Pod 推荐使用多 agent 模式。
- 测试：新增 `sidecar/tests/single_bootstrap.rs`（3）与 `sidecar/tests/dynamic_agents.rs` 中的 2 项 state DB 用例；Ubuntu 24.04（rustc 1.98.0）`cargo test --locked` 66/66 通过，Windows（rustc 1.94.0）55/55 通过。

**真实 OpenClaw 镜像端到端。** Ubuntu Docker 29.6.1 + ext4 bind mount（不是 k3s/NFS），真实镜像 `higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8`（image ID `sha256:19253e45689e16a36eaa5ca7d1baf672da96feae02d9c7aa9d700c22bda531a3`）；sidecar 为 Linux x86_64 release 构建（1.4 MiB，SHA-256 `9d6ffced7f34217f12355d9447fccffbc6ec9097243b7e96c6246f8732ab719c`），运行在 `node:24-bookworm` 容器中，通过独立 Docker 容器模拟 Pod 内共享 `/hot`、sidecar 独占 durable 的布局。Runner 为 `examples/openclaw-migration/tools/openclaw_fresh_pod_sidecar_e2e.mjs`，50 项断言全部通过；归档：[`../../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`](../../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json)。

| 步骤 | 操作与观察 |
|---|---|
| 1. 全新 Pod，sidecar 先启动 | `/hot` 仅有 `openclaw.json` 配置，无任何 SQLite；durable 为空。sidecar `ready` 事件显示 `state_db=/hot/state/state/openclaw.sqlite`、`db_count=0`；`/ready` 200、`/live` 200，durable 根目录无任何对象。 |
| 2. Gateway 首次启动 + 首次 chat 前 | Gateway 13.0 s 到达 `[gateway] ready`。在发送消息前，sidecar 动态发现全局 `state/openclaw.sqlite`、自动 seed 并开始发布：`seq=12`、`db_size=1,458,176`，durable `.state/openclaw.sqlite/snapshot.db` 同大小且 `PRAGMA integrity_check=ok`，与 `state.json` 的 `db_size` 一致；gate open、pending 0。 |
| 3. baseline chat 与动态 agent 库 | `chat.send` 后 `chat.history` 含 baseline 标记；sidecar 自动发现 legacy `main`（`agents/main/agent/openclaw-agent.sqlite`）与 6 个 `codex-home/*.sqlite` 嵌套库，共 8 个受管库（state + main + 6 个 codex-home）。Gateway 正常关闭前：state `seq=29`、`db_size=2,842,624`；main `seq=7`、`db_size=684,032`；gate open、pending 0。Gateway SIGTERM 正常退出（exit 0，21.2 s），`ctl stop` 释放全部库；durable state/main 快照均 `integrity_check=ok`，main 快照含 baseline 标记，无残留 `owner.json`。 |
| 4. 换全新 `/hot` 模拟 emptyDir 丢失 | 保持同一 durable，启动第二个 sidecar（先于 Gateway）：8 个库全部自动恢复（`restored_missing_local` 覆盖 `state/openclaw.sqlite`、`main` 及 6 个嵌套库）；本地 state 与 main 库 SHA-256 与 durable 快照一致，`integrity_check=ok`；`/ready` 200、gate open、pending 0。 |
| 5. 恢复后重启 Gateway | Gateway 15.0 s ready；`chat.history` 仍含 baseline 标记。发送第二条消息后历史含 baseline + second 两个标记；sidecar 捕获新提交，main `seq` 7→20、state `seq` 41，最终 durable main 快照同时含两个标记（各 3 处命中）且 `integrity_check=ok`，state/main 快照大小与 `state.json` 一致；Gate open、pending 0。Gateway SIGTERM 正常退出（exit 0，6.2 s），`ctl stop` 释放全部库，50/50 断言通过。 |

**范围与限制。** 验证使用真实 OpenClaw 镜像与 Gateway，但运行在 Ubuntu Docker + ext4 bind mount 上，不是 k3s/NFS；sidecar 与 Gateway 为共享 bind mount 的独立容器，单副本。未配置模型 provider，只验证用户消息与状态落库，模型生成不在范围；持续模型 turn、多用户并发、SIGKILL/宽限期到期、掉电、多副本写入、`openclaw.json` 等配置文件的同步均未覆盖。单库自动 bootstrap 只处理启动时已存在的本地库，不等待运行期才出现的库；全新 Pod 若 sidecar 先启动，应使用多 agent 模式或在本地库出现后重启单库 sidecar。首次 seed 复制当前主库文件后从 WAL 头捕获帧，seed 与活跃写入并发的边界仍由现有测试与本次真实写入覆盖，未做 SQLite 备份 API 级并发验证。

## 26. 可选 S3 后端 k3s MinIO 端到端验证（2026-12-29）

**环境。** Ubuntu k3s 控制面节点 `extvdiadmin-vmware-virtual-platform`（`10.254.254.105`，Ubuntu 24.04.2，k8s `v1.30.5+k3s1`，Docker 29.6.1）；namespace `netvfs-s3-lab` 内单副本 MinIO（`minio/minio:latest` digest `sha256:1dce27c4…be6ad3`，`RELEASE.2024-12-18T13-15-44Z`）挂在 `local-path` 1 GiB PVC 上，只暴露 ClusterIP Service；一个 `s3-lab` Pod 运行 Python SQLite 写入器（WAL + `synchronous=NORMAL`、`wal_autocheckpoint=0`，每 200 ms 插入一行约 800 B）和 `netvfs-sidecar`。sidecar 镜像 `netvfs-sidecar:s3` 由 `docker build -t netvfs-sidecar:s3 sidecar` 构建（`rust:1.98-slim-bookworm`，`cargo build --release --locked --features s3`），image ID `sha256:02506943…e3185c`，二进制 SHA-256 `b0eb09e0d6f3d8a42e6f645ee4ec65e404614469287c3ad9309b21dafd0c4c2e`（11,213,872 B，`netvfs-sidecar 0.1.0`）。`/hot` 与 `/cache` 为 `emptyDir`；恢复校验在独立 Pod 中下载到 `/restore` 后执行。镜像先 `docker save` 后 `k3s ctr -n k8s.io images import` 导入节点 containerd。

**本轮吸收与修复。** 快进吸收 `daidaiJ/main` 的 6 个提交到 `8ad25fb`（v0.2.8 + 可选 S3 后端 + k3s MinIO 实验清单/脚本）。首轮运行发现 `s3-lab` 在 MinIO Pod 调度前启动，sidecar 能力探测连接失败后按 fail closed 退出（exit code 2，`ERR_SIDECAR`）；清单新增 `wait-bucket` init 容器（`minio/mc` 等待 `mc ls lab/netvfs-s3-lab`）后解决。第二轮运行在 `scripts/s3-k3s-check.sh:45` 报 `timeout: unbound variable`（`set -u` 下同一 `local` 声明行展开顺序问题），拆分为独立 `local` 语句后解决。

| 步骤 | 操作与观察 |
|---|---|
| 1. 清单与就绪 | `scripts/s3-k3s-check.sh` 生成 `s3://netvfs-s3-lab/verify-1798504682-215968` 运行参数；MinIO rollout 完成、bucket-init Job 完成、`s3-lab` 2/2 Ready，初始 `/ready` 200 |
| 2. 初始 flush 与 S3 状态 | `ctl flush` 返回 `ok=true`、`seq=3`、`revision=4`、本批 `patch_bytes=20536`、`pages=5`；`status` 报告 `backend=s3`、`gate_open=true`、`state.patch_count=3`、`state.patch_bytes=53408`、`state.db_size=28672`、`upload.patches_uploaded=3`、`state_writes=3`、`failures=0`、`lease.generation=1`、`cache.valid=true` |
| 3. 故障注入（MinIO 缩到 0 副本） | 应用继续写入；`/ready` 返回 **503**，`ctl gate` 报告 `open=false`、`reason=sync_stalled`、`pending_bytes=69772`（其中 `staged_bytes=53336`、`inflight_bytes=16436`）、`unsynced_ms=8777`、`fenced=false`、`seq=3` |
| 4. MinIO 恢复与门禁恢复 | `scale --replicas=1` 并 rollout 完成后 `/ready` 回到 **200**；`ctl flush` 返回 `ok=true`、`seq=8`、`revision=9`、`pages=4`、`patch_bytes=16436`；`status` 报告 `upload.patches_uploaded=8`、`patch_bytes_uploaded=205288`、`state_writes=8`、`failures=3`、`retries=3`、`lease.renewals=1`、`renew_failures=1`、`cache.size=122880`、RPO 窗口结束 |
| 5. 最终 flush 与强删 Pod | 强删前应用行数 112；`ctl flush` 返回 `ok=true`、`seq=9`、`revision=10`、`patches_written=9`、`patch_journal_bytes=221724`；随后 `kubectl delete pod s3-lab --grace-period=0 --force`，`/hot` 与 `/cache` 随 `emptyDir` 丢失 |
| 6. 全新 Pod 从 S3 恢复 | 独立 Pod 执行 `restore --takeover --integrity-check quick`：`ok=true`、`backend=s3`、`bytes=126976`、`patches_applied=11`、`state.seq=11`、`state.revision=12`；验证容器输出 `rows=115 expected_min=112 integrity=ok`，恢复行数不少于强删前 112 行，`PRAGMA integrity_check=ok`；脚本输出 `S3 k3s verification PASSED` |

**范围与清理。** 验证单库、单写入器、合成 Python 负载，覆盖能力探测（端点不可达时 fail closed）、空远端自动 seed、WAL 捕获与 `state.json` CAS、租约续期、上传停滞门禁 503/恢复、无本地热库的 restore 与 `integrity_check`；链长到 11 个 patch（< 64），未触发基线续期与 GC 删除路径；未测试真实 OpenClaw Gateway、多 agent 22 库、真实托管 S3 端点、TLS、跨区域延迟、断电或 SIGKILL 注入、并发接管竞争。实验 namespace、PVC（local-path PV 随 PVC 删除）、宿主机 Docker/containerd 实验镜像和 `/tmp` 临时文件在验证后清理。归档：[`../../examples/k8s/results/s3-minio-k3s-20261229.json`](../../examples/k8s/results/s3-minio-k3s-20261229.json)。

## 限制

- 真实 NFSv4.2 回环实验（§1–§11）使用同主机 Docker 容器；覆盖内核 NFS 服务端/客户端与真实协议路径，但没有物理网络 RTT、服务端重启或网络分区。
- 未做断电注入（`dm-flakey`、虚拟机断电）；`synchronous=NORMAL` 的断电持久性与组提交在断电下的顺序仍未验证。
- 未压测 RWO 块设备（Ceph RBD / Longhorn）；未压测 Litestream sidecar。真实 OpenClaw 二进制验证（§18）覆盖 Gateway WebSocket 的 `health`/`sessions.list`/`chat.history`、`doctor`/`session-sqlite inspect` 与冷重启持久性（本地 XFS 与 NFSv4.2 PVC），未覆盖模型生成写路径的持续并发 turn、断电或故障注入；真实 Gateway 通过 netvfs SnapshotApply shim 的多句柄并发接入仍失败（§18.3）。
- k3s 验证（§12）是跨节点的：NFSv4.2 服务端运行在 Ubuntu server 节点 `10.254.254.105` 的特权容器中，PV 由 CentOS Stream 9 worker `10.254.254.103` 挂载，Pod 固定调度在该 worker，流量经过物理 `10.254.254.0/24` 网络。覆盖 PV/PVC 与 Pod 挂载路径、内核 NFS 客户端、单容器 NFS 服务端与固定单写者 Pod；服务端重启、网络分区、断电与外部存储仍未验证。
- 形态 B sidecar e2e（§22.2–§22.3）覆盖单个 agent 库（421 MB）、WS health/sessions/chat.history、`chat.send` 追加 user 消息、发布 patch 到 NFS、Gateway 正常关闭后的逐字节一致 durable 快照、restore、Gateway 冷重启，以及确定性的 Node 24 正常关闭 WAL unlink 排空；§22.5 的多 agent 运行覆盖 `agents/` 下 22 个库（含运行期动态创建的 subagent/codex-home 库）、五场景同步门禁、stale WAL 尾帧修复与 4 个恢复样本的 `integrity_check=ok`；§25 的真实 OpenClaw 镜像全新 Pod 运行覆盖全局 `state/openclaw.sqlite` 与 `agents/` 动态库的发现、空 durable 自动 seed、发布及空 `/hot` 自动恢复（8 个库，50/50 断言）。仍未覆盖持续模型 turn、多用户并发、掉电、多副本写入、`openclaw.json` 配置同步，以及单库模式等待运行期才出现的本地库。Pod 删除 e2e（§22.4）使用合成 Node 24 应用，覆盖普通容器基线、K8s 1.29+ 原生 sidecar 与有界 drain fallback；SIGKILL/宽限期到期、掉电与持续负载仍未验证。sidecar Docker 镜像本轮未重建/部署到集群；§25 在 Ubuntu Docker 上以挂载的 Linux release 二进制与真实 OpenClaw 镜像验证。
- S3 k3s 验证（§26）只覆盖合成单库写入器、单个 MinIO 副本与内存/emptyDir 布局；未覆盖真实 OpenClaw/多 agent 多库、托管 S3（TLS、ETag 引号、限流）、链阈值触发的快照续期与 GC 删除、断电/SIGKILL 与并发接管竞争；S3 写入稳定后的内存/CPU 侧车限额仍是按代码缓冲上界推导的起跑值（见 `sidecar/README.zh-CN.md`「不同写负载下的 limit 推荐值」）。
- 所有绝对吞吐数字都依赖本主机/磁盘，不能直接当作生产存储的容量规划数据。
