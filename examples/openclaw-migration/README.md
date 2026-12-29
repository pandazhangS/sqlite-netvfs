# OpenClaw 新版本 SQLite 模式迁移到网络存储 PVC（优化示例）

**简体中文** | [English](README.en.md)

本示例给出 **OpenClaw 2.x（SQLite 模式：共享 state 库 + 每 agent 独立库）** 从本地盘迁移到 Kubernetes PVC 的完整做法，并把 `sqlite-netvfs` 的研究验证结果落到可选配置中。

> 事实基线（截至 2026-12-21 的 OpenClaw 文档/源码口径）：
> - SQLite 是默认引擎；控制面在共享 state 库，每个 agent 一个独立库；Gateway 独占写，CLI/Doctor/cron/插件必须通过 Gateway 或停机后独占写。
> - 文件系统检测：本地盘 → `wal`；NFS/SMB/CIFS/9p/virtiofs 等网络/共享文件系统 → 回退 `rollback`（即 `journal_mode=DELETE`）；SSHFS 直接拒绝；Btrfs 打开前尝试 `chattr +C`。
> - 运维路径：`openclaw doctor --fix`（离线迁移且先备份）、`openclaw doctor --full-integrity-check`、`openclaw doctor --session-sqlite`；busy_timeout 可用 `OPENCLAW_SQLITE_BUSY_TIMEOUT_MS` 控制。
> - `OPENCLAW_SQLITE_JOURNAL_MODE` 只是 issue #177287 的提案（截至上述日期 main 未见实现）。
>
> 本项目的基础 SQLite/NFS 数据来自真实 NFSv4.2 回环、k3s NFS PVC 与延迟注入压测；OpenClaw 形态的吞吐数字为驱动层负载模拟。真实 OpenClaw 二进制端到端（OpenClaw `2026.10.9 (8b18b55)`，本地 XFS 与 k3s NFSv4.2 PVC）：Gateway WebSocket `health`/`sessions.list`/`chat.history`、冷重启持久化、`openclaw doctor`（3 个 advisory warning / 0 error）与 `--session-sqlite inspect`（421 MB agent 库 `integrityCheck=ok`）均已通过，证据见 `results/openclaw-real-gateway-k3s-20261224.json` 与 `../../docs/zh-CN/validation-openclaw-sidecar.md` §18。真实 Gateway 通过 netvfs SnapshotApply shim 的多句柄接入仍失败（§18.3）。

---

## 1. 结论先行

| 存储形态 | 推荐方案 | 关键配置 |
|---|---|---|
| RWX（NFS/CephFS 等） | **首选**：本地热库（emptyDir/local PV）+ 定期在线快照到 PVC（或用 Litestream/LTX sidecar） | 热库 `WAL + synchronous=NORMAL`；快照走 SQLite backup API → `fsync` → 原子 rename → 目录 `fsync` |
| RWX 上必须直接跑 SQLite | 单 Gateway、单 Pod、`Recreate`；把 network-FS 策略从 `DELETE` 改为 `PERSIST`；批处理事务 | `journal_mode=PERSIST` + `synchronous=FULL` + `busy_timeout=30000`；单连接可加 `locking_mode=EXCLUSIVE`；禁用 WAL/`noac`/`nolock` |
| RWO 块设备（Ceph RBD/Longhorn/iSCSI） | 单 Pod 单写者，正常 WAL | `WAL + synchronous=NORMAL`（或 `FULL`）；`Recreate`；禁止跨节点同时挂载 |

真实 NFSv4.2 实测（同主机回环、SQLite 3.45.1，详见验证报告）：

| 指标（单连接 autocommit） | DELETE+FULL（OpenClaw 当前 NFS 默认） | PERSIST+FULL | PERSIST+FULL+EXCLUSIVE | 说明 |
|---|---|---|---|---|
| txn/s | 95.8（3 次中位 90.0） | 145.8 | **315.1** | 元数据 create+fsync+unlink p50 5.61ms 是 DELETE 慢的主因 |
| p50 ms | 10.18 | 6.77 | **2.63** | |
| batch100 行吞吐 | 8,494 行/s | — | **12,918 行/s** | 约 41× 单行 |
| 本地热库 + 快照循环（250 ms 等待 + 拷贝） | — | — | 本地写入 2.6–3.2 万 txn/s；快照 mean 43.5 ms / max 56.6 ms；RPO 最坏观测 ≈307 ms | 推荐形态 |

不安全/无收益项（验证结果）：

- 两个独立 NFS 客户端同时写同一 `DELETE` 库：出现 `disk I/O error`（198/200）；同一 WAL 库第二个客户端在 `journal_mode=WAL` 直接失败。**必须单写者**。
- `noac` 挂载：吞吐降到默认的 0.4–0.7×；`4.1` 与 `4.2` 基本一致。
- `netvfs group=1`（VFS 层 `syncfs` 合并 `xSync`）：NFS 多库上收益不一致（PERSIST +24%、p99 160.7→81.8 ms；DELETE -10%、WAL -23%），保持 `group=0`。它不合并事务/语句；需要应用层组提交时用 §3.4 的 TS 驱动。
- `page_size=64K`：小事务更慢，写字节放大；保持 4K。
- WAL 在 NFS 单客户端下能跑且快（`WAL+NORMAL` 324.9 txn/s、0 fsync/事务），但依赖 NFS 客户端页缓存，多客户端直接失败，**仅可用于本地盘热库或 RWO 块设备**。

NFSv3 / NAS 补充（2026-12-23）：

- NFSv3 PVC（`vers=3,local_lock=none`）已验证 SnapshotApply 可用：OpenClaw 形态 597.7 turns/s（同环境 v3 原版 28.8 的 20.8×），状态库冷恢复 28.50 ms，48 轮零 compaction、总写入 12.61 MB（约为全量快照 315.41 MB 的 1/25），冷恢复 40 ms 级（delta golden 509 ms）。只有 v3 时可用，但吞吐约为同环境 v4.2 的 63%；生产 NAS 支持 v4.2 时优先 v4.2。
- 在生产 NAS 上用 v3 时，挂载显式写 `local_lock=none` 并确认网关 `nlockmgr` 可达；用两个不同节点的 Pod 检查 `BEGIN IMMEDIATE` 竞争必须得到 `database is locked`，否则禁止多客户端直连 SQLite。不要用 `nolock` / `local_lock=all`。详见 `../../docs/zh-CN/validation-snapshot-apply.md` §16.3。
- 驱动可选 `metrics` 开关用于观测冷启动/查询/写/提交（默认关闭，约 0.2–1.1 us/语句）；在 SnapshotApply 工厂传 `metrics: true` 或 `{ recentLimit: 64 }`，`db.metricsSnapshot()` 采样读取。见 `../../docs/zh-CN/validation-snapshot-apply.md` §17。

---

## 2. 三种部署形态（K8s 示例）

> 另见 §7 的 Rust 发布 sidecar（形态 B，`sidecar/`）：应用继续写 `/hot` 普通 SQLite，sidecar 独占 PVC 并发布 WAL 增量，支持 OpenClaw 多 agent/subagent 动态建库与 HTTP 同步门禁；清单为 `k8s/openclaw-sidecar-gate.yaml`。

### A. 本地热库 + 在线快照到 PVC（RWX 首选）

- 清单：`k8s/openclaw-local-hot-snapshot.yaml`
- 热库放 `emptyDir`（或本地 PV），OpenClaw 检测为本地文件系统 → 自动 `WAL + NORMAL`。
- sidecar 每轮发布后等待 250 ms，再用 SQLite backup API 生成单文件快照，`fsync` 后原子 `rename` 到 PVC，并 `fsync` 目录；保留最近 N 份（重启后从已有最大序号继续，不覆盖旧快照）。
- 启动时 initContainer 先清理旧 `-wal/-shm/-journal`，再把最新快照恢复进 `emptyDir`。RPO = 250 ms 等待 + 快照拷贝（mean 43.5 ms / max 56.6 ms），**最坏观测 ≈307 ms**；最后一份快照滞后 8,049 行 ≈250 ms 写入量。
- 多个 agent 库时：把 sidecar 循环扩展到枚举所有 `*.db`，每个库独立快照/清单；或改用 Litestream/LTX sidecar。
- 注意：`emptyDir` 随 Pod 调度变化，跨节点恢复需 `Recreate` 或调度到有本地 PV 的节点；快照目录本身若在 NFS 上，发布路径仍然只是大文件顺序写 + rename，不经过 SQLite 的网络事务路径。

### B. RWX NFS 单写者直接运行

- 清单：`k8s/openclaw-rwx-nfs-single-writer.yaml`
- 必须：`replicas: 1`、`strategy: Recreate`、同一个库里任何时刻只有一个 Gateway 写者；禁止滚动更新。
- 让 OpenClaw 使用 `PERSIST`（二选一，见 §3）：
  1. 若你的版本已实现 `OPENCLAW_SQLITE_JOURNAL_MODE`（issue #177287 设计，需自行确认），设为 `persist`；
  2. 或按 §3.2 修改 `src/infra/sqlite-wal-filesystem.ts` / `sqlite-wal.ts` 的 NFS 策略表，允许单写者下的 `persist`。
- 如果暂时不能改 OpenClaw 的 journal 策略，它仍会按 `DELETE` 运行：可用同一清单（把 journal 覆盖去掉），收益来自应用侧批处理/单写者，性能停留在 DELETE 基线；建议优先走形态 A。
- `EXCLUSIVE` 只适用于能把每个库收敛到单连接/单写线程的场景（OpenClaw 默认是多连接/worker 线程，不能直接开；需评估连接收敛）。

### C. RWO 块设备 PVC

- 清单：`k8s/openclaw-rwo-block.yaml`
- 单 Pod 单写者；OpenClaw 视为本地文件系统使用 `WAL`。
- 保持 `Recreate`；节点漂移前确认旧 Pod 已完全终止（K8s 卷挂载/租约 + 应用级 fencing），不能让两个 Pod 同时挂同一 RWO 卷。

---

## 3. 接入优化开关

### 3.1 环境变量（`env.example`）

```env
OPENCLAW_SQLITE_BUSY_TIMEOUT_MS=30000
# 提案/补丁开关（确认你的版本支持后再用；main 截至 2026-12-21 未实现）：
OPENCLAW_SQLITE_JOURNAL_MODE=persist
# 注意：netvfs.so 不读取环境变量。它的延迟/组提交参数必须通过 SQL 配置：
#   SELECT netvfs_config('sync_us', 0);
#   SELECT netvfs_config('group', 0);
#   SELECT netvfs_config('window_us', 500);
```

### 3.2 策略修改示意（OpenClaw 源码补丁指引）

OpenClaw 现有逻辑在 `src/infra/sqlite-wal-filesystem.ts` 把 NFS/SMB 等映射为 `rollback`，`src/infra/sqlite-wal.ts` 会执行 `PRAGMA journal_mode=DELETE` 并校验。要拿到真实 NFS 上 PERSIST 的 +52%：

```diff
- // network / shared filesystems -> rollback
- if (isNetworkFs) return "rollback";
+ // network / shared filesystems -> persist for single-writer PVCs
+ // (still never WAL on shared mounts)
+ if (isNetworkFs) return "persist";
```

并把打开路径中强制 `PRAGMA journal_mode = DELETE` 的分支改为按解析结果执行（`persist` 时执行 `PRAGMA journal_mode = PERSIST` 并校验返回值）。仓库不包含 OpenClaw 源码；请按你使用的版本核对函数名与调用点，并在预发用 `openclaw doctor --full-integrity-check` 与 `tools/openclaw_preflight.py` 验证。多连接场景不要打开 `locking_mode=EXCLUSIVE`，除非先证明每库单连接。

### 3.3 netvfs 的位置

`netvfs.so` 是 SQLite 进程级 VFS 扩展，需要进程在打开数据库前 `sqlite3_load_extension` 并注册 VFS。如果 OpenClaw 版本的 SQLite binding 不支持加载扩展或自定义 VFS，那么：

- 在预发用独立压测脚本（`../../scripts/nfs_bench.py` 等）验证存储与参数；
- 生产使用形态 A（热库+快照）或形态 B/C 的 PRAGMA 策略；
- 若自行集成，确保加载 `netvfs.so`（编译带 `-Wl,-z,nodelete`），连接使用 `vfs=netvfs`，所有延迟参数设 0，`group=0`（真实 NFS 实测无稳定收益），并用 `netvfs_stats()` 监控每事务 sync 次数/写字节。

### 3.4 专属 TypeScript 驱动（可选：组提交 / 内联 netvfs）

OpenClaw 使用 Node.js 内置 `node:sqlite`（`DatabaseSync` 同步接口）。本仓库提供 `drivers/ts-sqlite/`，三种模式都保持同一套 PRAGMA/存储策略：

1. **同步 drop-in 门面**：`openOpenClawDatabaseSync(path, opts)` 返回与 `DatabaseSync` 同形接口的对象（`prepare/exec/function/aggregate/location/isOpen/...`），按 OpenClaw 策略自动设置 `local → WAL+NORMAL`、`network → DELETE/PERSIST + FULL`；传 `netvfs` 选项时通过 `file:...?vfs=netvfs` 内联加载 `netvfs.so`，可在同进程获得计数器与可选扩展 `group=1`。
2. **驱动层组提交**：`openOpenClawGroupCommitDatabase(path, opts)` 暴露 `write(tx => ...)` / `transaction(tx => ...)` / `read(tx => ...)`。同一进程内并发提交的操作在 `windowMs`（默认 2 ms）窗口内合并为**一个 SQLite 事务、一次 COMMIT**；每个回调有独立 `SAVEPOINT`，单个回调失败只回滚自己，其余仍一起提交。回调必须同步。
3. **同步 SnapshotApply 门面（推荐用于本地存储受限 + 冷启动慢）**：`openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, opts)` 直接替换 `new DatabaseSync(hotPath)` 的调用形态，无需改调用点。本地热库用 `WAL+NORMAL`，后台定时器把已提交 WAL 帧编码成 patch 写入 durable 目录（先 fsync patch，再按页 `pwrite` 到物化的 `snapshot.db`，最后原子推进 `state.json`）；冷启动从单文件 `snapshot.db` 恢复并幂等重放未应用 patch，无 shard 重组/compaction。同一跨节点 k3s NFSv4.2 负载实测（800 会话 × 20 消息、120 turn、100 次历史读取、15 次删除）：948.1 turns/s（p50 0.133 ms，原版同步基线 68.4 的 13.9×），2.01 MB state 快照冷恢复 23.25 ms，5 个 `snapshot.db` `integrity_check=ok` 且 725 会话 / 14,590 消息精确匹配，compaction 0；门面自带 `runtime_ops` 表，可直接追溯冷启动/历史查询/patch 应用瓶颈。注意主线程定时器每次应用 patch 约 6 ms，适合在 turn 之间让出事件循环的 OpenClaw 调用；需要完全零阻塞需改 worker thread/sidecar。详见 `../docs/zh-CN/validation-snapshot-apply.md` §15.3。

真实 NFSv4.2 回环实测（Node 24.14.0、SQLite 3.51.2、8 个并发 async 写者、每批 8 个操作、`windowMs=2`；`bench/results/nfs-v42.json`）：

| 场景 | 原始 autocommit | 驱动组提交 | 每次操作 fsync（组提交） | 说明 |
|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | **567.2 ops/s（6.2×）** | 0.375 | 100 批/800 操作；p50 13.8 ms |
| PERSIST+FULL | 126.9 ops/s | **718.4 ops/s（5.7×）** | 0.50 | p50 9.3 ms；p99 13.9 ms |
| WAL+NORMAL | 271.0 ops/s | **1,448.1 ops/s（5.3×）** | 0 | 全在本地/NFS 页缓存，不用于 RWX |
| 内联 `netvfs.so` + 驱动组提交（`group=0`） | — | 584.8 / 656.1 / 1,384.5 ops/s | 扩展计数器可核对：DELETE 300 fsync、PERSIST 400 fsync | 与不加载扩展持平，p99 受 NFS 抖动影响 |

该驱动收益来自“多个并发写者共享一次 COMMIT”，不是把单条同步调用变快；单写者串行调用的 `DatabaseSync` 路径仍应使用形态 A/B/C 的 PRAGMA 策略。驱动层组提交与 `netvfs group=1` 的区别、失败语义与测试见 `drivers/ts-sqlite/README.md`。

### 3.5 端到端负载对比（OpenClaw SQLite 模式模拟）

`drivers/ts-sqlite/bench/openclaw-e2e.ts` 按 OpenClaw SQLite 模式构造代表性负载：共享 `state.db`（sessions/messages/meta）+ 4 个 per-agent DB，初始 800 会话 × 20 条消息；计时阶段包括启动（打开 5 库 + `quick_check`）、历史读取（最近会话列表 + 单会话最近 50 条消息 × 100 次）、120 个 turn（每 turn 4 条 state 语句 + 2 条 agent 语句，8 并发异步）、15 次删除历史会话（每事务 5 个会话及其消息）。主要数据来自跨节点 k3s NFSv4.2 PVC（NFS 服务端在 Ubuntu `10.254.254.105`，Pod 固定调度到 CentOS worker `10.254.254.103`），连续 8 次运行（`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`，每次 9 个场景）：

“原版 OpenClaw NFS 基线”指沿用 OpenClaw 对网络文件系统的默认策略：`journal_mode=DELETE`、`synchronous=FULL`，使用同步 `DatabaseSync`，不启用驱动组提交，也不加载 `netvfs.so`；它是本表同一 E2E 负载的对照。单连接 NFS 基准（`benchmarks/results/nfs_single.json`）单独记录原生 sqlite3 单连接 autocommit 的 `txn/s`。`1+1+1` 是全部优化项累加的最终组合：本地热库 `WAL+NORMAL` + 驱动组提交（`windowMs=0`）+ `netvfs.so` + 250 ms 快照 sidecar。

| 场景 | 启动 ms | 历史读取 p50 ms | Turns/s（最小–最大；中位） | 相对原版（中位） | 删除事务均值 ms |
|---|---|---|---|---|---|
| 原版 OpenClaw NFS 基线：DELETE+FULL，同步 `DatabaseSync`（无组提交/扩展） | 5.8–8.8 | 0.091–0.164 | 34.3–114.6；80.3 | 1× | 2.2–7.3 |
| 移植 NFS：PERSIST+FULL，同步 | 7.3–20.7 | 0.161–0.270 | 42.5–77.2；51.1 | ~0.64× | 2.1–3.3 |
| 移植 NFS：PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache`，同步 | 6.3–10.2 | 0.061–0.097 | 87.7–130.2；102.2 | ~1.3× | 1.4–5.9 |
| 移植 NFS：PERSIST+FULL + TS 驱动组提交 | 7.4–15.1 | 0.160–0.230 | 161.9–688.5；465.2 | ~5.8× | 4.3–14.3 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 + EXCLUSIVE | 6.4–10.1 | 0.061–0.116 | 425.7–1090.6；687.1 | ~8.6× | 3.7–6.7 |
| 移植直连 NFS 全优化：PERSIST+FULL + 驱动组提交 + EXCLUSIVE + netvfs `journal_cache` | 6.5–10.7 | 0.059–0.110 | 425.3–1000.5；603.5 | ~7.5× | 3.8–6.4 |
| 移植本地热库 WAL+NORMAL + 250 ms 快照 sidecar 到 NFS（同步） | 6.1–8.9 | 0.067–0.078 | 1,706.8–2,357.6；2,102.2 | ~26× | 0.2–0.4 |
| **移植 1+1+1 全优化叠加：本地热库 WAL+NORMAL + 驱动组提交（`windowMs=0`）+ netvfs 扩展 + 250 ms 快照 sidecar** | **6.8–7.2** | **0.067–0.071** | **2,332.2–2,765.9；2,518.2** | **~31×** | **1.4–1.6** |
| 本地 WAL 参考（RWO 形态） | 6.3–7.8 | 0.069–0.083 | 1,496.3–3,525.9；3,418.6 | ~43× | 0.2–0.3 |

要点：

- PERSIST 读/启动回退仍存在（跨节点读取 p50 0.161–0.270 ms vs 原版 0.091–0.164 ms；启动 7.3–20.7 ms）。根因（回环探针）：保留的 `-journal` 在每个读事务触发 NFS 热 journal 探测（DELETE 读 p50 0.010 ms vs PERSIST 1.037 ms）。适配层 `locking_mode=EXCLUSIVE` + 扩展 `netvfs journal_cache=1` 把同步读取 p50 恢复到 0.061–0.097 ms，中位 102.2（约 1.3×）；仅 `PERSIST+FULL` 中位 51.1（约 0.64×）。
- 驱动组提交是直连 NFS 的主要收益：中位 465.2（约 5.8×）；加 `EXCLUSIVE` 后中位 687.1（约 8.6×），读取 p50 0.061–0.116 ms。直连 NFS 全优化中位 603.5（约 7.5×）；启用组提交后 `journal_cache` 没有稳定增量。组提交要求写入改走 `write()`；`EXCLUSIVE` 要求每库单连接。
- 本地热库（WAL+NORMAL）+ 250 ms 快照中位 2,102.2（约 26×）。`1+1+1` 全优化叠加（本地热库 + 组提交 `windowMs=0` + `netvfs.so` + 快照）中位 2,518.2（约 31×，约为仅本地热库的 1.2×）。5 库快照周期均值 34.6–76.6 ms / 最大 36.7–120.2 ms（中位 50.8 / 54.7 ms），Pod 丢失 RPO ≈ 250 ms + 单轮（中位上界约 305 ms，最坏观测约 370 ms）。无快照本地 WAL 参考中位 3,418.6（约 43×），但没有 PVC 快照。`EXCLUSIVE` 与快照 sidecar 读连接不兼容，`journal_cache` 在 WAL 下无作用。
- 本地存储下组提交使用 `windowMs=0`；默认面向 NFS 的 2 ms 窗口使同一本地组合在另一组 8 次运行中慢于仅本地热库（中位约 1,585 vs 约 2,105）。
- 运行间波动大，请使用中位数与范围（原版基线范围 34.3–114.6）。容器回环参考（同主机 Docker NFSv4.2，3 次）：原版 13.6–14.8 turns/s、直连 NFS 全栈 245.0–261.6（约 17–19×）、本地热库 1,817.8–1,975.5；那里 PERSIST 读惩罚更大，倍数不可通用。
- 本节吞吐数字是 OpenClaw SQLite 形态的驱动层负载模拟；真实 OpenClaw 二进制验证见 §6（Gateway WS、历史会话、doctor、冷重启）。分层采纳与组合选型见 `../../docs/zh-CN/adoption-guide.md`，完整数据见 `../../docs/zh-CN/validation-report.md` §12。

## 4. 迁移步骤（新版本 OpenClaw → PVC）

### 阶段 0：预检

1. 确认单写者：只有一个 Gateway 写入目标数据目录；CLI/Doctor/cron/插件不并发写。
2. 升级到目标 OpenClaw 新版本（先在原盘完成 schema 迁移与基线）：
   ```bash
   # 停止 Gateway 与写入者后（按你的部署方式停 Pod/进程）
   openclaw doctor --fix                    # 离线迁移；内置先备份
   openclaw doctor --full-integrity-check   # 确认迁移后基线完整
   ```
3. 查看目标目录的数据库与文件系统：
   ```bash
   # 指向 OpenClaw 实际状态/数据目录（不同安装/版本路径不同）
   python3 tools/openclaw_preflight.py /path/to/openclaw-data
   # 全量完整性检查用 --full；输出每组库的 journal_mode/page_size/旁文件大小/建议
   ```
4. 决定形态（A/B/C）；记录回滚备份路径与校验和；确认 PVC 容量 ≥ 2× 数据库 + 快照留存。

### 阶段 1：离线快照迁移到目标 PVC

1. 停止所有写入者（缩容到 0 / 停 Gateway，确认无 `*.db-wal`/`*.db-journal` 活跃连接）。
2. 在能同时访问源与目标的位置运行（示例把目标 PVC 挂到 `/mnt/new-pvc`）：
   ```bash
   python3 tools/openclaw_migrate.py \
     --src /old/openclaw-data \
     --dst /mnt/new-pvc/openclaw-data \
     --full-integrity
   ```
   - 对每个 `*.db`：WAL checkpoint(TRUNCATE) → 完整性检查 → SQLite backup API 写入目标临时文件 → 设定单文件 `journal_mode=DELETE`（不残留 `-wal/-shm`）→ `fsync` + 原子 rename + 目录 `fsync` → 再次检查并逐表比对行数；
   - 输出 `openclaw-migration-manifest.json`（sha256、页数、行数、表行数、目标文件系统建议）。
   - 重要：不要手工 `cp` 含未 checkpoint WAL 的库；不要复制 `-wal/-shm`。
   - **真实 Gateway 实测陷阱**：把本地运行中的 state/agent 库（`journal_mode=wal`，带 `-wal/-shm`）原样拷到 NFSv4.2 PVC 后，OpenClaw 2026.10.9 启动失败：`Startup failed: required secrets are unavailable. Error: database is locked`。停机后对目标库执行 `PRAGMA journal_mode=DELETE` 并删除陈旧 `-shm`/`-wal`，Gateway 才能正常启动并在 NFS 上重启保持数据。迁移前必须先停写者，用 SQLite Online Backup API、`VACUUM INTO` 或 `sqlite3_rsync` 生成目标单文件，或在停机下切 `DELETE` 并清理 sidecar。
3. 在目标路径再次预检：
   ```bash
   python3 tools/openclaw_preflight.py /mnt/new-pvc/openclaw-data --full
   ```

### 阶段 2：部署与切换

1. 按选定形态部署清单（先单副本）：
   - 形态 A：`k8s/openclaw-local-hot-snapshot.yaml`（首次启动无快照则 fresh，或先放一份迁移快照到 `/snapshots/full-00000000.db`）；
   - 形态 B：`k8s/openclaw-rwx-nfs-single-writer.yaml`（确保 PERSIST 策略生效；检查启动日志没有 WAL-on-network 报错）；
   - 形态 C：`k8s/openclaw-rwo-block.yaml`。
2. 挂载参数保持默认缓存：NFSv4.1/4.2、`hard,timeo=600,retrans=2`；不要 `noac`、`nolock`。
3. 启动后验证：
   - OpenClaw 日志/`PRAGMA journal_mode` 实际值符合预期（NFS 形态 B 应为 `persist`；形态 A/C 为 `wal`）；
   - 运行 `python3 tools/openclaw_preflight.py <mounted-data>` 或 `openclaw doctor --full-integrity-check`（低峰）；
   - 做一次小写入 + 读取 + 正常重启再读；形态 A 确认快照文件按时生成且 `integrity_check=ok`；
   - 观察 `tools` 输出/metrics：commit p50/p95/p99、`syncs/事务`、`--wal/-journal` 峰值、NFS RPC 延迟与字节。

### 阶段 3：回滚

1. 停止新部署实例（防止双写），先停 sidecar 再停 Gateway。
2. 用阶段 1 之前的原目录备份/原 PVC 恢复（SQLite 快照为单文件，直接替换并删除同目录残留 `-wal/-shm`；使用原子 rename + fsync）。
3. 如果回滚到 Go/SnapshotApply 迁移后的最新状态：从 durable 根目录把各 `snapshot.db` 还原到 OpenClaw 对应的 state/agent 路径；这些库头持久的是 `journal_mode=wal`，NFS 上旧 OpenClaw（网络盘默认 rollback/DELETE）不能直接打开，需先执行降级转换（可对单文件或整个数据目录递归）：
   ```bash
   # 优先用 Rust sidecar 内置的降级子命令（内嵌 SQLite，无需 Python）：
   netvfs-sidecar downgrade <openclaw-data-dir>
   # 会 checkpoint WAL、切到 PRAGMA journal_mode=DELETE、执行 quick_check/integrity_check、
   # 清理空的 -wal/-shm/-journal，并校验 SQLite 头读写版本为 (1, 1)；
   # --dry-run 可先查看当前 journal_mode、头版本与旁文件，--full-integrity 使用 integrity_check。
   # 手边只有 Python 时，也可运行独立脚本完成同样转换：
   python3 scripts/sqlite_to_delete_mode.py <openclaw-data-dir>
   ```
4. 用 `python3 examples/openclaw-migration/tools/openclaw_preflight.py <openclaw-data-dir>` 确认 `journal=delete`、无残留 `-wal/-shm`，再启动旧部署并执行 `openclaw doctor --full-integrity-check` 与业务冒烟。
5. 明确 RPO：切换窗口内写入新库但未进入迁移前备份的数据会丢失；如需零丢失，停写窗口内保持只读/停写直到验收通过。

---

## 5. 数据保证与验收清单

| 检查 | 工具/命令 | 通过标准 |
|---|---|---|
| 迁移前后一致性 | `tools/openclaw_migrate.py`（表行数比对 + integrity/quick check + sha256 manifest） | 无 FAIL，manifest `ok: true` |
| 目标文件系统策略 | `tools/openclaw_preflight.py` | 无 SSHFS；网络盘为单写者方案；全部 `check_ok` |
| 经典 SQLite 行为 | `make test-classic`（ACID/约束/备份/锁/VACUUM/损坏检测/崩溃恢复） | 全部 PASS（见 `benchmarks/results/test_classic.json`） |
| 崩溃恢复 | `scripts/crash.py`、`scripts/crash_multi.py`（本地）；`scripts/nfs_crash.py`（真实 NFS） | `integrity_check=ok`、已确认行不丢、无缺口 |
| 数据完整性 | `openclaw doctor --full-integrity-check`、`PRAGMA integrity_check` | `ok` |
| 快照恢复演练（形态 A） | 恢复最新 `full-*.db` 到临时目录并 preflight | 可打开、`integrity_check=ok`、行数合理 |
| 回滚演练 | 用迁移前备份在预发恢复 | `integrity_check=ok`、业务冒烟通过 |

**边界说明**：本项目验证覆盖进程级 `kill -9` 恢复、真实 NFSv4.2 回环的锁/Crash 测试、备份/快照一致性；真实 OpenClaw 2026.10.9 二进制已覆盖 Gateway WebSocket `health`/`sessions.list`/`chat.history`、冷重启持久化、`doctor` 与 `--session-sqlite inspect`（本地 XFS 与 NFSv4.2 PVC，§6）。**未覆盖掉电（power-loss）、NFS 服务端重启/网络分区、真实二进制的持续并发 turn 写路径、真实 Gateway 接入 netvfs SnapshotApply shim（多句柄并发打开失败，`disk I/O error`）**。生产前需在目标环境补测，详见 `../../docs/data-guarantees.md` 与 `../../docs/validation-report.md`。

---

## 6. 真实 OpenClaw 二进制端到端验证（2026-12-24）

在 k3s Pod `openclaw-quarantine-lab` 中直接运行 OpenClaw `2026.10.9 (8b18b55)`（Node `v24.22.2`、SQLite `3.53.4`），同一份状态分别运行在 Pod 本地 XFS（`/hot/oc-stock-state`）与 NFSv4.2 PVC（`/pvc/oc-stock-nfs-state`）上，用可复用 WS 探针 `tools/openclaw_gateway_ws_probe.mjs`（或 `openclaw gateway call <method> --url ws://127.0.0.1:<port> --token <token> --json`）验证 Gateway：

| 运行（state / 冷重启） | `health` | 插件 | `sessions.list` | `chat.history` |
|---|---|---|---|---|
| 本地 XFS 初始 | `ok=true`，97 ms | 18 / 0 error | `key=agent:main:main`、`displayName=Hi`、`sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d` | `role=user`、`content="hi"`、`sessionId` 一致 |
| 本地 XFS 冷重启 | `ok=true`，1,690 ms | 18 / 0 error | 与初始相同 | 与初始相同 |
| NFSv4.2 PVC 初始 | `ok=true`，96 ms | 18 / 0 error | 与初始相同 | 与初始相同 |
| NFSv4.2 PVC 冷重启 | `ok=true`，110 ms | 18 / 0 error | 与初始相同 | 与初始相同 |

- `openclaw doctor --json` 在本地与 NFS 上均为 `checksRun=36`、3 个 advisory warning（仅 loopback 绑定、`openclaw.json` 含明文字段、Control UI 资产过期）、0 error。
- `openclaw doctor --session-sqlite inspect --session-sqlite-all-agents --json`：`integrityCheck=ok`、`dbSizeBytes=421224448`、`sqliteEntries=1`、`issues=[]`，`sessionId` 一致（events=2）。
- 脱敏证据归档：`results/openclaw-real-gateway-k3s-20261224.json`；完整实验记录见 `../../docs/zh-CN/validation-openclaw-sidecar.md` §18。真实 Gateway 接入 netvfs SnapshotApply shim 的多句柄并发打开仍失败（`disk I/O error`），不计入已验证路径。

---

## 7. 形态 B：Rust 发布 sidecar、多 agent 动态建库与同步门禁（2026-12-25）

- **清单**：`k8s/openclaw-sidecar-gate.yaml`。OpenClaw 只挂 `/hot` `emptyDir` 并写普通 SQLite；sidecar 独占 PVC，用 `--agents-root=/hot/state/agents --durable-root=/pvc/agent-durable` 递归发现所有 `*.sqlite`/`*.db`（深度 ≤ 8，含运行期由 `openclaw agents add <id>` 与 `chat.send` 创建的 subagent/codex-home 库），并管理全局 `state/openclaw.sqlite`；启动时自动恢复本地缺失的 durable 库，新库自动 seed。
- **durable 映射**：`agents/<id>/agent/openclaw-agent.sqlite` → `<durable>/<id>`；其它嵌套库（如 `agents/helper/agent/codex-home/state_5.sqlite`）→ `<durable>/.dbs/<relative-path>`；全局 `state/openclaw.sqlite` → `<durable>/.state/openclaw.sqlite`。`--agents-root` 名为 `agents` 时自动管理 `DIR/../state/openclaw.sqlite`，可用 `--state-db PATH` 覆盖或 `--no-state-db` 关闭；`openclaw.json` 等配置文件不在同步范围内。
- **同步门禁**：`--gate-listen=0.0.0.0:19090` 提供 `/ready`（门禁开启 200 / 关闭 503）与 `/live`（始终 200）。每库 `pending = max(未读 WAL 字节, 最近捕获提示) + staged 估算`；`pending>0` 持续超过 `--sync-stall-timeout-ms`（默认 30000）或 `fenced`/`stopping` 时关闭。真实 OpenClaw `PASSIVE`/`RESTART` checkpoint 留下的 stale WAL 尾帧按帧 salt 忽略，不计为 pending。主容器 readiness 指向 sidecar `/ready`，sidecar readiness/liveness 用 `/live`（不要用会取锁的 `status`）。
- **验证结果（k3s，2026-12-25）**：五场景全部通过——库未创建与无写入空闲保持 `/ready` 200、gate open、pending 0；运行中 `openclaw agents add sub2` 3 s 内发现 5 个 sub2 库（共 15），三次 `chat.send` 后 2 s 内新增 3 个 legacy agent 库与 3 个 `thread_history_1.sqlite`（共 21，加样本库 22）；发布停滞与 `ctl pause` 捕获停摆均在 2 s 内使 `/ready` 503、主容器 NotReady、sidecar ready 且 `restarts=0`、`/live` 200、`ping` 可响应（分别 `staged=4136` / `wal_unread=4120`），修复目录或 `ctl resume` 后 1 s 内恢复；`ctl stop` 释放 22 个库；4 个 restore 样本（legacy 与 `.dbs` 嵌套）SHA-256 与快照一致、`PRAGMA integrity_check=ok`。
- **证据与边界**：`results/openclaw-sidecar-gate-k3s-20261225.json`；完整记录见 `../../docs/zh-CN/validation-openclaw-sidecar.md` §22.5 与 `../../sidecar/README.zh-CN.md`。门禁只影响探针/Service 流量，不阻塞 OpenClaw 进程内写入；未覆盖持续模型 turn 负载、SIGKILL/宽限期到期、掉电与多副本写入。
- **全新 Pod 空 durable 验证（真实 OpenClaw 镜像，2026-12-26）**：`tools/openclaw_fresh_pod_sidecar_e2e.mjs` 在 Ubuntu Docker 29.6.1 上用真实镜像 `agentteams-harness-openclaw:v1.2.8` 验证：sidecar 先于 Gateway 启动且 `/hot` 与 durable 均为空；Gateway ready 前，sidecar 动态发现并 seed 全局 `state/openclaw.sqlite`（首次 chat 前 `seq=12`、`db_size=1,458,176`，durable 快照同大小且 `integrity_check=ok`）；baseline chat 后共发现 8 个库（global state、`main` 与 6 个 `codex-home` 嵌套库；state `seq=29`、main `seq=7`）；换全新 `/hot` + 同一 durable 后 8 个库全部自动恢复（state/main SHA-256 与快照一致），Gateway 重启后历史保留，第二次 chat 使 main `seq` 7→20、state `seq` 41，最终快照含两个标记且 `integrity_check=ok`。50/50 断言通过，见 `results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json` 与 `../../docs/zh-CN/validation-openclaw-sidecar.md` §25。单库 `run` 也在本地库已存在时自动 bootstrap 空 durable（`--local-db` 可覆盖）；sidecar 先于本地库出现时请用多 agent 模式或重启单库 sidecar。边界：Ubuntu Docker + ext4 bind mount，非 k3s/NFS；未覆盖持续模型 turn、SIGKILL/掉电、多副本与 `openclaw.json` 配置同步。
