# sqlite-netvfs

[English](README.md) | **简体中文**

面向 **Kubernetes 网络存储 PVC 上的 SQLite**（NFS/CephFS RWX、Ceph RBD/Longhorn RWO、本地热库+快照）的 SQLite 可加载 VFS 扩展与验证工具集。

`netvfs.so` 包装标准 `unix` VFS，并增加以下能力：

- **存储延迟建模**（`sync_us`、`meta_us`、`write_us`、`lock_us`，可选串行化服务端模型）：在接触生产存储前验证 PRAGMA 与事务策略。
- **VFS 操作与字节计数**（`opens`、`deletes`、`reads`、`writes`、`write_bytes`、`syncs`、`fsync`、`syncfs`、`locks` 等），可通过 SQL 查询，用于量化每事务的 RPC 放大和写放大。
- **可选的 `syncfs(2)` 组提交**（同一进程内的多个数据库；默认关闭，先在目标存储上评估）。
- **可选的 `PERSIST` 冷 journal 缓存**（`journal_cache=1`，默认关闭）：在单写者假设下，VFS 观察到保留的 `-journal` 头已清零后，跳过重复的 NFS 热 journal 探测。
- **页校验、故障注入与按 op 延迟直方图**（已实现 P0）：`page_checksum=1` 配合 `netvfs_reserve_bytes()` 设置 8 字节数据库保留区后，满页写在页尾写入 CRC32C + `NFCK`，满页读校验失败返回 `SQLITE_IOERR_DATA`；`netvfs_fault(op, after, kind[, count[, path_suffix]])` 注入 `eio`/`enospc`/`short_read`/`short_write`/`torn_write`；`timing=1` 记录 9 类 op 的 32 桶直方图（`netvfs_hist()`）。由 `tests/test_vfs_features.py`（9/9）验证并纳入 `make test`。
- **DeltaStream 增量复制层**（`drivers/ts-sqlite/src/deltastream/`）：页级 WAL delta、增量组提交 + 定时 manifest 同步，替代定时全量快照；并提供统计表驱动的冷热虚拟分片、有界页缓存参考实现与增量 compaction。2026-12-22 基准负载下写入共享目录的字节比定时全量快照少 **63.96×**（写放大 154.26× → 2.41×）；详见 [`docs/zh-CN/deltastream.md`](docs/zh-CN/deltastream.md)。
- **Snapshot-apply 策略 + 运行时 ops 慢根因统计表**（异步 `SnapshotApplyDatabase` 与面向 OpenClaw 同步 `DatabaseSync` 调用点的 `SnapshotApplySyncDatabase`）：本地热 WAL 库 + patch-ahead 日志 + 页级原地写入 PVC 上物化的 `snapshot.db`，幂等崩溃重放、单写者租约 fencing、零 compaction；跨节点 k3s NFS 的 OpenClaw 形态实测 948.1 turns/s（同次原版 68.4 的 13.9×），2.01 MB state 快照冷恢复 23.25 ms，5 个库 `integrity_check=ok` 且 725 会话 / 14,590 消息精确匹配。`runtime_ops` / `runtime_op_spans` / `cold_start_phases` / `query_plan_stats` 把冷启动、历史查询与 patch 应用归因到具体瓶颈；详见 [`docs/zh-CN/validation-snapshot-apply.md`](docs/zh-CN/validation-snapshot-apply.md) §15 与 [`docs/zh-CN/sqlite-netvfs-adoption-validation-v2.md`](docs/zh-CN/sqlite-netvfs-adoption-validation-v2.md)。snapshot-apply 路径下两个门面的 WAL 捕获与 patch 发布都由独立 worker 线程执行（`snapshot-publisher-host.ts` / `snapshot-publisher-worker.ts`），主线程被阻塞时已提交帧仍会继续发布；`DeltaStreamDatabase` 的 delta 上传仍在主线程。
- **原生 Rust 发布 sidecar**（`sidecar/`，`netvfs-sidecar 0.1.0`）：面向“应用继续用普通 SQLite 写本地热库”的形态 B；sidecar 独占 PVC 租约、tail `<db>-wal`、把 patch-ahead 页增量应用到 `snapshot.db` 并推进 `state.json`，提供 `seed`/`run`/`restore`/`ctl`、TCP 或 Unix 控制面、HTTP 同步门禁（`--gate-listen` `/ready` 与 `/live`、`ctl gate`/`--require-gate`）、多 agent 模式（`--agents-root`/`--durable-root`，自动发现、seed 并恢复各 agent 与运行期动态创建的 subagent 库）、可配置的优雅关闭 drain/finish 预算（SIGTERM/SIGINT 与同步 `ctl stop`/`ctl drain`）与 [`sidecar/Dockerfile`](sidecar/Dockerfile)，不依赖 Node.js 运行时。已在 k3s 上真实 OpenClaw 2026.10.9 验证（421 MB agent 库、WS health/history/`chat.send`、发布 8 个 patch、restore 后 SHA-256 一致、冷重启通过），并完成覆盖 22 个库、运行期 subagent 建库、stale WAL 尾帧修复与 4 个恢复样本 `integrity_check=ok` 的五场景同步门禁验证。详见 [`sidecar/README.zh-CN.md`](sidecar/README.zh-CN.md) 与 [`docs/zh-CN/incremental-sync-pod-integration.md`](docs/zh-CN/incremental-sync-pod-integration.md) §1.3。

仓库同时提供**实测验证结果**、崩溃/完整性测试、Kubernetes PVC 使用指南、迁移手册，以及 **OpenClaw 2.x SQLite 迁移示例**。

---

## 仓库结构

```
sqlite-netvfs/
├─ README.md / README.zh-CN.md    # 英文 / 中文说明
├─ netvfs.so                       # 预编译 x86_64 Linux .so（sha256 6dda4664…d30ac991）
├─ src/netvfs.c                    # 扩展源码（C）
├─ Makefile                        # 构建 / 测试 / 压测目标
├─ python/sqlite_netvfs.py         # Python 加载器 + PRAGMA 预设
├─ tests/
│  ├─ test_smoke.py                # 扩展加载、计数器、延迟注入、组提交
│  ├─ test_classic.py              # 经典 SQLite ACID/锁/备份/恢复测试套件
│  └─ test_vfs_features.py         # 页校验、故障注入、延迟直方图
├─ drivers/ts-sqlite/              # 可选 TS 驱动：OpenClaw 适配、组提交、内联 netvfs
├─ sidecar/                        # 原生 Rust 发布 sidecar（形态 B；MSRV 1.71）+ Dockerfile
├─ scripts/                        # 基准、崩溃、快照与真实 NFS 测试脚本
├─ benchmarks/results/             # 原始 JSON 结果（模拟 + 真实 NFSv4.2）
├─ docs/
│  ├─ adoption-guide.md            # 分层收益与组合选型
│  ├─ pvc-guide.md                 # 如何选择与配置 PVC 形态
│  ├─ migration-runbook.md         # 安全切换 / 迁移 / 回滚清单
│  ├─ validation-report.md         # 实测结果与 H1-H14 覆盖情况（§1–§14）
│  ├─ validation-snapshot-apply.md # 验证报告第二部分：SnapshotApply、NFSv3 PVC 与 metrics（§15–§17）
│  ├─ validation-openclaw-sidecar.md # 验证报告第三部分：真实 OpenClaw、发布 worker 与 sidecar 端到端（§18–§26）
│  ├─ deltastream.md               # 增量 delta 流、冷加载调研与扩展下推方案
│  ├─ runtime-ops-and-index-layer.md # 运行时 ops 统计表、慢根因追溯与索引层方案
│  ├─ extension-capabilities.md    # 社区扩展能力调研与 C 层/驱动层分层
│  ├─ incremental-sync-pod-integration.md # Pod 前提（PID 1 单属主）、拓扑与文件 schema（§1–§3）
│  ├─ incremental-sync-integration-schema.md # 接入配置、API 形态与 OpenClaw 边界（§4–§7）
│  ├─ data-guarantees.md           # 已验证与未验证的数据保证
│  ├─ nfs-lab.md                   # 用 Docker 复现 NFSv4.2 测试端点
│  ├─ s3-object-store.md           # 可选 S3 对象存储后端（设计与协议，§1–§10）
│  ├─ s3-implementation-notes.md   # S3 OpenDAL 评估、实现状态与残余风险（§11–§14）
│  ├─ s3-k3s-lab.md                # S3 k3s MinIO 验证实验与实测结果
│  ├─ sidecar-resource-limits.md   # sidecar Kubernetes 资源起跑值与不同写负载下的 limit 推荐值
│  ├─ roadmap.md                   # 后续规划（S3 碎片化/扁平化、请求预算、保留策略、资源校准）
│  └─ zh-CN/                       # 以上文档的中文版（另含 sqlite-netvfs-adoption-validation-v2.md）
└─ examples/
   ├─ python_open.py
   ├─ k8s/                         # 通用 PVC 清单（RWO、RWX NFS、本地热库）
   └─ openclaw-migration/          # OpenClaw 2.x 迁移指南、工具与清单
```

---

## 发布产物

- [`v0.2.8`](https://github.com/daidaiJ/sqlite-netvfs/releases/tag/v0.2.8)：`netvfs-sidecar-0.1.0-linux-x86_64`（新增页级 ReSync：首次启动以及 WAL checkpoint/截断/复用/删除导致链重置时，将本地热库主文件与 `snapshot.db` 做页级 diff，补回边车尚未发布的 checkpoint 页；用本地库真实文件大小推进 `db_size` 以支持 VACUUM 收缩，并将 `resync_pending` 计入门禁；新增内嵌 SQLite 的 `netvfs-sidecar downgrade` 子命令，用于降级回 NFS 默认部署前把 WAL 库转回 rollback `DELETE` 模式；自动管理 OpenClaw 全局 `state/openclaw.sqlite` 并支持全新 Pod 空 durable 自动 bootstrap/恢复）、`sqlite-netvfs-driver-0.2.8.tgz`（SnapshotApply 同步/异步/worker 路径的 ReSync、原生切换的 snapshot identity 加固，以及降级脚本备用方案）、`netvfs.so`（与 v0.2.5 同一构建）以及 `SHA256SUMS`。
- [`v0.2.7`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.7)：`netvfs-sidecar-0.1.0-linux-x86_64`（新增多 agent 模式 `--agents-root`/`--durable-root`，自动发现并 seed/恢复各 agent 与运行期动态创建的 subagent 库；新增 HTTP 同步门禁 `--gate-listen`（`/ready`、`/live`）与 `ctl gate`/`--require-gate`；修复 checkpoint 后 WAL 尾部残留旧 salt 帧导致的 stale 尾部误报 `sync_stalled`/主容器 NotReady）、`sqlite-netvfs-driver-0.2.7.tgz`（与 v0.2.6 相同驱动代码，重新打包）、`netvfs.so`（与 v0.2.5 同一构建）以及 `SHA256SUMS`。
- [`v0.2.6`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.6)：`netvfs-sidecar-0.1.0-linux-x86_64`（SIGTERM/SIGINT 与同步 `ctl stop`/`ctl drain` 增加优雅关闭 WAL 排空、flush 与租约释放，并提供可配置的 `--drain-timeout-ms`/`--drain-quiet-ms`/`--finish-timeout-ms` 预算；修复 Pod 终止顺序导致 sidecar 退出后主容器写入的 WAL 帧丢失）、`sqlite-netvfs-driver-0.2.6.tgz`（与 v0.2.5 相同驱动代码，重新打包）、`netvfs.so`（与 v0.2.5 同一构建）以及 `SHA256SUMS`。
- [`v0.2.5`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.5)：`netvfs.so`（重新构建，含页校验、故障注入、按 op 直方图与 CRC32C/SSE4.2 热路径优化）、`sqlite-netvfs-driver-0.2.5.tgz`（SnapshotApply 发布 worker、租约心跳 worker、同步停滞看门狗、热路径优化、稳定性 harness）、`netvfs-sidecar-0.1.0-linux-x86_64`（原生 Rust 发布 sidecar 二进制；源码与 `sidecar/Dockerfile` 在仓库内）以及 `SHA256SUMS`。
- [`v0.2.4`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.4)：`sqlite-netvfs-driver-0.2.4.tgz`（SnapshotApply 干净重开快速路径，跳过重复整库拷贝与全库 `quick_check`，本地/durable 变化或崩溃仍完整恢复，并包含 v0.2.3 全部自愈修复）、`netvfs.so`（与 v0.2.2 同一构建）与 `SHA256SUMS`。
- [`v0.2.3`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.3)：`sqlite-netvfs-driver-0.2.3.tgz`（SnapshotApply 冷恢复保留本地热库文件身份；租约支持同机死进程立即接管、跨 Pod 在 `leaseWaitMs` 内等待到期，并对强删/损坏 owner 执行 fence）、`netvfs.so`（与 v0.2.2 同一构建）与 `SHA256SUMS`。
- [`v0.2.2`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.2)：`netvfs.so`（Linux x86_64，sha256 `5908c528…d7fa3bca`）、`sqlite-netvfs-driver-0.2.2.tgz`（编译后的 JS + `.d.ts`，SnapshotApply 在本地 POSIX 持久化路径默认直写，`fastLocalPath` 可开启优化）与 `SHA256SUMS`。
- [`v0.1.0`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.1.0)：初始 `netvfs.so` 与 `sqlite-netvfs-driver-0.1.0.tgz`（组提交 / 内联 netvfs 基线）。

## 快速开始

```bash
# 1) 使用预编译库（Ubuntu 24.04 / glibc；先校验 sha256）
sha256sum netvfs.so
# 6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991  netvfs.so

# 2) 或从源码重建（会下载 SQLite 3.45.1 amalgamation 头文件）
make

# 3) 运行冒烟测试 + 经典 SQLite 测试
make test

# 4) 演示
python3 examples/python_open.py /tmp/demo.db
```

在 Python 中加载：

```python
import sys; sys.path.insert(0, "python")
import sqlite_netvfs as nv

conn = nv.connect("/mnt/pvc/state.db", preset="rwx_nfs_single_writer")
conn.execute("INSERT INTO kv(id, v) VALUES(1, x'00')")
print(nv.stats(conn)["cnt"])   # 进程级计数器的单连接视图
```

加载扩展后的连接可使用以下 SQL 函数：

```sql
SELECT netvfs_config('sync_us', 5000);   -- 预发环境延迟注入
SELECT netvfs_config('group', 0);        -- 除非目标存储证明有收益，否则保持 0
SELECT netvfs_stats();                   -- JSON 配置 + 计数器
SELECT netvfs_reset();
```

环境要求：Linux x86_64/glibc（预编译库在 Ubuntu 24.04 / glibc 2.39 上链接，要求 GLIBC ≥2.33；旧发行版请用 `make` 重建）、支持 `ENABLE_LOAD_EXTENSION` 的 SQLite（已用 3.45.1 测试）。库链接了 `-Wl,-z,nodelete`：缺少该选项时，首个连接关闭触发 `dlclose` 会注销进程级 VFS，导致下一个连接崩溃。

---

## 实测结果（SQLite 3.45.1，Ubuntu 24.04，16 vCPU，ext4）

两套环境：(a) VFS 延迟注入固定配置 `sync=5ms, meta=1ms, lock=0.2ms, write=10µs`；(b) 同主机 Docker 搭建的**真实 NFSv4.2 端点**（`nfs-server` + 两个独立 netns 客户端，`vers=4.2,hard,timeo=600,retrans=2`）。结果仅作相对指标；上线前请在目标端点复测。

| 负载 | 结果 | 来源 |
|---|---|---|
| 模拟网络基线：DELETE+FULL autocommit | 39.4 txn/s，p50 24.56ms，每事务 3 次 fsync + journal 创建/删除 + 锁 | `benchmarks/results/bench.json` |
| 每事务批量 100 行（模拟） | 3,633–3,752 行/s（约为单行 92×） | `bench.json` |
| 真实 NFS 基线：DELETE+FULL autocommit | 95.8 txn/s，p50 10.18ms（3 次中位 90.0） | `nfs_single.json`、`nfs_quick_v42.json` |
| 真实 NFS：PERSIST+FULL autocommit | **145.8 txn/s（比 DELETE +52%）**；create+fsync+unlink p50 5.61ms 在 NFS 上很贵 | `nfs_single.json`、`nfs_raw.json` |
| 真实 NFS：PERSIST+FULL+EXCLUSIVE | **315.1 txn/s（2.2×），p50 2.63ms** | `nfs_single.json` |
| 真实 NFS：PERSIST+EXCLUSIVE batch100 | **12,918 行/s** | `nfs_single.json` |
| 本地热库（WAL+NORMAL）+ 在线快照循环（等待 250 ms + 拷贝） | 本地 2.6–3.2 万 txn/s；快照 mean 43.5 ms / max 56.6 ms，`integrity_check=ok`，RPO 最坏观测 ≤307 ms（最后快照滞后 8,049 行 ≈250 ms 写入量） | `snapshot.json` |
| 模拟串行 RPC 下 `group=1`（syncfs） | syncs/txn 3.00→0.49；65.2→150.4 txn/s | `bench.json` |
| 真实 NFSv4.2 上 `group=1`（8 线程 × 8 库） | PERSIST +24%（p50 60.8→55.4 ms，p99 160.7→81.8 ms），DELETE −10%，WAL −23%；`syncfs` p50 1.38 ms vs `fsync` 0.33 ms → **保持关闭** | `nfs_multi.json`、`nfs_raw.json` |

关于组提交：`netvfs.so` 的 `group=1` 是 VFS 层的 `xSync` 合并器（同一进程内跨数据库文件每批只发一次 `syncfs(2)`），不会合并 SQLite 事务、journal 写入、锁或 SQL 语句。应用/驱动层的组提交（例如 liustack/sqlite 把多个 goroutine 的语句折叠进一个事务）能同时消除每事务的 journal 与锁往返，因此其收益不能直接套用到可加载 VFS 扩展上。真实 NFSv4.2 上只有 PERSIST 路径有提升（减少的 sync 次数抵消了 `syncfs` 贵 4.2 倍的代价）；DELETE 与 WAL 均退化，因此默认保持 `group=0`。

安全结论：

- **必须单写者。** 两个独立 NFS 客户端并发写同一个 DELETE 库时出现 `disk I/O error`（B 写入 198/200）；WAL 库第二个客户端在 `PRAGMA journal_mode=WAL` 失败；EXCLUSIVE 持锁时第二写者被 `database is locked` 拒绝。
- **共享/RWX 挂载禁用 WAL。** WAL 之所以快，是因为 NFS 客户端页缓存缓冲了写入（`WAL+NORMAL` 每事务 0 次 fsync）；`-shm` 只在进程/主机本地有效。
- **不要用 `noac` 或 `nolock`。** `noac` 吞吐降到 0.4–0.7×；`vers=4.1` ≈ `4.2`；`nolock` 被 SQLite 的网络存储规则拒绝。
- **PERSIST 读开销与修复。** 保留的清零 `-journal` 会让 SQLite 每次读取/打开都探测 journal 头；扩展的 `journal_cache` 在单写者下消除重复探测，`locking_mode=EXCLUSIVE` 在每库单连接下消除每事务重复探测。新进程对每个库仍执行一次真实探测。
- **崩溃恢复：** 7 种单库模式 × 5 轮 + 4 种多库组提交模式 × 3 轮 + 7 种真实 NFS 模式 × 4 轮 `kill -9` 全部通过（`integrity_check=ok`）。**未覆盖断电**。

完整表格与限制见 [`docs/zh-CN/validation-report.md`](docs/zh-CN/validation-report.md)（§1–§14）、[`docs/zh-CN/validation-snapshot-apply.md`](docs/zh-CN/validation-snapshot-apply.md)（§15–§17）与 [`docs/zh-CN/validation-openclaw-sidecar.md`](docs/zh-CN/validation-openclaw-sidecar.md)（§18–§26）。

---

## TypeScript 驱动（可选：组提交 / 内联 netvfs）

OpenClaw 使用 Node 内置 `node:sqlite` 的 `DatabaseSync`。 [`drivers/ts-sqlite/`](drivers/ts-sqlite/README.zh-CN.md) 提供：

- `openOpenClawDatabaseSync(path, opts)`：与 `DatabaseSync` 同形的同步门面，套用 OpenClaw 文件系统策略；可选内联 `netvfs.so`（`file:...?vfs=netvfs`、计数器、扩展 `group=1`、`journalCache`）与 `lockingMode: "EXCLUSIVE"` 选项，不读环境变量。
- `openOpenClawGroupCommitDatabase(path, opts)`：`write(tx => ...)` 把并发回调合并为一个事务/一次 COMMIT，每个回调带独立 `SAVEPOINT` 做错误隔离。
- `openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, opts)` / `openSnapshotApplyDatabase(opts)`：本地热 WAL 库 + 页级增量写入 PVC 上物化的 `snapshot.db`（零 compaction），可选运行时 ops 慢根因归因与轻量内存 `metrics`。
- `LeaseHeartbeat` + `SyncWatchdog` + `PublisherWorkerHost`：租约续期与 SnapshotApply 的 WAL 捕获/patch 发布都运行在 `worker_threads` worker（写入口用 `SharedArrayBuffer`/`Atomics` 同步检查，被 fence 的写抛 `ERR_FENCED`）；看门狗在超过 `syncStallTimeoutMs` 后以 `ERR_SYNC_STALE` 拒绝写入。已在本地、k3s XFS 与 k3s NFSv4.2 PVC 上通过七场景稳定性验证（各 14/14），并通过两个 SnapshotApply 门面的 worker 测试（6/6，主线程阻塞期间仍发布）；驱动全量测试 72 项：68 通过、4 跳过（原生 `.so`）、0 失败。详见 [`docs/zh-CN/validation-openclaw-sidecar.md`](docs/zh-CN/validation-openclaw-sidecar.md) §19–§20。Pod 部署前提（单属主进程，通常为容器 PID 1）、文件/配置 schema、A/B/C 形态选型与最小落地清单见 [`docs/zh-CN/incremental-sync-pod-integration.md`](docs/zh-CN/incremental-sync-pod-integration.md)；热路径优化（SSE4.2/slice-by-8 CRC32C、写计数去锁、发布 gate 与 SQL 分类缓存）的实测见 §21。

真实 NFSv4.2 回环实测（Node 24.14.0、SQLite 3.51.2、8 个异步写者、`windowMs=2`，`bench/results/nfs-v42.json`）：

| 模式 | autocommit | 驱动组提交 | fsync/操作 | 内联 netvfs + 驱动组提交 |
|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | 567.2 ops/s（6.2×，p50 13.8 ms） | 0.375 | 584.8 ops/s |
| PERSIST+FULL | 126.9 ops/s | 718.4 ops/s（5.7×，p50 9.3 ms） | 0.50 | 656.1 ops/s |
| WAL+NORMAL | 271.0 ops/s | 1,448.1 ops/s（5.3×） | 0 | 1,384.5 ops/s |

容器回环参考（`bench/results/openclaw-e2e-nfs-opt{1,2,3}.json`）：原版 OpenClaw NFS 基线 13.6–14.8 turns/s；直连 NFS 全栈 245.0–261.6 turns/s；本地热库 1,817.8–1,975.5 turns/s。这些倍数属于特定环境，部署判断以下方跨节点基线为准。

这里的 turns/s 是驱动层 E2E 指标；上文“实测结果”表中的 95.8/145.8/315.1 txn/s 是原生 sqlite3 单连接 autocommit 的独立基准。

跨节点 k3s 验证是部署基线（`bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`）：Ubuntu 节点 `10.254.254.105` 提供 NFSv4.2，Pod 固定调度在 CentOS worker `10.254.254.103`，连续 8 次运行，全部 `integrity_check=ok`。原版 OpenClaw NFS 基线（DELETE+FULL、同步 `DatabaseSync`）为 34.3–114.6 turns/s（中位 80.3，波动大）；`PERSIST+FULL` 42.5–77.2（51.1，约 0.64×）；`PERSIST+FULL+EXCLUSIVE+journal_cache` 87.7–130.2（102.2，约 1.3×）；驱动组提交 161.9–688.5（465.2，约 5.8×）；组提交 + `EXCLUSIVE` 425.7–1090.6（687.1，约8.6×）；直连 NFS 全优化 425.3–1000.5（603.5，约 7.5×）；本地热库 WAL+NORMAL + 250 ms 快照 1,706.8–2,357.6（2,102.2，约 26×）；**1+1+1 全优化叠加（本地热库 + 组提交 `windowMs=0` + `netvfs.so` + 250 ms 快照）2,332.2–2,765.9（2,518.2，约 31×）**。运行间波动较大，请使用中位数与范围。完整矩阵与分层指南：[`docs/zh-CN/adoption-guide.md`](docs/zh-CN/adoption-guide.md) 及 [`docs/zh-CN/validation-report.md`](docs/zh-CN/validation-report.md) §12。

**NFSv3 PVC 与 SnapshotApply：** 跨节点 NFSv3 PVC（`vers=3,hard,timeo=600,retrans=2,local_lock=none`）上，同步 SnapshotApply 门面达到 597.7 turns/s（同次 v3 原版 28.8 的 20.8×），state 冷恢复 28.50 ms，零 compaction；48 轮 Snapshot-apply 总写入 12.61 MB（全量快照 315.41 MB），冷恢复 40.34 ms（delta golden 路径 509.39 ms）。本实验环境 NFSv3 吞吐约为 NFSv4.2 的 63%，存储支持时优先 v4.2。生产 NAS 使用 NFSv3 时需核对 `rpcinfo` 中的 `nlockmgr`，并做跨节点 `BEGIN IMMEDIATE` 竞争检查（必须返回 `database is locked`）；详见 [`docs/zh-CN/validation-snapshot-apply.md`](docs/zh-CN/validation-snapshot-apply.md) §16。

**相对本地 SQLite 的端到端实测：** 同一跨节点实验里，Pod 本地无快照 `WAL+NORMAL` 参考中位 3,418.6 turns/s（约 43× 原版 NFS 基线）；`1+1+1` 全优化叠加中位 2,518.2 turns/s（约 31×），约为该本地参考的 74%（低约 26%），同时提供 PVC 持久化与快照恢复（Pod 丢失 RPO ≈ 250 ms + 单轮快照周期，中位上界约 305 ms，最坏观测约 370 ms）。这组数字是端到端场景对比，不是纯快照 A/B：本地参考使用同步驱动，没有组提交、扩展和快照，且运行间波动大（1,496.3–3,525.9）；差距不能全部归因于快照。独立的本地快照 A/B（`benchmarks/results/snapshot.json`）中，开启 250 ms 定期快照的写入 32,380.7 tps，无快照 26,369.1 tps，定期快照未显示吞吐回归；跨节点 E2E 的写阶段仅约 43–51 ms，250 ms 周期快照在计时窗口内未触发，快照耗时与吞吐也无明显相关。

**全异步/按需快照模式：** 快照 sidecar 本就是独立进程，不阻塞写事务；如果需要完全去掉周期定时器，将 `SNAPSHOT_INTERVAL` 设为 `0`（K8s 示例与 E2E `--snapshot-interval-ms 0` 均支持）。此时 sidecar 只在收到 `SIGUSR1`（E2E 为 IPC `snapshot`）或优雅退出（`SIGTERM`/`SIGINT`）时发布快照；RPO 变为距上次快照的时间，强杀进程可能丢失上次快照之后的全部写入。

同步策略可类比 MySQL 的 WAL/binlog 刷盘选项，但每档约束以 SQLite 语义为准：

| 模式 | 配置 | 类比 | 实际持久性边界 |
|---|---|---|---|
| 提交同步 + 周期快照 | 热库 `synchronous=FULL`；`SNAPSHOT_INTERVAL=250ms` | 类似 `innodb_flush_log_at_trx_commit=1` + 周期全量备份 | 进程崩溃不丢本地已提交事务；PVC RPO ≈ 间隔 + 拷贝；断电取决于本地盘与快照 `fsync` |
| 当前默认（组提交 + 周期快照） | 热库 `WAL+NORMAL`；`SNAPSHOT_INTERVAL=250ms` | 类似 `innodb_flush_log_at_trx_commit=2` + 周期备份 | `kill -9` 不丢已提交；突然断电可能丢失最近本地提交；PVC RPO ≈ 250 ms + 单轮 |
| 全异步/按需快照 | `SNAPSHOT_INTERVAL=0`；`SIGUSR1` 或优雅退出触发 | 类似 `=0`/按需刷盘 | 强杀丢失上次快照之后的全部写入；优雅退出发布最终快照 |
| 异步 WAL 段复制（**未实现**） | 持续上传本地 WAL 段 + 周期基线快照 | 类似 binlog 异步复制 / 调整 `sync_binlog` | 设计目标是把 RPO 压到上传间隔；需实现背压、尾部重放与恢复演练 |

语义、限制与完整数据：[`drivers/ts-sqlite/README.zh-CN.md`](drivers/ts-sqlite/README.zh-CN.md) · [English](drivers/ts-sqlite/README.md)。

---

## 优化分层与采纳指南（摘要）

[`docs/zh-CN/adoption-guide.md`](docs/zh-CN/adoption-guide.md) 把方案拆成四个可独立采纳的层，并给出跨节点 k3s NFSv4.2 PVC 的实测收益（8 次运行，中位 turns/s 对比原版 80.3；原版基线范围 34.3–114.6）：

| 层 / 组合 | 增加什么 | 跨节点中位结果 |
|---|---|---|
| **L1 适配层** | OpenClaw 存储策略、`PERSIST+FULL`、可选 `lockingMode=EXCLUSIVE`、内联 `netvfs` | 仅 `PERSIST+FULL` 51.1（约 0.64×）；加 `EXCLUSIVE` + `journal_cache` 102.2（约 1.3×） |
| **L2 定制驱动** | 通过 `write(tx => ...)` 做组提交 | 465.2（约 5.8×）；加 `EXCLUSIVE` 687.1（约 8.6×） |
| **L3 VFS 扩展** | `netvfs.so`、`journal_cache=1` | 依赖环境；启用组提交后没有稳定增量收益 |
| **L4 本地热库** | 本地 `WAL+NORMAL` + 250 ms 快照 sidecar 到 PVC | 2,102.2（约 26×）；RPO ≈ 250 ms + 单轮快照周期 |
| **1+1+1 全优化叠加** | L1 + L2（`windowMs=0`）+ L3 + L4 | **2,518.2（约 31×）**；RPO ≈ 250 ms + 单轮快照周期 |

各层消除不同瓶颈，收益不能简单相加。按持久性目标、连接模型以及写入调用点能否改造来选择；指南包含按部署场景的选择表与约束。

---

## PVC 使用指南（摘要）

| 存储 | 形态 | 起步配置 |
|---|---|---|
| **RWX（NFS/CephFS）** | **首选：** 本地热库（`emptyDir`/本地 PV）+ 在线快照或 Litestream/LTX 到 PVC | 热库：`WAL`、`synchronous=NORMAL`、`busy_timeout=30000`、`temp_store=MEMORY`；快照：backup API → fsync → 原子 rename → 目录 fsync |
| **RWX，必须直接跑 SQLite** | 仅单写者（`replicas:1`、`strategy: Recreate`）；优先 `PERSIST`；批量写 | `journal_mode=PERSIST`、`synchronous=FULL`、`busy_timeout=30000`、`temp_store=MEMORY`、`cache_size=-65536`；仅每库单连接时用 `EXCLUSIVE` |
| **RWO 块设备 PVC**（Ceph RBD / Longhorn / iSCSI） | 单 Pod 写者 | `journal_mode=WAL`、`synchronous=NORMAL`（或 `FULL`）、`busy_timeout=30000`、`Recreate`、节点 fencing |

细节、清单与 FAQ：[`docs/zh-CN/pvc-guide.md`](docs/zh-CN/pvc-guide.md) · 清单位于 [`examples/k8s/`](examples/k8s/)。

迁移/切换/回滚清单：[`docs/zh-CN/migration-runbook.md`](docs/zh-CN/migration-runbook.md)。

---

## 数据保证与经典 SQLite 测试

- `tests/test_classic.py`（`make test-classic`）通过 `netvfs` 验证：ACID 提交/回滚、savepoint、约束原子性、外键、DELETE/TRUNCATE/PERSIST/WAL 模式、WAL checkpoint、`integrity_check`/`quick_check`、损坏页检测、在线备份/恢复、并发备份快照、`VACUUM`/`VACUUM INTO`/8K 页、锁竞争 + `busy_timeout`、EXCLUSIVE 保护、多线程组提交，以及 DELETE/PERSIST/WAL/组提交模式下的 `kill -9` 恢复。
- `tests/test_vfs_features.py`（`make test-vfs-features`）验证 P0 扩展能力：32 桶延迟直方图、配置键、全部故障注入类型（含 `after`/`count`/路径后缀过滤），以及 rollback 与 WAL 模式下的页校验和损坏检测（`SQLITE_IOERR_DATA`）。
- 崩溃测试脚本：`scripts/crash.py`、`scripts/crash_multi.py`、`scripts/nfs_crash.py`；快照一致性原型：`scripts/snapshot.py`。
- 已验证与未验证内容（进程崩溃 vs 断电、单写者、毫秒级 RPO）：[`docs/zh-CN/data-guarantees.md`](docs/zh-CN/data-guarantees.md)。

数据损失摘要（毫秒口径）：

| 场景 | 进程崩溃（`kill -9`） | 断电 / 存储故障 | 坏页 / 脏页 |
|---|---|---|---|
| 本地热库 WAL+NORMAL + 250 ms 快照循环 | 0 ms | 单库原型最坏观测 RPO ≤307 ms（拷贝 mean 43.5 / max 56.6 ms）；跨节点 5 库 OpenClaw 风格 E2E 周期在 1+1+1 组合下均值 34.6–76.6 ms / 最大 36.7–120.2 ms（同步本地热库 33.6–119.2 / 36.0–120.4），上界 ≈250 ms + 单轮（中位约 305 ms，最坏观测约 370 ms）；断电未测 | 0 页 |
| NFS 单写者 PERSIST/DELETE + FULL / EXCLUSIVE / 组提交 | 0 ms | 未测 | 0 页 |
| RWO 块设备 WAL+FULL 或 WAL+NORMAL | 0 ms | 未测；WAL+NORMAL 断电丢失窗口没有毫秒级上界 | 0 页 |
| NFS WAL+NORMAL（仅单客户端，禁用于 RWX） | 0 ms | 无法量化：每事务 0 次 fsync，页缓存回写窗口可达秒级 | 0 页（单客户端） |

---

## OpenClaw 2.x SQLite 迁移示例

OpenClaw 新版 SQLite 模式（共享 state 库 + 每 agent 独立库）有自己的文件系统策略：本地 → WAL，NFS/SMB → rollback（`DELETE`），SSHFS → 拒绝。在跨节点 k3s NFSv4.2 PVC 上，原版 DELETE+FULL 基线中位 80.3 turns/s（范围 34.3–114.6）；`PERSIST+FULL` 约 0.64×，`PERSIST+FULL+EXCLUSIVE+journal_cache` 约 1.3×，驱动组提交约 5.8×，组提交 + `EXCLUSIVE` 约 8.6×，直连 NFS 全优化约 7.5×，本地热库 + 快照约 26×（中位 2,102.2 turns/s），累加全部优化项的 1+1+1 组合（本地热库 + 组提交 `windowMs=0` + `netvfs.so` + 快照）约 31×（中位 2,518.2 turns/s）。RWX 下仍以本地热库为架构方向，代价是快照式 RPO。

示例项目包含迁移指南、预检与离线迁移工具、Kubernetes 清单：

- [`examples/openclaw-migration/README.md`](examples/openclaw-migration/README.md)（[English](examples/openclaw-migration/README.en.md)）
- `examples/openclaw-migration/tools/openclaw_preflight.py` — 文件系统/策略检查 + 每库完整性/journal 检查
- `examples/openclaw-migration/tools/openclaw_migrate.py` — 离线 backup-API 迁移，含 fsync/原子 rename/manifest/行数校验
- `examples/openclaw-migration/k8s/` — RWO 块设备、RWX NFS 单写者、本地热库+快照清单
- [`examples/openclaw-migration/results/openclaw-pvc-validation.md`](examples/openclaw-migration/results/openclaw-pvc-validation.md) —— 含 OpenClaw 风格端到端负载对比（启动、历史读取、turn、删除、快照 sidecar）（[English](examples/openclaw-migration/results/openclaw-pvc-validation.en.md)）
- [`examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`](examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json) —— 真实 OpenClaw 2026.10.9 二进制证据：本地 XFS 与 NFSv4.2 PVC 上的 Gateway WS `health`/`sessions.list`/`chat.history`、`doctor`、session SQLite inspect 与冷重启持久化（可复用探针 `examples/openclaw-migration/tools/openclaw_gateway_ws_probe.mjs`）

---

## 限制与免责声明

- 预编译 `netvfs.so` 基于 Ubuntu 24.04 x86_64 上的 SQLite 3.45.1 头文件编译；上线前请用 `make test` 在你的运行环境验证 ABI。
- 验证使用**同主机 Docker 回环 NFSv4.2** 端点，不是跨机网络；真实网络 RTT、服务端重启与网络分区下的延迟/吞吐和故障模式会不同。
- 真实 OpenClaw 2026.10.9 二进制验证已覆盖本地 XFS 与 NFSv4.2 PVC 上的 Gateway WebSocket `health`/`sessions.list`/`chat.history`、冷重启持久化、`openclaw doctor` 与 `--session-sqlite inspect`（`docs/zh-CN/validation-openclaw-sidecar.md` §18）。未验证：断电持久性、RWO 块设备（Ceph RBD/Longhorn）、跨主机故障切换/fencing、真实二进制的持续并发 turn 写路径、真实 Gateway 接入 netvfs SnapshotApply shim（多句柄并发打开失败；Pod 部署前提为单属主进程、通常即容器 PID 1，见 [`docs/zh-CN/incremental-sync-pod-integration.md`](docs/zh-CN/incremental-sync-pod-integration.md)）、`nolock`。
- `group=1` 为实验项，取决于后端同步成本；默认 `group=0`。`journal_cache` 与 `lockingMode=EXCLUSIVE` 假设单写者（`EXCLUSIVE` 还要求每库单连接）；新进程在缓存生效前对每个库执行一次真实热 journal 探测。`netvfs_config` 为进程级全局配置；生产环境不要开启延迟注入。`page_checksum` 仅对通过 `netvfs_reserve_bytes()` 显式设置 8 字节保留区的数据库生效（走 `sqlite3_file_control`；SQLite 3.45.1 无 `PRAGMA reserve_bytes`），故障注入与配置均为进程级全局状态，仅用于验证环境。

## 许可证

MIT — 见 [LICENSE](LICENSE)。
