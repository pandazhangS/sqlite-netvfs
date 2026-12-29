# sqlite-netvfs-driver（TypeScript）

[English](README.md) | **简体中文**

面向 OpenClaw 风格 `node:sqlite`（`DatabaseSync`）负载的可选 TypeScript SQLite 驱动层，用于网络存储 PVC。它组合五项相互独立的能力：

1. **兼容 OpenClaw 的同步门面**：`openOpenClawDatabaseSync()` 按与 OpenClaw 相同的文件系统策略配置连接（本地 → `WAL+NORMAL`，共享文件系统 → `DELETE` 或 `PERSIST` + `FULL`，SSHFS 直接拒绝），返回与 `DatabaseSync` 同形的对象。
2. **内联 `netvfs.so`**：传入 `netvfs` 选项后以 `file:<path>?vfs=netvfs` 打开，在同一连接内加载 C 扩展，并通过 SQL 暴露计数器与可选的 `group=1` 配置。
3. **驱动层组提交**：`openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` 把并发的 `write()`/`transaction()` 回调合并进一个 SQLite 事务、一次 `COMMIT`（`synchronous=FULL` 下合并为一组 fsync）。
4. **DeltaStream 增量同步（`src/deltastream/`）**：本地热 SQLite + 页级 WAL delta + 共享目录定时 manifest 发布，替代定时全量快照；包含增量组提交、统计表驱动的冷热虚拟分片、启动预取规划与增量 compaction。基准负载下写入共享目录的字节比定时全量快照少 **63.96×**（写放大 154.26× → 2.41×）。详见 [`../../docs/zh-CN/deltastream.md`](../../docs/zh-CN/deltastream.md)。
5. **Snapshot-apply 策略（`SnapshotApplyDatabase`，以及面向 OpenClaw `DatabaseSync` 调用点的同步 `SnapshotApplySyncDatabase`）**：本地热 WAL 库 + patch-ahead 日志 + 页级原地写入共享目录上物化的 `snapshot.db`，支持幂等崩溃重放与单写者租约 fencing，无 shard 重组、无 compaction。当 `durableDir` 检测为本地 POSIX 文件系统时，工厂默认跳过该优化，直接以 SQLite 打开 `durableDir/snapshot.db`（`mode: "direct"`、`restoreInfo.mode: "direct"`）；传 `fastLocalPath: true` 可在本地持久化路径上仍使用本地热库路径。实例内部把 `runtime_ops`、`runtime_op_spans`、`cold_start_phases`、`query_plan_stats` 写入本地统计库，并把冷启动/历史查询慢归因到瓶颈（`nfs_read`、`nfs_write`、`metadata_rpc`、`local_fsync`、`sql_scan`、`sql_table_lookup`、`sql_index_lookup`、`temp_sort` 等）。同步门面直接包 `SqliteDriver`，提供与 `DatabaseSync` 同形的 `prepare/exec` 接口，并自动归类被代理的语句。

无外部运行时依赖：使用 Node 内置 `node:sqlite`（Node 24+；已在 Node 24.14.0、SQLite 3.51.2 验证）。源码是可擦除 TypeScript，Node 24 可直接运行（更老的 Node 22.6+ 可加 `--experimental-strip-types`）。

## 安装

编译后的包（`dist/*.js` + `*.d.ts`，无运行时依赖）作为 GitHub Release 附件发布：

```bash
npm install https://github.com/pandazhangS/sqlite-netvfs/releases/download/v0.2.2/sqlite-netvfs-driver-0.2.2.tgz
```

同一 Release 还附带原生库 `netvfs.so`（Linux x86_64）与 `SHA256SUMS`。

## 快速开始

```ts
import {
  GroupCommitDatabase,
  openOpenClawDatabaseSync,
  openOpenClawGroupCommitDatabase,
  openOpenClawSnapshotApplyDatabaseSync,
  openSnapshotApplyDatabase,
} from "sqlite-netvfs-driver";

// 1) 同步 drop-in，替换 OpenClaw 的 new DatabaseSync(path):
const db = openOpenClawDatabaseSync("/data/openclaw/state.db");
db.prepare("INSERT INTO kv(id, v) VALUES(?, ?)").run(1, "x");
db.close();

// 2) 同一门面内联加载 C 扩展（vfs=netvfs）:
const nv = openOpenClawDatabaseSync("/mnt/nfs/state.db", {
  storageKind: "shared_network",
  networkJournalMode: "PERSIST",      // 真实 NFSv4.2 比 DELETE +52%
  netvfs: { soPath: "/opt/sqlite-netvfs/netvfs.so", group: 0 },
});
console.log(nv.netvfsStats().cnt);    // VFS 计数器：syncs、writes、bytes...
nv.close();

// 3) 驱动层组提交（异步调用点）:
const gc = openOpenClawGroupCommitDatabase("/mnt/nfs/state.db", {
  storageKind: "shared_network",
  networkJournalMode: "PERSIST",
  windowMs: 2,
  maxBatch: 64,
  netvfs: { soPath: "/opt/sqlite-netvfs/netvfs.so", group: 0 },
});
await Promise.all([
  gc.write((tx) => tx.run("INSERT INTO kv(id, v) VALUES(?, ?)", 1, "a")),
  gc.write((tx) => tx.run("INSERT INTO kv(id, v) VALUES(?, ?)", 2, "b")),
]);
await gc.flush();
console.log(gc.stats());              // { batches, commits, ops, avgBatchSize, ... }
await gc.close();

// 4) Snapshot-apply 策略：本地热库 + 持久化 snapshot.db + patch-ahead 日志:
const sdb = await openSnapshotApplyDatabase({
  localPath: "/hot/openclaw/state.db",
  durableDir: "/pvc/openclaw/dsvfs",
  policy: {
    group_commit_window_ms: 5,
    delta_flush_interval_ms: 100,
    local_storage_limit_bytes: 10 * 1024 * 1024,
  },
  runtimeOps: {
    dbPath: "/hot/openclaw/runtime-ops.db",
    exportPath: "/pvc/openclaw/runtime-ops-summary.json",
  },
});
await sdb.write((tx: any) =>
  tx.run("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)", 1, Date.now(), "user", "hi"),
);
await sdb.flush();
await sdb.read(
  (tx: any) => tx.all("SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50", 1),
  {
    phase: "warm",
    op_group: "history_read",
    op_name: "query_session_last50",
    sql_text: "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50",
  },
);
console.log(sdb.runtimeOpsRootCause("query_session_last50")); // { dominant, breakdown: [...] }
console.log(sdb.runtimeOpsSummary());                         // { ops, bottlenecks, cold_start, query_plans, root_causes }
await sdb.close();

// 5) 面向 OpenClaw DatabaseSync 调用点的同步 SnapshotApply 门面:
const sdbSync = openOpenClawSnapshotApplyDatabaseSync(
  "/hot/openclaw/state.db",
  "/pvc/openclaw/state",
  {
    storageKind: "shared_network",
    tickIntervalMs: 20,
    runtimeOps: { dbPath: "/hot/openclaw/runtime-ops.db" },
  },
);
sdbSync.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(
  1,
  Date.now(),
  "user",
  "hi",
);
sdbSync.flush(); // 强制 WAL 捕获 + patch 应用；close() 也会冲刷
console.log(sdbSync.prepare("SELECT COUNT(*) AS n FROM messages").get());
console.log(sdbSync.runtimeOpsRootCause("query_recent_sessions"));
sdbSync.close();
```

`SnapshotApplyDatabase` / `SnapshotApplySyncDatabase` 的持久化布局：`snapshot.db`（单文件物化 SQLite 快照）、`patches/patch-NNNNNNNN.dsp`（页 delta + CRC）、`state.json`（`{ seq, db_size, page_size, updated_at, snapshot }`，其中 `snapshot` 记录快照文件的 `dev/ino/size/mtime_ns/ctime_ns/change_counter/header_sha256` 身份）、`policy.json`，以及单写者租约 `owner.json`/`leases/`。`durableDbPath` 可把物化快照指向原生库文件（如 `state.db`，相对路径基于 `durableDir` 解析）；当该文件存在而 `state.json` 缺失或无效时，首次打开会接管该 SQLite 文件（校验 SQLite 头/页大小，恢复或清理原生遗留的 `-wal`/`-shm`/`-journal`，生成 `seq: 0` 的 `state.json`）并走正常冷恢复，不再用 `localPath` 覆盖；存在 pending patch 且缺有效 `state.json` 时拒绝自动接管（`ERR_DURABLE_ORPHAN_PATCHES`）。存在 `seq > state.seq` 的 pending patch 时，如果快照内容身份与 `state.json` 记录不一致（包括原生写入、或 SQLite sidecar 需要恢复），启动会拒绝重放并抛 `ERR_DURABLE_SNAPSHOT_MODIFIED`；旧的 `state.json` 缺少 `snapshot` 身份时抛 `ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING`。没有 pending patch 时会刷新 `state.json` 的快照身份并允许原生写入后的重新接管。当 `durableDir` 为本地 POSIX 文件系统时，默认直写模式不创建任何辅助文件：由 SQLite 直接以 WAL 写入 `durableDir/snapshot.db`，`localPath` 不被使用。冷启动先幂等重放 `seq > state.seq` 的 pending patch，再把 `snapshot.db` 拷贝到 `localPath` 并执行 `PRAGMA quick_check`。`localPath` 已是普通文件时原地覆盖以保持 `dev/ino` 不变（`restoreInfo.local_identity_preserved`），文件缺失或原地覆盖失败时回退为原子替换。干净 `close()` 会在 `localPath` 同目录写入对齐标记（`.<basename>.netvfs-align.json`，见 `localAlignMarkerPath`）；下次打开校验标记与 durable `state.json`、快照 stat、快照头部 `change_counter`/`header_sha256`、本地文件 stat/头内容一致后消费标记，跳过整库拷贝与 `PRAGMA quick_check`（`restoreInfo.restore_skipped: true`、`bytes: 0`）；同尺寸原生更新即使时间戳碰撞也会因头部内容身份不同而回退完整恢复。本地文件变化、durable 被其他 Pod 发布、存在 pending patch、WAL/journal 非空、fence 或崩溃时都会回退完整恢复。租约记录 `boot_id`/`pid_ns`：同 host/boot/PID 命名空间的死进程立即接管，其他 Pod 的租约在 `leaseWaitMs` 内等待到期后再接管，否则抛 `ERR_LEASE_HELD`；损坏的 `owner.json` 视为缺失，旧 writer 在下次 flush 时被 fence（`ERR_FENCED`）。`write()`/`read()` 支持可选的 `SnapshotApplyOpMeta`（`phase`、`op_group`、`op_name`、`sql_text`），让运行时统计与查询计划带上调用方语义。两个门面在 snapshot-apply 路径下都由共享 `PublisherWorkerHost` 的独立 worker 线程执行 WAL 捕获与 patch 发布（`snapshot-publisher-host.ts` + `snapshot-publisher-worker.ts`）：主线程在写入口、`flush()`、`checkpointLocal()`、`getState()`、`stats()` 等位置通过 `SharedArrayBuffer` + `Atomics` 同步状态，`flush()` 发送 `FLUSH` 命令并等待 ACK，`checkpointLocal()` 先 flush 并 `PAUSE` worker、执行 `PRAGMA wal_checkpoint(TRUNCATE)` 后再 `RESUME`；主线程被同步代码阻塞时，已提交 WAL 帧仍由 worker 发布。`DeltaStreamDatabase` 的 delta 上传仍依赖主线程 metrics/manifest。`SnapshotApplySyncDatabase` / OpenClaw 适配器支持 `shutdownSignals`（适配器默认 `true`），在 `SIGTERM`/`SIGINT` 到达时先同步 `close()` 冲刷 patch 并释放租约，再交回默认信号退出。切换回原生 SQLite 前可用 `inspectSnapshotApplyHandoff()` / `assertCleanSnapshotApplyHandoff()` 校验：无有效 pending patch、无活跃租约、无 SQLite sidecar、快照内容身份与 `state.json` 一致；失败抛 `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`。

### 原生裸库 ↔ SnapshotApply 部署切换

切换前提是**同一时刻只有一个写者**：Kubernetes 使用 `replicas: 1` 和 `strategy.type: Recreate`（同一 Deployment 改配置，或先把旧 Deployment 缩到 0 并等 Pod 完全退出再启动另一种形态）。退出必须走干净关闭（`close()` 或适配器默认的 `shutdownSignals`）。反向切回原生前先校验 `assertCleanSnapshotApplyHandoff({ durableDir, durableDbPath })`；存在 pending patch 或快照被外部修改时会明确报错，避免原生读到陈旧快照。不要对共享同一 `state.db` 的 Deployment 使用 `RollingUpdate`。

## 选项与 OpenClaw 策略

| 选项 | 默认值 | 含义 |
|---|---|---|
| `storageKind` | 从 `/proc/self/mountinfo` / `statfs` 自动检测 | `local` → `WAL`，`shared_network` → `DELETE`/`PERSIST`，`unsupported`（SSHFS）→ 抛错 |
| `networkJournalMode` | `"DELETE"`（OpenClaw 原行为） | 单写者 NFS 建议 `"PERSIST"`；真实 NFSv4.2 实测 145.8 vs 95.8 txn/s |
| `synchronous` | WAL 默认 `NORMAL`，其余 `FULL` | SQLite synchronous 级别 |
| `lockingMode` | `"NORMAL"` | `"EXCLUSIVE"` 在事务间保持数据库锁；仅限每库单连接（会阻塞其他连接/进程与快照 sidecar） |
| `busyTimeoutMs` | `30000` | `PRAGMA busy_timeout` |
| `cacheSizeKiB` | `65536` | 取负设置 `PRAGMA cache_size` |
| `tempStore` | `"MEMORY"` | `PRAGMA temp_store` |
| `foreignKeys` | `true` | `PRAGMA foreign_keys` |
| `netvfs` | 无 | `{ soPath, syncUs?, metaUs?, writeUs?, lockUs?, windowUs?, group?, serialize?, journalCache? }`；参数全部通过 SQL `netvfs_config()` 设置（扩展不读环境变量） |
| `windowMs` / `maxBatch` | `2` / `64` | 组提交聚合窗口与单批上限 |
| `driverOptions` | `{}` | 透传 node:sqlite `DatabaseSync` 选项（`readOnly`、`timeout` 等） |
| `fastLocalPath` | `false` | 仅 SnapshotApply 工厂：`durableDir` 为本地 POSIX 文件系统时仍保留本地热库 snapshot-apply 路径；默认直写 `durableDir/snapshot.db` |
| `durableDbPath` | `<durableDir>/snapshot.db` | 仅 SnapshotApply 工厂：durable SQLite 文件路径（相对 `durableDir` 或绝对路径）；可设为 `state.db` 直接接管原生裸库，缺 `state.json` 时自动生成 `seq: 0` 状态 |
| `shutdownSignals` | 同步门面 `false`；OpenClaw 适配器 `true` | 仅同步 SnapshotApply：进程收到信号（默认 `SIGTERM`+`SIGINT`，或传入信号数组）时自动 `close()` 冲刷 patch、释放租约；`false` 关闭 |
| `leaseTtlMs` | `10000` | 仅 SnapshotApply 工厂：单写者租约 TTL（毫秒） |
| `leaseWaitMs` | `leaseTtlMs + 2000` | 仅 SnapshotApply 工厂：等待其他 Pod 租约到期的上限，超时抛 `ERR_LEASE_HELD`；`0` 为立即失败 |

`detectStorageKind()` 能识别 NFS/NFSv4、CIFS/SMB、9p、virtiofs、Ceph/Gluster、WebDAV 与 SSHFS；SSHFS 会被拒绝，与 OpenClaw 一致。`SqliteDriver` 覆盖 OpenClaw 使用的 `DatabaseSync` 方法（`prepare`、`exec`、`function`、`aggregate`、`location`、`isOpen`、`isTransaction`、`enableLoadExtension`、`loadExtension` 以及 session/changeset 辅助方法）。

## 组提交语义

- `write(fn)` 与 `transaction(fn)` 等价；`read(fn)` 按同一队列排序，能看到之前的写入。回调必须**同步**，参数为 `TransactionContext`（`run/get/all/exec/prepare`，带预编译语句缓存）。
- 第一个入队操作启动 `windowMs` 定时器（或达到 `maxBatch` 立即冲刷）。定时器触发前入队的操作在单个写连接上执行一个 `BEGIN IMMEDIATE ... COMMIT`。
- 每个回调在自己的 `SAVEPOINT` 中运行。回调抛错只回滚该 savepoint，并只拒绝该调用者的 Promise；其余回调仍一起提交。若 `COMMIT` 本身失败，该批所有成功调用者都收到错误。
- 同一批的操作共享一个事务，彼此可见对方的写入；若需要批次隔离，请使用独立的 `GroupCommitDatabase` 实例。
- `netvfs group=1` 与驱动层组提交处于不同层：`group=1` 只在 VFS 层用 `syncfs(2)` 合并进程内多个数据库文件的 `xSync`；TS 驱动把多个 SQL 回调合并成一个 SQLite 事务/提交。两者同时使用时保持 `group=0`。
- `netvfs.journalCache=1` 是面向 `PERSIST` journal 的单写者优化：扩展记录保留的 `-journal` 头已清零的状态，在读取路径本地应答 `xAccess` 热 journal 探测，避免 NFS 元数据读取。新进程在缓存填充前仍对每个库执行一次真实探测；多写者或外部改写 journal 时勿用。

## 压测

```bash
node bench/bench.ts --rounds 100 --writers 8 --window-ms 2 --max-batch 64 \
  --netvfs-so /path/to/netvfs.so --json bench/results/nfs-v42.json
```

方法：每种模式使用全新数据库；操作均为单行 `INSERT`（`totalOps = rounds × writers`）；`native_autocommit` 为单同步连接逐条自动提交；`native_batch_writers` 为单同步连接每事务 8 行；`driver_group_commit` 为 8 个并发异步写者调用 `db.write(tx => tx.run(...))`（`windowMs=2`）；`driver_group_commit_netvfs` 在其上增加 `vfs=netvfs` 与 `netvfs group=0`；每种场景结束都执行 `PRAGMA integrity_check` 与行数校验。

### 真实 NFSv4.2 回环（Node 24.14.0，SQLite 3.51.2，800 次操作）

来源：`bench/results/nfs-v42.json`。

| 模式 | 原生 autocommit | 手动 8 行批处理 | 驱动组提交 | netvfs 内联 + 驱动组提交 | fsync/操作（组提交） |
|---|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | 714.5 ops/s | **567.2 ops/s**（p50 13.8 ms） | 584.8 ops/s | 0.375（300 fsync / 800 操作） |
| PERSIST+FULL | 126.9 ops/s | 1,054.2 ops/s | **718.4 ops/s**（p50 9.3 ms） | 656.1 ops/s | 0.50（400 fsync / 800 操作） |
| WAL+NORMAL | 271.0 ops/s | 2,185.6 ops/s | **1,448.1 ops/s**（p50 4.75 ms） | 1,384.5 ops/s | 0（页缓存） |

### 本地 ext4（Node 24.14.0，SQLite 3.51.2，1,600 次操作）

来源：`bench/results/linux-ext4.json`。

| 模式 | 原生 autocommit | 手动 8 行批处理 | 驱动组提交 | fsync/操作（组提交） |
|---|---|---|---|---|
| DELETE+FULL | 156.6 ops/s | 1,183.5 ops/s | 963.1 ops/s | 0.375 |
| PERSIST+FULL | 117.6 ops/s | 842.9 ops/s | 739.8 ops/s | 0.50 |
| WAL+NORMAL | 16,698.5 ops/s | 375,606.2 ops/s | 3,663.8 ops/s | 0 |

结果解读：

- 8 个并发异步写者下，组提交消除了 94–100% 的单操作 fsync，真实 NFS 吞吐相对 autocommit 提升 **5.3–6.2×**。
- 这个微基准里手动 8 行批处理仍快于驱动：驱动每个回调多付 `SAVEPOINT`/`RELEASE`，并等待 2 ms 窗口；WAL 下 2 ms 窗口把吞吐限制在约 `batchSize / windowMs`。在 fsync 昂贵的 DELETE/PERSIST 路径上差距较小，而驱动无需改写业务批处理逻辑即可自动合并。
- 本地高速 WAL 建议把 `windowMs` 调低（如 0–1 ms）或增大逻辑事务；NFS PERSIST/DELETE 单次提交 6–10 ms，2 ms 窗口占比很小。
- `driver_group_commit_netvfs` 与不加载扩展在噪声范围内一致；扩展计数器确认 `fsync` 次数随批次数增长（DELETE 每批 3 次、PERSIST 每批 4 次），而不随操作数增长。

## OpenClaw 风格端到端负载

`bench/openclaw-e2e.ts` 在跨节点 k3s NFSv4.2 PVC 上模拟 OpenClaw SQLite 模式：共享 `state.db`（`sessions`、`messages`、`meta`）+ 4 个 per-agent DB（`memory`、`agent_state`），初始 800 个会话 × 20 条消息。计时阶段：启动（打开 5 个库 + `quick_check`）、历史读取（100 次最近会话列表 + 最近 50 条消息）、120 个 agent turn（每 turn 4 条 state 语句 + 2 条 agent 语句）、15 次历史删除（每事务删 5 个会话及其消息）。本地热库场景额外启动独立快照 sidecar 进程，每 250 ms 用 `VACUUM INTO` 把 5 个库快照到 NFS。`ported_snapshot_apply_sync` 场景把同一组同步 `DatabaseSync` 调用接到 `openOpenClawSnapshotApplyDatabaseSync`：`/hot` 本地 WAL 热库，`/pvc` 上持久化 `snapshot.db` + patch，seed 后删除 `/hot` 以测量真实冷恢复，并从门面收集耗时与 runtime ops。全部场景以 `integrity_check=ok` 与精确行数校验结束。

主要结果：跨节点 k3s NFSv4.2 静态 PV（NFS 服务端在 Ubuntu `10.254.254.105`，Pod 固定调度在 CentOS worker `10.254.254.103`），Node 24.14.0、SQLite 3.51.2，**连续 8 次运行**（`bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`，每次 9 个场景）。范围表示最小–最大；中位数与倍率均取同一组 8 次运行（基线中位 80.3 turns/s）。原版基线波动较大（34.3–114.6），倍率应视为近似值并结合范围阅读。

`1+1+1` 表示全部优化项累加的最终组合：适配层本地策略 + TS 驱动组提交（`windowMs=0`）+ `netvfs.so` + 本地热库 `WAL+NORMAL` + 250 ms 快照 sidecar。该组合不启用 `EXCLUSIVE`（会阻塞快照 sidecar 读连接）；`journal_cache` 随扩展加载，但 WAL 下没有冷 `-journal` 可缓存。

“原版 OpenClaw NFS 基线”指沿用 OpenClaw 对网络文件系统的默认策略：`journal_mode=DELETE`、`synchronous=FULL`，使用同步 `DatabaseSync`，不启用驱动组提交，也不加载 `netvfs.so`；它是本表同一 E2E 负载的对照。单连接 NFS 基准（`benchmarks/results/nfs_single.json`）单独记录原生 sqlite3 单连接 autocommit 的 `txn/s`。

| 场景 | 启动 (ms) | 历史读取 p50 (ms) | Turns/s（最小–最大；中位） | 相对原版（中位） | 删除 5 会话事务均值 (ms) |
|---|---|---|---|---|---|
| 原版 OpenClaw NFS 基线：DELETE+FULL，同步 `DatabaseSync`（无组提交/扩展） | 5.8–8.8 | 0.091–0.164 | 34.3–114.6；80.3 | 1× | 2.2–7.3 |
| 移植 NFS：PERSIST+FULL，同步 | 7.3–20.7 | 0.161–0.270 | 42.5–77.2；51.1 | ~0.64× | 2.1–3.3 |
| 移植 NFS：PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache`（同步） | 6.3–10.2 | 0.061–0.097 | 87.7–130.2；102.2 | ~1.3× | 1.4–5.9 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 | 7.4–15.1 | 0.160–0.230 | 161.9–688.5；465.2 | ~5.8× | 4.3–14.3 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 + EXCLUSIVE | 6.4–10.1 | 0.061–0.116 | 425.7–1090.6；687.1 | ~8.6× | 3.7–6.7 |
| 移植直连 NFS 全优化：PERSIST+FULL + 驱动组提交 + EXCLUSIVE + netvfs `journal_cache` | 6.5–10.7 | 0.059–0.110 | 425.3–1000.5；603.5 | ~7.5× | 3.8–6.4 |
| 本地热库 WAL+NORMAL + 250 ms 快照 sidecar 到 NFS（同步驱动） | 6.1–8.9 | 0.067–0.078 | 1,706.8–2,357.6；2,102.2 | ~26× | 0.2–0.4 |
| **移植 1+1+1 全优化叠加：本地热库 WAL+NORMAL + 驱动组提交（`windowMs=0`）+ netvfs 扩展 + 250 ms 快照 sidecar** | **6.8–7.2** | **0.067–0.071** | **2,332.2–2,765.9；2,518.2** | **~31×** | **1.4–1.6** |
| 本地 WAL 参考（无快照，RWO 形态） | 6.3–7.8 | 0.069–0.083 | 1,496.3–3,525.9；3,418.6 | ~43× | 0.2–0.3 |

观察：

- PERSIST 读/启动回退在该路径存在（读取 p50 0.161–0.270 ms vs 原版 0.091–0.164 ms；启动 7.3–20.7 ms）。根因（回环探针）：PERSIST 保留清零的 `-journal`，SQLite 每个读事务/打开连接都要打开并读取 journal 头检查热 journal；读取 p50 为 DELETE 0.010 ms vs PERSIST 1.037 ms。`locking_mode=EXCLUSIVE` 在每库单连接时消除重复 per-transaction 探测，`netvfs journal_cache=1` 在进程内观察到 journal 头状态后消除重复探测；两者合用时同步路径读取 p50 回到 0.061–0.097 ms，中位 102.2（约 1.3×）。仅 `PERSIST+FULL` 中位 51.1（约 0.64×）。
- 驱动组提交是直连 NFS 的主要收益：中位 465.2 turns/s（约 5.8×），加 `EXCLUSIVE` 后中位 687.1（约 8.6×），读取 p50 0.061–0.116 ms。带 `journal_cache` 的直连 NFS 全优化中位 603.5（约 7.5×），启用组提交后扩展没有稳定增量。`EXCLUSIVE` 要求每库单连接；组提交要求写入走 `write()`，且每库单进程写者。
- 仅本地热库同步场景中位 2,102.2（约 26×）；`1+1+1` 全优化叠加中位 2,518.2（约 31×，约为仅本地热库的 1.2×）。`1+1+1` 中 5 库快照周期为 **均值 34.6–76.6 ms / 最大 36.7–120.2 ms**（中位 50.8 / 54.7 ms），Pod 丢失 RPO 约 250 ms + 单轮（中位上界约 305 ms，最坏观测上界约 370 ms）。无快照本地 WAL 参考中位 3,418.6（约 43×），但没有 PVC 快照。
- 本地存储下组提交需要 `windowMs=0`：使用默认面向 NFS 的 2 ms 窗口时，同一本地组合反而慢于仅本地热库（另一组 8 次运行中位约 1,585 vs 约 2,105 turns/s）。`1+1+1` 场景内部设置为 `windowMs=0`。
- 该路径运行间波动大（主机/网络抖动），请报告中位数与范围。下方回环结果倍数不同，不能当作通用基线。
- 新进程仍对每个库执行一次真实热 journal 探测；缓存由该进程内 VFS 观察到的 journal 读写在内存维护。`EXCLUSIVE` 与 `journal_cache` 均为单写者假设；每库多连接、快照 sidecar 或多主机时勿用。
- 容器回环参考（同主机 Docker NFSv4.2，`bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`，3 次）：原版 13.6–14.8 turns/s、PERSIST 18.5–20.4、直连 NFS 全栈 245.0–261.6（约 17–19×）、本地热库 1,817.8–1,975.5（快照均值 88.9–113.1 ms / 最大 90.7–133.9 ms）。那里 PERSIST 读惩罚大得多，所以 `journal_cache` 帮助更明显；这些倍数属于特定环境。
- **同一跨节点 PVC 上的同步 SnapshotApply**（`bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`，7 个场景单次顺序运行，Node 24.24.0 / SQLite 3.54.1）：948.1 turns/s（p50 0.133 ms / p95 0.314 ms，为同次运行原版 68.4 的 13.9×），历史读取 p50 0.099 ms，删除 p50 0.304 ms。state 库 2.01 MB 快照冷恢复内部 23.25 ms（`local_copy` 15.72 ms、`quick_check` 4.88 ms、租约 3.59 ms）；5 库总启动 253.69 ms 包含 5 次 runtime-ops 统计库建表。持久写入每库 4 个 patch（state 205 KB journal + 205 KB apply；agent 各 94 KB + 94 KB），compaction 0；5 个 `snapshot.db` 全部 `integrity_check=ok` 且行数精确一致（725 会话 / 14,590 消息）。runtime ops 根因：冷启动 `nfs_read` 60.5% + `metadata_rpc` 18.9% + `verify_cpu` 18.8%；`patch_apply` `nfs_write` 50.7% + `local_io` 34.1%；warm 历史读取 `sql_table_lookup` 86–100%（本地热库 p50 0.024–0.038 ms，下一步是最近会话列表的覆盖索引）。同步定时器在主线程应用 patch（本次每次约 6 ms），需靠 turn 之间的让出驱动。
- **NFSv3 PVC**（`bench/results/openclaw-e2e-k3s-nfsv3-pvc.json`、`openclaw-deltastream-k3s-nfsv3-pvc.json`，同一跨节点环境，`vers=3,hard,timeo=600,retrans=2,local_lock=none`）：`ported_snapshot_apply_sync` 为 597.7 turns/s（同次 v3 原版 28.8 的 20.8×、v3 组提交 113.0 的 5.3×），历史读取 p50 0.105 ms，state 冷恢复 28.50 ms（2.01 MB），5 个快照 `integrity_check=ok`、compaction 0。48 轮 DeltaStream：内联 Snapshot-apply 总写入 12.61 MB（全量快照 315.41 MB 的约 1/25），冷恢复 40.34 ms（delta golden 509.39 ms 的 1/12.6），driver 冷恢复 48.41 ms，崩溃重放 59.97–78.60 ms（1 patch / 10–22 页）。`local_lock=none` 把 SQLite 锁交给服务端 NLM；同节点双进程 `BEGIN IMMEDIATE` 竞争返回 `database is locked`，`ss -tn` 可见 nlockmgr 连接（跨节点 NLM 需在生产 NAS 上复验）。本实验 v3 吞吐为 v4.2 的 63%；可选协议时优先 v4.2。
- 这是负载模拟，不是 OpenClaw 二进制实测；真实 `openclaw doctor`/Gateway 全链路仍属 H12。分层采纳与组合选型见 `../../docs/zh-CN/adoption-guide.md`，跨节点运行细节见 `../../docs/zh-CN/validation-report.md` §12 与 `../../docs/zh-CN/validation-snapshot-apply.md` §15.3。

## DeltaStream 增量同步

```ts
import { openDeltaStreamDatabase } from "../src/index.ts";

// 本地热库 + 增量流到共享 durable 目录（NFS/PVC）:
const ds = await openDeltaStreamDatabase({
  localPath: "/local/hot/state.db",
  durableDir: "/mnt/pvc/state-replica",
  autoStart: true,                       // 后台 tick：WAL 捕获 + 定时 delta flush
  policy: { delta_flush_interval_ms: 100, adaptive_batching: 1 },
});
await ds.write((tx) => tx.run("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)", 1, Date.now(), "user", "hi"));
await ds.flush();                        // 或等待定时器
console.log(ds.stats().counters);        // uploads、deltaBytesUploaded、walFramesCaptured、deltaPagesUploaded
console.log(ds.stats().policy);          // 自适应组提交/delta/预取策略

// 从 durable 分片 + delta 链恢复新实例:
const restored = await openDeltaStreamDatabase({
  localPath: "/local/hot/restored.db",
  durableDir: "/mnt/pvc/state-replica",
  autoStart: false,
});
```

- 写路径：SQLite 只在本地以 `WAL+NORMAL` + `wal_autocheckpoint=0` 运行；已提交 WAL 帧被解析、合并为 `DSDELTA1` 页级 delta 段，通过不可变 manifest + 原子 `LATEST` 发布。SQLite 从不在 NFS 上运行。
- 本地容量联动：`recommendPolicy` 在低压力且有业务活动时增大组提交/delta 合并窗口，在高本地压力时缩小并触发 checkpoint/trim，预算无法排空时以 `ERR_LOCAL_STORAGE_LIMIT` 背压 `write()`。
- 分片按需模式：`mode: "sharded"` + `shardvfsSo` 写 `<local>.dscatalog`（hot/prefetch 分片列表）给规划中的 C `shardvfs` 扩展；TS 参考实现（分片规划、有界页缓存、远程页解析）位于 `src/deltastream/{prefetch,shard-store}.ts`。使原版 SQLite 驱动无需包装层的 C VFS 下推方案见 `../../docs/zh-CN/deltastream.md` §6，尚未构建。
- 基准：`node bench/deltastream-bench.ts --out bench/results/deltastream-bench.json`（全量快照 vs DeltaStream、逐提交 vs 组提交合并、冷缓存参考、压缩）。结果：`bench/results/deltastream-bench.json`；分析：`../../docs/zh-CN/deltastream.md`。

## 可选轻量 SQLite metrics

`openSnapshotApplyDatabase`、`openSnapshotApplyDatabaseSync`、`openOpenClawSnapshotApplyDatabaseSync` 接受 `metrics?: boolean | SqliteMetrics | SqliteMetricsOptions`。默认关闭且不创建额外 SQLite 文件：按类别（`cold_start`、`query`、`write`、`commit`、`maintenance`）维护固定计数器、对数桶直方图、`byOp` 汇总和可选的有界 `recent` 环形缓冲。`db.metricsSnapshot()` 读取（未开启返回 `null`），`db.resetMetrics()` 清零。

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  runtimeOps: false,                          // 隔离轻量 metrics 开销
  metrics: { recentLimit: 64, sqlLength: 80, onEvent: (e) => { /* OTel/Prom/stderr */ } },
});
db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(1, Date.now(), "user", "hi");
const snap = db.metricsSnapshot();             // cold_start / query / write / commit / maintenance + byOp + recent
db.resetMetrics();
```

k3s worker 开销（`bench/metrics-overhead.ts --ops 20000 --rounds 5`，中位数，关闭 runtime-ops；`bench/results/metrics-overhead-k3s-nfsv4.json` / `-nfsv3.json`）：`metrics: true`（聚合 + 64 条 recent）约 **0.2–1.1 us/语句**。事务内插入的相对增幅最高（13.9–17.3%，绝对 +0.24–0.45 us），因为本地热库基线只有约 2.6 us；autocommit 写（12.8–13.0 us，受 WAL fsync 支配）增幅 1.5–7.8%。`recentLimit: 0`（仅聚合）把写开销降到约 +0.2–0.4 us。`metricsSnapshot()` 每次 6–14 us，应采样调用而非逐语句调用；`onEvent` 回调开销由调用方承担。同时关闭 `runtimeOps` 与 `metrics` 时，语句热路径跳过 `performance.now()`/`recordStatement` 并复用有界 SQL 分类缓存（见下文「热路径性能」）；开销发生在本地热连接上，与 NFS 协议无关。

## 增量同步停滞看门狗

`SnapshotApplyDatabase`、`SnapshotApplySyncDatabase`、`DeltaStreamDatabase`（含 `openOpenClawSnapshotApplyDatabaseSync`）都带增量同步看门狗：本地写入成功后记 pending；若超过 `syncStallTimeoutMs`（默认 `30000`，`0` 关闭）仍没有一次完整成功的持久化同步（patch/delta 发布 + state/manifest 推进），看门狗触发止损：

- `onSyncError(error, status)` 只回调一次（回调抛错会被吞掉，不影响同步循环）；`error.code === "ERR_SYNC_STALE"`，带 `stalledMs`、`thresholdMs`、`lastError`、`pendingSinceMs`。
- 之后所有写语句/写事务（含 `COMMIT`）在落本地库前抛 `SyncStaleError`（`ERR_SYNC_STALE`），读路径保持可用；同步失败（`tick`/发布/租约异常）也会计入 `lastError` 与失败次数，并在无 pending 时从失败时刻起计时。
- 调 `flush()`（或下次后台 `tick` 完整同步成功）会清零 pending 与 stall，恢复写入；`syncStatus()`/`stats().sync` 返回 `enabled/healthy/stalled/pendingMs/lastSuccessAtMs/lastFailureAtMs/lastError/consecutiveFailures/stalls`，`assertSyncHealthy()` 可手动探活。`direct` 模式没有增量流，看门狗关闭。

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  syncStallTimeoutMs: 30_000,
  onSyncError: (err, status) => {
    // 上报 OTel/Prom/告警；同时停止业务写入，避免数据损失窗口扩大
    console.error(err.code, err.message, status.pendingMs);
  },
});
```

限制：阈值检查依赖主线程事件循环或写入口的 `assertSyncHealthy()`。SnapshotApply 两个门面的 WAL 捕获/patch 发布已迁到 worker 线程，但 `DeltaStreamDatabase` 的 delta 上传仍依赖主线程 metrics/manifest；如果 NFS `fsync`/`write` 本身卡住主线程或 worker，仍需进程级健康检查配合租约 fencing 重启。

## 租约心跳 worker

持久单写者租约由独立的 `worker_threads` worker（`src/deltastream/lease-heartbeat.ts` + `lease-heartbeat-worker.ts`）续期，在 `SnapshotApplyDatabase`、`SnapshotApplySyncDatabase`、`DeltaStreamDatabase`（异步与同步路径）`acquireLease()` 之后立即启动；默认每 `max(100, ttl/3)` ms 续期一次，不依赖主线程定时器/事件循环。

原因：繁忙的同步 Gateway 负载下，旧的主线程续期 tick 可能被饿死超过租约 TTL，导致健康的写者把自己 fence 掉。主线程被 JavaScript、同步 SQLite 或同步文件操作阻塞时，worker 仍可继续续期。

- 控制与状态放在共享 `SharedArrayBuffer`（`STOP`、`DONE`、`LOST`、`LOST_REASON`）。写入口（`write()`、同步 SQL/`COMMIT` 路径、`ensureCapacityForWrite()`）在修改本地库前调用 `assertLeaseForWrite()`：先检查 `fenced`，再用 `Atomics.load` 直接读 `LOST`（不依赖事件循环），必要时内联续期。
- 租约确实丢失时（worker 报告 `owner_missing`、`owner_changed`、`lease_expired`），下一次写立即以 `ERR_FENCED`（带 `reason`）拒绝，且不修改本地库；`onLost` 回调同时置 `fenced`、记录 `lastError`、标记看门狗失败。
- `close()` 先停定时器，最终 flush/发布期间保持心跳；在 `finally` 中要求 worker 停止并最多等待 2 s（`Atomics.wait` 等 `DONE`）。只有 worker 确认停止后才释放 `owner.json`，否则宁可让旧租约自然过期，避免释放后又把 `owner.json` 写回来。
- 若 `worker_threads` 无法同步启动，退回到既有 `tick`/`flush`/写路径的主线程续期检查。

限制：如果 NFS 系统调用本身处于不可中断挂起，主线程和 worker 都无法完成续期；租约过期后 fencing 拒绝写入，需配合进程级健康检查与 Pod 重启策略。打开期间每 `ttl/3` 会增加一次小文件 `owner.json` 原子写 + fsync（默认 TTL 为 10 s）。

## 发布 worker（SnapshotApply WAL 捕获与 patch 发布）

`SnapshotApplyDatabase` 与 `SnapshotApplySyncDatabase` 在 snapshot-apply 路径下共用 `PublisherWorkerHost`（`src/deltastream/snapshot-publisher-host.ts`），由 `snapshot-publisher-worker.ts` 在独立 `worker_threads` 线程执行 WAL 帧捕获、页合并、patch journal 原子写、`snapshot.db` 页应用、`state.json` 推进、patch 清理与 usage 统计。控制块与计数放在 `SharedArrayBuffer`，通过 `Atomics` 传命令/ACK（`FLUSH`/`PAUSE`/`RESUME`/`STOP`）、写入代数（`SP_WRITE_GEN`/`SP_SYNCED_GEN`）、fenced/错误状态与背压标志，不依赖事件循环；telemetry 通过 `MessageChannel` 合并到 metrics/runtime-ops。

- 主线程写入口同步 worker 状态后再做租约/看门狗/背压检查；`write()` 提交后递增写入代数，worker 仅在已同步代数覆盖已提交写入时报告成功。
- worker 在发布前执行 `verifyFence()`；租约被抢占时通过错误文本与 ACK 状态返回 `ERR_FENCED`（带 `reason`），主线程记录 `lastError`、置 `fenced` 并让后续写失败。
- `checkpointLocal()` 先 flush 并暂停 worker，再执行 `PRAGMA wal_checkpoint(TRUNCATE)`，随后恢复；`close()` 在 `db.close()` 前停止 worker。
- 若 worker 无法启动，退回原有主线程 `tick` 定时器路径。`DeltaStreamDatabase` 的 delta 上传仍运行在主线程。

`test/snapshot-publisher-worker.test.ts`（6/6）验证同步与异步门面：主线程 `Atomics.wait` 阻塞期间 durable `seq` 仍推进、计数合并、重开后行一致；阻塞期间看门狗保持健康；抢占 `owner.json` 后 `flush()` 抛 `ERR_FENCED`、后续写被拒且 `state.json` 不前进。

Pod 部署前提（单属主进程，通常即容器 PID 1，所有访问经同一 facade 实例）、文件/配置 schema、A/B/C 形态选型与最小落地清单见 [`../../docs/zh-CN/incremental-sync-pod-integration.md`](../../docs/zh-CN/incremental-sync-pod-integration.md)。应用可以继续用普通 SQLite 写本地热库时（真实 OpenClaw 的 state 库由多线程/子进程直接打开），形态 B 已实现为原生 Rust 发布 sidecar（[`../../sidecar/`](../../sidecar/README.zh-CN.md)），在 Node.js 之外独占租约、WAL tail、发布与恢复。

## 热路径性能（扩展与驱动）

- `src/netvfs.c`：页校验 CRC32C 在 x86_64 上运行时派发到 SSE4.2，回退 slice-by-8；`NetFile.is_journal` 在 open 时缓存；`nf->writes` 改为原子 release-add（热路径不再取 `g_mu`）；直方图分桶用 `clz`。
- 驱动（`snapshot-apply-sync.ts`、`snapshot-publisher-host.ts`、`sync-watchdog.ts`）：缓存语句分类（有界 Map）、缓存 Proxy 热方法闭包、关闭 metrics/runtime-ops 时跳过 `performance.now()`/`recordStatement`、只读控制块的 `workerNeedCheckpoint` 缓存，以及零 BigInt 的发布 `gate()`（4 个控制原子 + `nums32`）。
- 实测：`checksum_t0` scan 52.0 → 9.3 ms（相对 plain 的校验开销 +614% → +38%），insert 69.1 → 55.1 ms，update 28.2 → 13.3 ms（`../../benchmarks/results/ext-perf-{before,after}.json`）；关闭 metrics 与 runtime-ops 时，事务内写 9.057 → 2.408 µs/op、query 10.761 → 6.054 µs/op、autocommit 写 72.55 → 57.01 µs/op（`bench/results/metrics-overhead-{before,after}.json`；本地 Windows 3 轮中位数，波动可达 ±30%）。
- `runtimeOps` 默认开启并写本地 `runtime-ops.db`；生产低开销路径请传 `runtimeOps: false` 与 `metrics: false`。细节与限制见 [`../../docs/zh-CN/validation-openclaw-sidecar.md`](../../docs/zh-CN/validation-openclaw-sidecar.md) §21。

## 测试

```bash
node --test test/*.test.ts                       # Node 24（含 deltastream.test.ts）
NETVFS_SO=/path/to/netvfs.so node --test test/*.test.ts   # 额外运行 netvfs 测试（Linux）
SHARDVFS_SO=/path/to/shardvfs.so node --test test/*.test.ts  # 扩展构建后额外运行分片 VFS 测试
```

覆盖：`DatabaseSync` 接口兼容、OpenClaw 策略/PRAGMA 应用与 SSHFS 拒绝、组提交聚合与行完整性、savepoint 错误隔离、异步回调拒绝、关闭/重开完整性、WAL checkpoint、`lockingMode=EXCLUSIVE`、适配器行为、内联 netvfs 计数器、`journal_cache`、内联 `netvfs group=1` syncfs 路径、异步与同步 SnapshotApply（冷恢复、崩溃重放、租约、runtime-ops 归因、查询计划）、OpenClaw 同步 SnapshotApply 工厂、可选轻量 metrics（聚合、直方图、回调/recent 环形缓冲、同步/异步汇总）、增量同步停滞看门狗（阈值回调、写入口 `ERR_SYNC_STALE` 止损、flush 恢复）、租约心跳 worker（三类库在主线程 `Atomics.wait` 阻塞超过 TTL 时仍续期、不经过事件循环的同步 `ERR_FENCED` 抢占检测、close 后不复活 `owner.json`），以及 SnapshotApply 发布 worker（同步/异步门面阻塞期间发布并合并计数、看门狗健康、租约被抢占后 `ERR_FENCED` 且 durable state 不前进）。

稳定性 harness：`node bench/incremental-sync-stability.ts --out bench/results/incremental-stability-local.json` 对两种增量实现运行 7 个业务场景（会话/聊天生命周期、突发 turn、大 payload、长导入事务、突发-空闲-恢复、读多仪表盘、持久写故障），关闭后从 durable 副本重开并对比行数、内容 digest 与 `integrity_check`。本地与 k3s `/hot`、`/pvc` 全部 14/14 通过（`bench/results/incremental-stability-{local,k3s-hot,k3s-pvc}.json`）：非故障场景 0 stall；故障场景在阈值恰好触发一次 `onSyncError`，被阻断的写以 `ERR_SYNC_STALE` 拒绝，恢复后 `flush()` 通过且 digest 一致、`integrity ok`。

## 目录

```
drivers/ts-sqlite/
├─ src/sqlite-driver.ts      # DatabaseSync 兼容包装 + netvfs VFS/扩展加载
├─ src/group-commit.ts       # 单写者组提交队列与逐回调 savepoint
├─ src/openclaw-adapter.ts   # 存储检测、OpenClaw 策略、同步/组提交/snapshot-apply 工厂
├─ src/sqlite-metrics.ts     # 可选轻量内存级 metrics 收集器
├─ src/deltastream/          # delta 流 + snapshot-apply 运行时、WAL 解析、durable 租约与心跳/发布 worker、runtime-ops 统计、预取、分片存储、同步停滞看门狗
├─ src/index.ts              # 导出
├─ test/driver.test.ts       # node:test 测试
├─ test/deltastream.test.ts  # delta 流编解码/恢复/合并/compaction/策略/缓存测试
├─ test/snapshot-apply.test.ts / snapshot-apply-sync.test.ts / runtime-ops.test.ts / sqlite-metrics.test.ts / sync-watchdog.test.ts / lease-heartbeat.test.ts
├─ bench/bench.ts            # 可复现微基准脚本
├─ bench/openclaw-e2e.ts     # OpenClaw 风格端到端负载（启动/读取/turn/删除/快照/snapshot-apply）
├─ bench/deltastream-bench.ts # 全量快照 vs DeltaStream + 冷缓存/压缩基准
├─ bench/metrics-overhead.ts # off/on/on_min/on_callback 语句与打开/关闭开销基准
├─ bench/incremental-sync-stability.ts # 7 个业务场景 × 2 种增量类的稳定性 harness
└─ bench/results/            # 原始 JSON（linux-ext4、nfs-v42、openclaw-e2e-nfs*、openclaw-*-k3s-nfsv3-pvc、metrics-overhead-k3s-*、incremental-stability-*）
```

## 限制

- OpenClaw 的 `sqlite-wal.ts` 使用同步 `DatabaseSync` 接口；启用驱动组提交需要把写调用点改为 `await db.write(tx => ...)`。`openOpenClawSnapshotApplyDatabaseSync` 是无需改调用点的同步 drop-in 门面；租约续期与 SnapshotApply 的 WAL 捕获/patch 发布均已在 worker 线程，主线程被阻塞时仍可继续发布。`DeltaStreamDatabase` 的 delta 上传仍依赖主线程 metrics/manifest（未迁移）；若 NFS 系统调用在 worker 内挂起，租约仍会过期并 fence，需要进程级健康检查与 Pod 重启。
- `node:sqlite` 在 Node 中仍标记为实验特性；请在你的 Node/OpenClaw 版本上复测。
- 组提交限定单进程、单写者，不会让多写者网络文件系统变安全；继续遵守 `replicas: 1`、`Recreate` 与 `../../docs/zh-CN/pvc-guide.md` 中的单写者约束。Pod 内增量同步属主在句柄代理落地前必须满足单属主前提（通常即容器 PID 1），见 [`../../docs/zh-CN/incremental-sync-pod-integration.md`](../../docs/zh-CN/incremental-sync-pod-integration.md)。
- `lockingMode: "EXCLUSIVE"` 在事务间保持数据库锁，会阻止其他连接/进程（含快照 sidecar）打开该库；仅当每个库只有一个连接时使用。
- `netvfs.journalCache` 依赖单写者约束并在进程内缓存 journal 头状态；新进程对每个库执行一次真实热 journal 探测。它只跳过通过本 VFS 观察到已清零的 journal，不会掩盖热/未提交 journal。
- 压测负载为小行单条插入；多语句回调可用，但每批仍受 `maxBatch` 与一次提交约束，请按实际负载选择 `windowMs`。
- DeltaStream 异步 delta 上传在进程崩溃时最多丢失一个未 flush 窗口（默认 100 ms）；C `shardvfs` 扩展/扩展内 WAL 捕获已设计但尚未构建验证。基准延迟数字来自本机磁盘，非 NFS。
