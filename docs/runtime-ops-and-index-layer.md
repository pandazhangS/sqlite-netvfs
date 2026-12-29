# 冷启动、历史会话读取热点与运行时 ops 统计 / 索引层设计

本文对应 2026-12-23 跨节点 k3s NFS 验证（`docs/zh-CN/validation-snapshot-apply.md` §15，原始数据 `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`）。目标是把“重启/升级后冷启动慢”和“读历史会话慢”拆到可定位的底层瓶颈，并给出运行时 ops 统计表与索引层改造方案。

> 状态（v0.2.5，2026-12-24）：本文是 2026-12-23 的验证与设计记录。此后 `SnapshotApply` 的 WAL 捕获与 patch 发布迁到发布 worker 线程，租约续期迁到 `LeaseHeartbeat` worker，`netvfs.so` 的 P0 页校验/故障注入/直方图落地，并新增原生 Rust 发布 sidecar（`sidecar/`，形态 B）及真实 OpenClaw k3s e2e（[`validation-openclaw-sidecar.md`](zh-CN/validation-openclaw-sidecar.md) §19–§22）。`shardvfs`/按需页读和形态 A 的进程级 handle broker 仍未实现；§4 与 §6 记录后续变化。

## 1. 热点分解

### 1.1 冷启动（Pod 重启 / 升级）

| 阶段 | 实测/根因 | 典型瓶颈 |
|---|---|---|
| 拷贝/恢复全库 | 7 MB 库：快照单文件拷贝 19.41 ms；DeltaStream full restore（27 shard + 1 delta + 校验）66.94 ms；无 compaction 时 144.89 ms / 10.14 MB | 读取字节数随库增长；分片/文件数增多 |
| SQLite 打开 + `quick_check` | 单库打开+检查 10.40 ms；`quick_check` 3.62 ms，`integrity_check` 2.03 ms（6 MB 库） | 全库扫描校验、PERSIST hot-journal 首次探测、多库（OpenClaw state + 4 agent）串行放大 |
| NFS 元数据/往返 | 26–58 个 shard/delta/manifest 文件；跨节点 NFSv4.2 `clientaddr=10.254.254.103 → server 10.254.254.105` | 每文件 open/read/close RTT、目录项；大库文件数线性增长 |
| 校验/解码 CPU | 全量恢复对所有 shard/delta 校验 SHA/CRC、重组页 | 启动关键路径上的 CPU，库越大越明显 |
| 启动协调 | lease 获取、policy/heat 加载、首次 tick | 小但会串行化启动 |

结论：当前 full-restore 模式冷启动耗时随**全库大小 + 文件数 + 全量校验**增长，与“本次只访问了多少会话”无关。快照单文件拷贝在小库最快，但 48 轮写入了 309.5 MB（DeltaStream golden 10.58 MB，**29×**）。大库必须走“读索引 + 按需页读 + 后台水合”，不能全量恢复。

### 1.2 历史会话读取（recent sessions / 单会话最近 50 条）

| 热点 | 根因 | 证据/优化 |
|---|---|---|
| 驱动读队列等待写窗口 | `GroupCommitDatabase.read()` 原与写共用组提交队列：等 `windowMs` 并包 `BEGIN IMMEDIATE` 写事务 | 本次修复后历史查询 p50 从 ~5.3 ms 降到 **0.06–0.11 ms**（~80×），见 `src/group-commit.ts` 与 `test/driver.test.ts` 回归测试 |
| 非覆盖索引随机回表 | `SELECT content ... WHERE session_id=? ORDER BY ts DESC LIMIT 50` 命中 `(session_id, ts)` 索引后需回表取 `content`（2.6 KB/条），冷缓存下最多 50 次随机页访问 | 需要页/分片索引 + 热分片预取；业务侧评估覆盖索引或拆大字段 |
| `ORDER BY updated_at` 缺索引 | 当前 schema 只有 `(agent, updated_at)`，按 `updated_at` 排序可能扫表 + 临时排序 | 记录 `EXPLAIN QUERY PLAN`；按真实查询补 `(updated_at DESC)` 或覆盖索引 |
| PERSIST 读路径探测 hot-journal | NFS PERSIST+FULL 历史查询 0.331/0.373 ms，比 DELETE+FULL 的 0.050/0.103 ms 慢 3.6–6.6×；EXCLUSIVE 回到 0.04/0.09 ms | 驱动层用本地热库 WAL+NORMAL；直接 NFS 时必须 `locking_mode=EXCLUSIVE` + journal_cache 或避免 PERSIST |
| 冷缓存缺页 / NFS RTT | 重启后本地缓存为空；shard 缓存 <2 个分片会抖动 | 索引/热点页启动预取；分片级热度和准入策略 |
| 后台任务竞争 | checkpoint、compaction、delta 上传与读取争 NFS 带宽/队列 | ops 表拆分 lock_wait / compact / upload 耗时；错开启动 compaction |

## 2. 运行时 ops 统计表

写入容器本地 metrics SQLite（环形缓冲批量写，不阻塞热路径），启动/退出/周期把聚合摘要导出到 PVC。语义层打点 + VFS 计数器归因。

```sql
CREATE TABLE runtime_ops (
  op_id          INTEGER PRIMARY KEY AUTOINCREMENT,
  trace_id       TEXT,             -- 一次请求/启动的关联 id
  parent_op_id   INTEGER,          -- span 树：cold_start -> restore -> shard_read
  ts_ms          INTEGER NOT NULL,
  pod            TEXT,
  pid            INTEGER,
  phase          TEXT NOT NULL,    -- cold_start | warm | steady
  op_group       TEXT NOT NULL,    -- startup | history_read | turn_write | delete | maintenance
  op_name        TEXT NOT NULL,    -- open_db | restore | verify_shard | quick_check |
                                    -- query_recent_sessions | query_session_last50 |
                                    -- turn_write | delta_upload | checkpoint | compact
  db_name        TEXT,
  duration_ms    REAL NOT NULL,
  sql_text       TEXT,
  rows_returned  INTEGER,
  rows_scanned   INTEGER,
  bytes_read     INTEGER DEFAULT 0,
  bytes_written  INTEGER DEFAULT 0,
  pages_read     INTEGER DEFAULT 0,
  pages_missed   INTEGER DEFAULT 0,
  cache_hits     INTEGER DEFAULT 0,
  cache_misses   INTEGER DEFAULT 0,
  nfs_reads      INTEGER DEFAULT 0,
  nfs_writes     INTEGER DEFAULT 0,
  nfs_bytes      INTEGER DEFAULT 0,
  fsyncs         INTEGER DEFAULT 0,
  cpu_verify_ms  REAL DEFAULT 0,
  lock_wait_ms   REAL DEFAULT 0,
  status         TEXT DEFAULT 'ok',
  error          TEXT
);
CREATE INDEX idx_runtime_ops_group_time ON runtime_ops(op_group, phase, ts_ms);

CREATE TABLE runtime_op_spans (
  span_id        INTEGER PRIMARY KEY AUTOINCREMENT,
  op_id          INTEGER NOT NULL,
  span_kind      TEXT NOT NULL,    -- sql_step | index_btree | table_lookup | page_fetch |
                                   -- shard_decode | verify_hash | nfs_read | nfs_write |
                                   -- fsync | local_io | lock_wait | wal_capture | compact_rewrite
  shard_id       INTEGER,
  page_no        INTEGER,
  source         TEXT,             -- cache | base_shard | delta | local_file | nfs
  bytes          INTEGER,
  duration_ms    REAL,
  bottleneck     TEXT              -- nfs_rtt | verify_cpu | cache_miss | sql_scan |
                                   -- lock_wait | local_fsync | metadata_rpc
);

CREATE TABLE cold_start_phases (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms         INTEGER NOT NULL,
  pod           TEXT,
  boot_id       TEXT,
  phase         TEXT NOT NULL,     -- lease | manifest_load | shard_fetch | delta_resolve |
                                   -- verify | local_write | db_open | schema_load |
                                   -- quick_check | first_query | warmup
  db_name       TEXT,
  duration_ms   REAL,
  bytes         INTEGER,
  files         INTEGER,
  pages         INTEGER,
  cache_misses  INTEGER,
  nfs_reads     INTEGER,
  note          TEXT
);

CREATE TABLE page_access_samples (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  op_id         INTEGER,
  ts_ms         INTEGER,
  shard_id      INTEGER,
  page_no       INTEGER,
  object        TEXT,              -- sessions | messages | idx_messages_session_ts | sqlite_master
  access        TEXT,              -- read | write
  cache_hit     INTEGER,
  remote        INTEGER,
  bytes         INTEGER,
  duration_ms   REAL
);

CREATE TABLE query_plan_stats (
  plan_id       INTEGER PRIMARY KEY AUTOINCREMENT,
  sql_hash      TEXT UNIQUE,
  sql_text      TEXT,
  explain_plan  TEXT,              -- EXPLAIN QUERY PLAN 输出
  uses_index    INTEGER,           -- 0=全表扫描/临时排序, 1=索引, 2=覆盖索引
  seen_count    INTEGER,
  total_rows    INTEGER,
  total_ms      REAL,
  max_ms        REAL
);
```

### 采集方式

- 语义层：在 `open_db`、`restore`、`quick_check`、`query_recent_sessions`、`query_session_last50`、`turn_write`、`delete`、`checkpoint`/`compact`/`delta_upload` 外包 span，记录 SQL、行数、起止时间；冷启动各阶段写 `cold_start_phases`。
- 底层归因：原设计由 C 扩展暴露 `dsvfs_op_begin(name)` / `dsvfs_op_end()` / VFS 计数器，统计当前 op 内 `xRead/xWrite/xAccess/xSync`、`shardvfs` fetch/hit/miss、校验耗时；`page_access_samples` 默认只存采样或 top-N 慢访问。当前已实现的 C 扩展只提供进程级 op 计数、P0 页校验、故障注入和 9 类 op 延迟直方图（`netvfs_stats()` / `netvfs_hist()` / `netvfs_fault()`），尚未实现按 op 的 begin/end 归因与 `page_access_samples`；现有落地的 `runtime_op_spans` 瓶颈分类来自 SQL 计划与操作分段，不来自 C VFS 计数器。SQL 侧记录 `EXPLAIN QUERY PLAN`（按 sql hash 去重）和 `rows_scanned/rows_returned`。
- 事后分析查询示例：

```sql
-- 1) 哪些语义 op 最慢（p95）
SELECT op_group, phase, op_name,
       COUNT(*) n, AVG(duration_ms) avg_ms
FROM runtime_ops GROUP BY 1,2,3 ORDER BY avg_ms DESC;

-- 2) 某个历史查询的瓶颈占比（join spans）
SELECT s.bottleneck, SUM(s.duration_ms) total_ms, COUNT(*) n
FROM runtime_op_spans s JOIN runtime_ops o ON o.op_id = s.op_id
WHERE o.op_name = 'query_session_last50' AND o.phase = 'cold_start'
GROUP BY s.bottleneck ORDER BY total_ms DESC;

-- 3) 冷启动各阶段时间线与字节/文件数
SELECT phase, duration_ms, bytes, files, pages, cache_misses, nfs_reads
FROM cold_start_phases WHERE boot_id = ? ORDER BY id;

-- 4) 读放大：返回 50 行却读了多少页/多少 NFS 字节
SELECT AVG(pages_read) pages, AVG(nfs_reads) nfs_ops, AVG(bytes_read) bytes
FROM runtime_ops WHERE op_name = 'query_session_last50' AND phase = 'warm';

-- 5) 查询计划热点（是否用了非覆盖索引/临时排序）
SELECT sql_text, uses_index, explain_plan, seen_count, total_ms
FROM query_plan_stats ORDER BY total_ms DESC LIMIT 20;
```

## 3. 索引层设计（冷启动与写耗时）

1. **页/分片索引（读写共用）**：在 manifest/catalog 中维护 `page_no -> (shard_id, offset, length)`（或 compacted shard 的页表 + delta 页覆盖表），供 C `shardvfs` 直接定位页；冷启动只读 catalog + schema/索引/热页。索引按页号排序并分块校验（Merkle/CRC），支持只重读受损块。
2. **追加式索引日志**：每次上传 delta 只追加一条 `delta_index`（页号列表 + 长度 + 校验），避免重写完整 manifest JSON + LATEST；周期 checkpoint 合并成新 manifest 并原子切换根指针。可降低跨节点 NFS 的元数据写放大和写提交延迟；本次实测每轮已有 manifest/LATEST 重写（golden 48 轮约 100 次元数据重写），大 delta 链下会明显增长。
3. **OpenClaw 业务索引与热分片**：为 `messages(session_id, ts)` 常用查询补齐覆盖/摘要列或拆离大 content（减少索引回表随机读）；把最近会话列表、热会话的索引页和消息页标成热分片，启动优先预取；按 session 维度做冷热分层，避免冷历史页挤占启动缓存。
4. **启动路径优化**：校验延迟到后台/按需（先读索引与热点页，再后台校验）；并行读取 shard 文件并限制并发；按需页读替代全量恢复；本地保留小索引/热点缓存（重启后校验 epoch 再复用）。

## 4. 落地优先级

1. **已完成**：`GroupCommitDatabase.read()` 绕过写组提交窗口/写事务，历史读取 p50 降至 0.06–0.11 ms；跨节点 NFS golden 验证与原始 SQLite 操作基线入库。
2. **已完成**：`snapshot_apply` 路径——增量页直接应用到 PVC 上物化的 `snapshot.db`，用幂等 patch-ahead 日志做崩溃恢复，无 compaction/merge；48 轮持久写入 7.33 MB、最终 3 文件、冷启动内部 28.48 ms，崩溃恢复 1 patch/22 页后数据完整（[`validation-snapshot-apply.md`](zh-CN/validation-snapshot-apply.md) §15.1）。
3. **已完成**：`SnapshotApplyDatabase` / `openSnapshotApplyDatabase()` 可复用策略（`src/deltastream/snapshot-apply.ts`）+ `runtime_ops` / `runtime_op_spans` / `cold_start_phases` / `query_plan_stats` 采集、聚合与慢根因追溯（`src/deltastream/runtime-ops.ts`；`runtimeOpsSummary()` / `runtimeOpsRootCause()`；close 时可导出 JSON）。OpenClaw 形态端到端在跨节点 NFS 上验证（[`validation-snapshot-apply.md`](zh-CN/validation-snapshot-apply.md) §15.2，见 §6）。
4. **P1（部分完成）**：`query_plan_stats` 已记录并按 SQL 去重；仍需为 `sessions(updated_at DESC)` / 消息查询补覆盖或部分覆盖索引，减少 `temp_sort` 与 `sql_table_lookup`；追加式 manifest/index 日志待做（本策略无 manifest，DeltaStream 路径适用）。
5. **P1（部分完成）**：租约续期已由独立 `LeaseHeartbeat` worker 执行（[`validation-openclaw-sidecar.md`](zh-CN/validation-openclaw-sidecar.md) §19.2）；`page_access_samples` 与 C VFS 计数器归因尚未接入；compaction 阈值只适用于 DeltaStream（SnapshotApply 无 compaction）。
6. **P2**：C `shardvfs` 按需页读 + 页索引 + 热分片预取 + 延迟校验，把冷启动从“全库恢复”变为“索引 + 热点页”；在大库与多库（OpenClaw state + agents）上复测。
7. **已完成（v0.2.2–v0.2.5，后续落地）**：`netvfs.so` P0 页校验、5 类故障注入、9 类 op 直方图与热路径优化（[`validation-openclaw-sidecar.md`](zh-CN/validation-openclaw-sidecar.md) §20.1、§21.1）；`SnapshotApply` 同步/异步门面的 WAL 捕获与 patch 发布迁到 `PublisherWorkerHost` worker 线程（§20.2）；同步门面 `SnapshotApplySyncDatabase` 与 worker/守卫路径的性能优化（§21.2）；原生 Rust 发布 sidecar（`sidecar/`，形态 B）及真实 OpenClaw 2026.10.9 k3s e2e、v0.2.5 发布二进制复跑（§22.2–§22.3）。

## 5. 本次验证数据摘要

- 跨节点 NFS：NFSv4.2 server 在 `10.254.254.105`，Pod 固定在 `10.254.254.103` 的 `k3s-103`，`/pvc` 为 NFS，`/hot` 为 `emptyDir`。
- Golden（48 轮，10 MiB 本地预算，compact 16，delta flush 100 ms）：工作负载持久写入 10.58 MB（快照 309.51 MB），写放大 8.50×（快照 248.8×），写阶段均值 8.14 ms，历史读取 p50 0.058/0.096 ms，冷启动内部 80.14 ms（restore 读 7.61 MB），进程总耗时 259.72 ms。
- 原始 SQLite NFS：OpenClaw turn 事务 p50 1.786 ms（DELETE+FULL）/1.047 ms（PERSIST+FULL+EXCLUSIVE），本地 WAL 0.038 ms；PERSIST+FULL 读历史 0.331/0.373 ms，DELETE+FULL 0.050/0.103 ms。
- 完整表格与原始 JSON 见 `docs/zh-CN/validation-snapshot-apply.md` §15 和 `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`。

## 6. 运行时 ops 表驱动的实测结果（SnapshotApplyDatabase + OpenClaw 形态端到端）

数据来自 2026-12-23 跨节点 k3s NFS 运行（[`validation-snapshot-apply.md`](zh-CN/validation-snapshot-apply.md) §15.2；原始 JSON `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json` 及同目录 `openclaw-snapshot-apply-driver-*-runtime-ops.json`）。`SnapshotApplyDatabase` 自动开启 runtime ops（`runtimeOps: false` 可关闭），并把 `cold_start_phases` 与 `query_plan_stats` 一并写入容器本地统计库。

- 冷启动（含 lease/policy）主瓶颈：`metadata_rpc` 54.0%（其中 `lease_acquire` 27.74 ms）、`nfs_read` 34.3%（`local_copy` 21.86 ms 拷贝 6.98 MB）、`verify_cpu` 9.6%（`quick_check` 6.14 ms）、`local_io` 2.0%；崩溃变体因该次租约仅 6.36 ms，`nfs_read` 升至 72.8%，并额外重放 1 个 pending patch（10 页 / 40,960 B，9.86 ms）。结论：先压缩 lease 的 NFS 元数据往返，再对快照拷贝做按需页读取。
- 历史查询根因：`query_recent_sessions` p50 0.072 ms，计划为 `SCAN sessions USING COVERING INDEX idx_sessions_agent_updated` + `USE TEMP B-TREE FOR ORDER BY` → `temp_sort`；`query_session_last50` p50 0.119 ms，计划为 `SEARCH messages USING INDEX idx_messages_session_ts (session_id=?)`，content 回表 → `sql_table_lookup`。冷启动后前 5 次查询仍为 0.12/0.11 ms，说明热库路径已不再是瓶颈。
- 写路径：`turn_write` p95 6.728 ms（`local_fsync` 100%）；`patch_apply` 52 次，avg 13.745 ms / p95 25.313 ms，`nfs_write` 69.4% + `metadata_rpc` 24.8% + `local_io` 5.8%；无 compaction 行。
- 同步门面（OpenClaw `DatabaseSync` 调用形态，`SnapshotApplySyncDatabase` / `openOpenClawSnapshotApplyDatabaseSync`，2026-12-23 跨节点 k3s 运行，[`validation-snapshot-apply.md`](zh-CN/validation-snapshot-apply.md) §15.3，原始 JSON `bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`）：`prepare().run/get/all/iterate` 与 `exec()` 自动记录 op 并按 SQL 语义归类，读 SQL 首次执行时采集 `EXPLAIN QUERY PLAN`。state 库结果：`cold_start` 27.21 ms（`nfs_read` 60.5% / `metadata_rpc` 18.9% / `verify_cpu` 18.8%）；`patch_apply` 4 次 avg 6.07 ms（`nfs_write` 50.7% / `local_io` 34.1% / `metadata_rpc` 15.1%）；`insert_message` avg 0.030 ms、`update_session` 0.017 ms、`commit` 0.089 ms（均 `local_io` 100%）；`query_recent_sessions` warm p50 0.024 ms（`sql_table_lookup` 86% + `temp_sort` 14%，`SCAN sessions USING INDEX idx_sessions_updated` 回表）；`query_session_last50` warm p50 0.035 ms（`sql_table_lookup` 100%）；`count_sessions` / `count_messages` 走覆盖索引（`sql_index_lookup`）。删除候选查询同样命中 `query_recent_sessions` 分类，计数为 115 而非 100。
- 局限：`page_access_samples` 尚未采样；`rows_scanned` 未采集；`quick_check` 与 integrity_check 的读放大只记在阶段耗时，尚未按页归因；`runtime_op_spans` 的瓶颈分类来自 SQL 计划与操作分段，尚未接 C VFS 计数器。两个 SnapshotApply 门面的 `patch_apply` 已由发布 worker 线程执行；`DeltaStreamDatabase` 的 delta 上传仍在主线程，主线程被同步代码长时间阻塞时需显式 `flush()` 调度。
- 形态 B Rust sidecar（`sidecar/`）未接入 `runtime_ops` 表，也不产生 `query_plan_stats`；其指标通过 `ctl status`、日志与 JSON 计数器暴露（[`validation-openclaw-sidecar.md`](zh-CN/validation-openclaw-sidecar.md) §22）。真实 OpenClaw 形态 B e2e 与 v0.2.5 复跑不属于本节的 runtime-ops 归因数据。

## 7. 轻量可选 SQLite metrics（v2.1）

runtime-ops 表适合事后根因追溯，但需要写 SQLite 统计库。若只需要在进程内观测冷启动、查询、写、提交和 patch 维护的计数/延迟，可用默认关闭的 `SqliteMetrics`（`src/sqlite-metrics.ts`）：

- 类别：`cold_start`、`query`、`write`、`commit`、`maintenance`；不创建额外 SQLite 文件。
- 结构：每类固定计数器 + 对数桶直方图（p50/p95/p99 近似）+ `byOp` 聚合 + 有界 `recent` 环形缓冲（默认 64 条，`recentLimit: 0` 关闭）+ 可选同步 `onEvent` 回调。
- 接入：`openSnapshotApplyDatabase`、`openSnapshotApplyDatabaseSync`、`openOpenClawSnapshotApplyDatabaseSync` 的 `metrics?: boolean | SqliteMetrics | SqliteMetricsOptions`；同步门面复用已有 SQL 分类器（commit/rollback → `commit`，读 → `query`，写/DDL → `write`，`patch_apply`/`local_checkpoint` → `maintenance`，构造期初始化 → 带阶段表的 `cold_start`），异步策略记录 `write()`、`read()`、flush/checkpoint 与初始化。`runtimeOps: false` + `metrics: true` 可只启用轻量指标。
- 读取：`db.metricsSnapshot()`（未启用返回 `null`）、`db.resetMetrics()`。

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  runtimeOps: false,
  metrics: { recentLimit: 64, sqlLength: 80, onEvent: (e) => { /* OTel / Prom / stderr */ } },
});
db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(1, Date.now(), "user", "hi");
db.exec("COMMIT");
const snap = db.metricsSnapshot(); // { cold_start, query, write, commit, maintenance, byOp, recent, total }
db.resetMetrics();
```

开销（k3s worker，`bench/metrics-overhead.ts --ops 20000 --rounds 5`，5 轮中位数，runtime-ops 关闭；原始数据 `bench/results/metrics-overhead-k3s-nfsv4.json`、`-nfsv3.json`）：绝对开销约 **0.2–1.1 us/语句**，默认关闭时语句路径只有一次布尔判断、无分配。事务内插入基线最低（本地热库约 2.6 us），相对增幅最高：`on`（聚合 + 64 条 recent）为 +0.24–0.45 us（+13.9–17.3%）；`on_min`（`recentLimit: 0`，仅聚合）为 +0.19–0.39 us；空 `onEvent` + `sqlLength` 与 `on` 同量级。autocommit 写（12.8–13.0 us，主要受 WAL fsync 支配）增幅 1.5–7.8%。`metricsSnapshot()` 每次 6–14 us，应采样调用而非逐语句调用。开关开销只发生在本地热连接上，与 NFS 协议无关；v4.2/v3 行间差异为测量噪声。建议：默认保持关闭；诊断期使用默认 `metrics: true`，需要长期开启时用 `recentLimit: 0` 并接受亚微秒/语句成本；当前不需要再增加采样机制。
