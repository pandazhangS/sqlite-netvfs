# SQLite NetVFS 方案接入与验证文档 v2.1

> 版本：v2.1（2026-12-23）
> 前置版本：`C:\Users\sheng1.zhang\Downloads\SQLite-NetVFS-方案接入与验证文档.md`（v1.1，2026-12-22）；v2.0（Snapshot-apply + 同步门面 + runtime ops）
> 迁移交付包参考：`C:\Users\sheng1.zhang\Downloads\openclaw-sqlite-k8s-nfs-pvc-migration-20261222.zip`（v0.1.0 基线）
> 仓库与验证证据：`docs/zh-CN/validation-snapshot-apply.md` §15（§15.1 Snapshot-apply、§15.2 异步数据库策略与 runtime ops、§15.3 同步 `DatabaseSync` 门面与 k3s 复测）、§16（NFSv3 PVC、NLM 锁、生产 NAS 检查、收益总结）、§17（轻量 metrics 与开销）、`docs/runtime-ops-and-index-layer.md`、`docs/zh-CN/deltastream.md`
> 验证环境：k3s 跨节点 NFSv4.2 / NFSv3 PVC（NFS 服务端 Ubuntu `10.254.254.105`，Pod 固定调度到 CentOS worker `k3s-103` `10.254.254.103`，`/pvc` 为 NFS，`/hot` 为 `emptyDir`；Node v24.24.0 / SQLite 3.54.1 / `node:sqlite`）。生产目标存储为 NAS（NFSv3 场景需核对 NLM，见 §9.2）
>
> **历史文档状态（2026-12-24）**：本文是 v2.1 快照（2026-12-23 验证数据），保留当时实测数字。此后 v0.2.2–v0.2.5 已落地：发布 worker 线程、租约心跳 worker、`netvfs.so` P0 页校验/故障注入/直方图、原生 Rust 发布 sidecar（形态 B）以及真实 OpenClaw 2026.10.9 k3s e2e。最新状态与数据见 `docs/zh-CN/validation-openclaw-sidecar.md` §18–§22、`docs/zh-CN/incremental-sync-pod-integration.md` §1.3 与 `sidecar/README.zh-CN.md`；§7、§8 已标注后续变化。

本版在 v1.1 与 20261222 交付包的基础上，吸收 fork 的增量组提交与“本地存储受限 + 长期积累后冷启动”优化，但将持久层改为 **PVC 物化快照 + 页级增量应用（Snapshot-apply）**，去掉 shard + delta + compaction 的写放大；并补上 OpenClaw 实际使用的同步 `node:sqlite`（`DatabaseSync`）门面与运行时 ops 慢根因统计表。v2.1 增补 NFSv3 PVC 全链路验证（含 `local_lock=none`/NLM 锁实测与生产 NAS 落地检查）以及可选的轻量 SQLite metrics。

---

## 0. 本版更新摘要

1. **Snapshot-apply 替代 shard+delta+compaction**：持久层只有 `snapshot.db`（可用的单文件 SQLite 快照）、`patches/patch-NNNNNNNN.dsp`（`DSDELTA1` 页镜像 + CRC）、`state.json`、`policy.json`、`owner.json`/`leases/`。写路径：捕获本地热库已提交 WAL 帧 → 写 patch（fsync + rename）→ 按页 `pwrite` 到 `snapshot.db` + `ftruncate`/`fsync` → 原子推进 `state.json`；崩溃后按 `seq > state.seq` 幂等重放 pending patch。**compaction 恒为 0**。同一 48 轮跨节点工作负载：Snapshot-apply 持久写入 7.33 MB（写放大 5.89×）、最终 3 文件 7.07 MB、冷恢复内部 28.48 ms；相对 shard+delta golden（10.58 MB、3 次 compaction 6.38 MB、最终 156 文件、冷恢复 80.14 ms）同时降低写放大与冷启动；相对每轮全量快照（309.51 MB）少 42× 持久写入（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.1）。
2. **同步 SnapshotApply 门面（OpenClaw drop-in）**：OpenClaw 用 `new DatabaseSync(path)` + `prepare/exec` 同步调用，不是 `await db.write(tx => ...)`。`openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, opts)`（底层 `SnapshotApplySyncDatabase`）直接包 `SqliteDriver`，构造时同步完成租约/冷恢复/pending patch 重放/`quick_check`，暴露 `DatabaseSync` 同形接口；`prepare()` 返回的语句被代理，`run/get/all/iterate` 自动归类成 `turn_write`/`history_read`/`delete` 等语义操作并采集 `EXPLAIN QUERY PLAN`。后台定时器（默认 20 ms tick / 50 ms flush）把 WAL 帧应用到 durable；`flush()`/`close()` 强制冲刷。
3. **跨节点 k3s 同步实测（2026-12-23，同一次运行 7 个场景）**：`ported_snapshot_apply_sync` 为 **948.1 turns/s（p50 0.133 ms / p95 0.314 ms，原版同步基线 68.4 的 13.9×）**，历史读取 p50 0.099 ms，删除 p50 0.304 ms；state 库 2.01 MB 快照冷恢复内部 **23.25 ms**（拷贝 15.72 ms + `quick_check` 4.88 ms + 租约 3.59 ms）；5 个 `snapshot.db` 全部 `integrity_check=ok`，725 会话 / 14,590 消息精确匹配，compaction 0（§3、`validation-snapshot-apply.md` §15.3）。
4. **运行时 ops 表驱动的慢根因追溯**：`runtime_ops`、`runtime_op_spans`、`cold_start_phases`、`query_plan_stats` 四张表写入本地统计库，可导出摘要并按操作输出 dominant bottleneck / breakdown。同步实测：冷启动 `nfs_read` 60.5%（快照拷贝）+ `metadata_rpc` 18.9%（租约）+ `verify_cpu` 18.8%（`quick_check`）；`patch_apply` `nfs_write` 50.7% + `local_io` 34.1%（WAL 捕获/编码）+ `metadata_rpc` 15.1%；warm 历史查询 `sql_table_lookup` 86–100%（本地热库 p50 0.024–0.038 ms，下一步杠杆是最近会话列表覆盖索引，而非 NFS）。
5. **与 20261222 交付包的关系**：交付包里的 `assets/driver` 仍是 v0.1.0（仅同步门面/组提交/inline netvfs），`assets/snapshot-sidecar` 是 250 ms 全量快照 sidecar。本版的 SnapshotApply 与 runtime-ops 是仓库新增代码（`drivers/ts-sqlite/src/deltastream/{snapshot-apply,snapshot-apply-sync,runtime-ops}.ts` 与 `src/openclaw-adapter.ts` 新工厂），已随 **v0.2.1** 的 `sqlite-netvfs-driver-0.2.1.tgz` 与更新后的 20261223 迁移包发布；旧 20261222 包仍是 v0.1.0 基线。形态 A 的迁移步骤按第 5 节切到 SnapshotApply。
6. **NFSv3 PVC 验证（v2.1）**：同一跨节点环境启用 NFSv3 后，`ported_snapshot_apply_sync` 为 **597.7 turns/s**（同次原版 28.8 的 **20.8×**、组提交 113.0 的 5.3×），history p50 0.105 ms；48 轮内联 Snapshot-apply 总写入 12.61 MB（全量快照 315.41 MB 的约 1/25）、0 compaction、冷恢复 40.34 ms（delta golden 509.39 ms 的约 1/12.6）；driver 冷恢复 48.41 ms，崩溃变体 59.97–78.60 ms。挂载行确认 `local_lock=none`，同节点双进程 NLM 竞争实测返回 `database is locked`（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §16.3）；跨节点 NLM 与服务端重启回收需在生产 NAS 上补测。收益与成本见 §9.1。
7. **轻量可选 SQLite metrics（v2.1）**：`src/sqlite-metrics.ts` 提供默认关闭的内存级指标（`cold_start`、`query`、`write`、`commit`、`maintenance`；固定计数器 + 对数桶直方图 + 有界 recent 环形缓冲，无额外 SQLite 文件）；`open*SnapshotApplyDatabase*` 与 OpenClaw 工厂接受 `metrics` 选项，`metricsSnapshot()` / `resetMetrics()` 读取/清零。k3s 实测开关绝对开销约 0.2–1.1 us/语句（`on` 模式下事务内插入 +0.24–0.45 us，相对 13.9–17.3%；`recentLimit: 0` 仅聚合更低）；默认关闭，建议诊断期开启或采样读取（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §17、§9.3）。

---

## 1. 环境与资产（v2）

| 项 | 值 |
|---|---|
| 仓库 | `D:\pro\sqlite-netvfs`（`main`，fork 提交 `65db559` → 本地 `6f5e97f` 之后为未提交改动） |
| 驱动 | `drivers/ts-sqlite`（Node 24 类型擦除直接运行，无外部运行时依赖） |
| 目标集群 | k3s v1.30.5；NFSv4.2 server 容器在 `10.254.254.105`；worker `k3s-103`（`10.254.254.103`）；Pod `sqlite-dsvfs-lab/dsvfs-node`（`node:24-bookworm`），`/pvc` = PVC，`/hot` = emptyDir |
| 跨节点挂载 | `10.254.254.105:/ /pvc nfs4 rw,vers=4.2,rsize=1048576,wsize=1048576,hard,proto=tcp,timeo=600,retrans=2,clientaddr=10.254.254.103` |
| 运行时 | Node v24.24.0 / SQLite 3.54.1 / `node:sqlite` 同步 `DatabaseSync` |
| 新代码 | `src/deltastream/snapshot-apply.ts`（异步策略）、`snapshot-apply-sync.ts`（同步门面）、`runtime-ops.ts`（统计表/归因）、`openclaw-adapter.ts` 的 `openOpenClawSnapshotApplyDatabaseSync` |
| 测试 | `test/snapshot-apply.test.ts`、`test/snapshot-apply-sync.test.ts`、`test/runtime-ops.test.ts`、`test/sqlite-metrics.test.ts` 等；本地全量 35 通过 / 0 失败 / 4 跳过（Windows 跳过 netvfs 专属用例） |
| 新结果 | `drivers/ts-sqlite/bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`（7 场景，含同步 SnapshotApply）；`openclaw-deltastream-k3s-crossnode-nfs.json`（48 轮内联/异步策略/崩溃）；`openclaw-e2e-k3s-nfsv3-pvc.json`、`openclaw-deltastream-k3s-nfsv3-pvc.json`（NFSv3）；`metrics-overhead-k3s-nfsv4.json`、`-nfsv3.json`（metrics 开销）；`openclaw-snapshot-apply-driver-*.json`（runtime ops 导出） |

`netvfs.so` 的角色不变：用于**直连 NFS**（形态 B/C）的 VFS 计数、`journal_cache` 与可选 `group=1`；SnapshotApply 形态下 SQLite 只在本地 `/hot` 运行，持久化走普通文件 `pwrite` + fsync + rename，**不依赖 `netvfs.so`**。

---

## 2. 方案变化：从 shard+delta+compaction 到 Snapshot-apply

### 2.1 为什么换持久层

fork 的 DeltaStream 持久层是“不可变 base shard + delta 链 + manifest JSON”：长期积累后链变长，必须靠 `compactDeltaChain` 限制链长（每次 compaction 重建 shard/manifest），冷恢复也要重组多个 shard 文件。48 轮跨节点实测中 compaction 6.38 MB、最终 156 个文件、冷恢复 80.14 ms；这是持久层布局造成的写放大，不是增量提交本身固有。

### 2.2 Snapshot-apply 协议

- 持久目录：`snapshot.db`、`patches/patch-NNNNNNNN.dsp`、`state.json`（`{seq, db_size, page_size, updated_at}`）、`policy.json`、`owner.json` + `leases/`。
- 写入：本地热库 `WAL+NORMAL` + `wal_autocheckpoint=0`；捕获已提交 WAL 帧 → 合并为页镜像 patch → 原子写 patch（临时文件 + fsync + rename + 目录 fsync）→ 对 `snapshot.db` 按 `(pgno-1)*page_size` `pwrite` 变更页 + `ftruncate` + `fsync` → 原子写 `state.json` → 清理已应用 patch（保留 1 个）。
- 崩溃恢复：启动时重放 `seq > state.seq` 的 patch（页写入幂等），推进 `state.json`，再把单个 `snapshot.db` 拷贝到本地热路径并 `PRAGMA quick_check`。
- 本地存储受限：策略 `local_storage_limit_bytes` + 高低水位；压力高时先 flush/checkpoint，仍超限则写路径返回 `ERR_LOCAL_STORAGE_LIMIT`（背压）。长期积累不会增长持久文件数或要求 compaction（细节：`validation-snapshot-apply.md` §15.1/§15.2）。
- 单写者：`owner.json` + `leases/` 租约 + fencing；被接管后旧写者操作报 `ERR_FENCED`。

### 2.3 两种 API 形态

| 场景 | 策略 | OpenClaw/业务调用 |
|---|---|---|
| 可改为异步写者 | `openSnapshotApplyDatabase()`（`SnapshotApplyDatabase`） | `await db.write(tx => tx.run(...))` / `await db.read(...)`；`SnapshotApplyOpMeta` 标注语义操作 |
| 保持 `DatabaseSync` 同步调用（OpenClaw 现状） | `openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, opts)`（`SnapshotApplySyncDatabase`） | `db.prepare(sql).run/get/all/iterate`、`db.exec("BEGIN IMMEDIATE")/exec("COMMIT")`；SQL 自动归类，无需改调用点 |

同步门面注意事项：

- 冷恢复与 `quick_check` 在构造函数内同步执行；启动耗时随快照大小线性增长（整文件拷贝）。
- v2.1 时后台应用 patch 的定时器与 NFS 写入在**主线程**执行（k3s 实测每次 `patch_apply` 均值 6.07 ms），同步循环完全不 yield 时 patch 会推迟到 `flush()`/`close()`。后续版本已把同步/异步 SnapshotApply 的 WAL 捕获与 patch 发布迁到 `PublisherWorkerHost` worker 线程（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2），租约续期迁到 `LeaseHeartbeat` worker（§19.2），并实现原生 Rust 发布 sidecar（形态 B，`sidecar/`），供真实 OpenClaw 这类多句柄/多线程应用使用（§22.2–§22.3）。本地 SQLite 提交仍在主线程。
- 定时器与租约续期已 `unref`，不会阻止进程退出；`close()` 始终先 `flush()` 再释放租约后关闭。

---

## 3. k3s 跨节点 NFSv4.2 复测结果

运行：Pod 内 `node bench/openclaw-e2e.ts --nfs-dir /pvc/oc-sync-nfs --local-dir /hot/oc-sync-hot --json /pvc/oc-sync-nfs/sync-bench.json`，7 个不依赖 `netvfs.so` 的场景在同一进程顺序执行（单次运行，主机/网络抖动仍存在；旧场景的 8 次中位区间见 `validation-report.md` §12）。工作负载：5 库（state + 4 agent）、800 会话 × 20 消息、120 turn（每 turn 4 state + 2 agent 语句）、100 次历史读取（20 条最近会话 + 单会话最近 50 条）、15 次删除（每事务 5 会话及消息）。SnapshotApply 场景 seed 后删除 `/hot`，启动阶段是真实冷恢复。

| 场景（同一次运行） | 启动 ms | 历史 p50 ms | Turns/s | Turn p50/p95 ms | 删除 p50 ms |
|---|---:|---:|---:|---:|---:|
| 原版 OpenClaw NFS 基线：DELETE+FULL，同步 `DatabaseSync` | 5.66 | 0.095 | 68.4 | 10.223 / 47.073 | 2.569 |
| 移植 NFS：PERSIST+FULL，同步 | 26.63 | 0.737 | 53.8 | 11.334 / 74.903 | 2.301 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 | 9.82 | 0.550 | 681.6 | 11.333 / 15.249 | 4.729 |
| 移植 NFS：PERSIST+FULL + 组提交 + EXCLUSIVE | 9.71 | 0.065 | 386.2 | 19.076 / 41.644 | 5.693 |
| 本地热库 WAL+NORMAL + 250 ms 快照 sidecar（同步） | 5.78 | 0.074 | 2,188.1 | 0.105 / 0.207 | 0.232 |
| 本地 WAL 参考（RWO 形态） | 5.67 | 0.072 | 3,471.7 | 0.100 / 0.212 | 0.227 |
| **SnapshotApply 同步门面：`/hot` WAL+NORMAL + 页增量 → `/pvc` snapshot.db** | **253.69** | **0.099** | **948.1** | **0.133 / 0.314** | **0.304** |

启动口径：非快照场景打开已存在库文件；SnapshotApply 场景删除 `/hot` 后从 `/pvc` 冷恢复 5 个库。253.69 ms 包含 5 ×（runtime-ops 统计库建表 + 租约 + 快照拷贝 + `quick_check` + 行数统计）；state 库自身恢复 `restoreInfo` 为 23.25 ms，`cold_start` op 27.21 ms。

持久层与校验：

- state 库：4 个 patch（journal 205,144 B + 应用 204,800 B + state 408 B；50 页；1,089 WAL 帧；480 次提交；0 checkpoint；1 次 chain reset；清理 4 个 patch）。
- 4 个 agent 库：各 4 个 patch（journal 94,444 B + 应用 94,208 B；23 页；127 帧；60 次提交）。
- `close()` 后 5 个 `snapshot.db` 全部 `integrity_check = ok`；state 快照 725 会话 / 14,590 消息精确一致（`sessionsCountMismatch=0`），state 快照 2,027,520 B，agent 快照合计 360,448 B，state `seq=6`，agent `seq=5`，agent memory 4,120 行；compaction 0。

冷恢复阶段（state）：`lease_acquire` 3.593 ms、`policy_load` 0.327、`recover_patches` 0.994、`local_copy` 15.715（2,011,136 B）、`db_open` 0.487、`quick_check` 4.878。

### 3.1 运行时 ops 慢根因（state 库）

| 操作 | n | avg ms | p50 / p95 ms | 主瓶颈（占比） | 说明 |
|---|---:|---:|---:|---|---|
| `cold_start` | 1 | 27.209 | — | `nfs_read` 60.5% | `metadata_rpc` 18.9%（租约/策略/恢复）、`verify_cpu` 18.8%（`quick_check`）、`local_io` 1.9% |
| `patch_apply` | 4 | 6.069 | 5.944 / 6.626 | `nfs_write` 50.7% | `local_io` 34.1%（WAL 捕获/delta 编码）、`metadata_rpc` 15.1% |
| `insert_message` | 240 | 0.030 | 0.021 / 0.058 | `local_io` 100% | 本地 WAL 提交 |
| `update_session` | 120 | 0.017 | 0.016 / 0.025 | `local_io` 100% | — |
| `insert_meta` | 120 | 0.014 | 0.011 / 0.020 | `local_io` 100% | — |
| `commit` | 15 | 0.089 | 0.071 / 0.329 | `local_io` 100% | 删除事务 |
| `query_recent_sessions`（warm） | 112 | 0.025 | 0.024 / 0.033 | `sql_table_lookup` 86.0% | `temp_sort` 14.0%；`SCAN sessions USING INDEX idx_sessions_updated` 回表取 `id/title/message_count` |
| `query_session_last50`（warm） | 98 | 0.038 | 0.035 / 0.046 | `sql_table_lookup` 100% | `SEARCH messages USING INDEX idx_messages_session (session_id=?)`，content 回表 |
| `delete_message` / `delete_session` | 15 / 15 | 0.094 / 0.019 | 0.093–0.135 / 0.017–0.033 | `local_io` 100% | — |
| `count_sessions` / `count_messages` | 3 / 2 | 0.311 / 0.027 | 0.015–0.908 / 0.017–0.036 | `sql_index_lookup` 100% | 覆盖索引扫描 |

说明：删除候选查询（`SELECT id FROM sessions ORDER BY updated_at ASC, id ASC LIMIT ?`）计划为索引扫描 + `USE TEMP B-TREE FOR LAST TERM OF ORDER BY`，其 SQL 也命中 `query_recent_sessions` 分类，所以该 op 计数为 115（100 次历史读取 + 15 次删除候选）。这些行都指向同一结论：冷恢复的第一瓶颈是快照拷贝（O(库大小)），其次是租约元数据；历史查询已在本地热库亚 0.1 ms，下一步是 schema/覆盖索引；`patch_apply` 的 NFS 写入约占一半，另一半是本地 WAL 捕获与编码。

---

## 4. 推荐配置矩阵 v2

v1.1 的 A–E（本地盘 / RWO 块设备 / RWX 直连 NFS / 多库并发 / netvfs 校验）继续有效，完整参数与实测见 v1.1 文档 §4 与 `docs/zh-CN/validation-report.md` §1–§14。本版新增/升级本地热库形态：

### A1. 本地热库 + SnapshotApply 同步门面（RWX NFS/CephFS 推荐，替代旧形态 A 的全量快照 sidecar）

适用：OpenClaw 使用同步 `DatabaseSync`，本地有 `emptyDir`/tmpfs 热盘，PVC 为 RWX NFS/CephFS，要求单写者、冷启动从单文件恢复、避免全量快照与 compaction 写放大。

```ts
import { openOpenClawSnapshotApplyDatabaseSync } from "sqlite-netvfs-driver";

const db = openOpenClawSnapshotApplyDatabaseSync(
  "/hot/openclaw/state.db",   // emptyDir 本地热库
  "/pvc/openclaw/state",      // durable：snapshot.db + patches/ + state.json + 租约
  {
    storageKind: "shared_network",
    tickIntervalMs: 20,
    policy: {
      delta_flush_interval_ms: 50,
      max_delta_pages: 256,
      max_delta_bytes: 4 * 1024 * 1024,
      local_storage_limit_bytes: 192 * 1024 * 1024,
    },
    runtimeOps: { dbPath: "/hot/openclaw/runtime-ops.db" },
  },
);
// 业务代码继续使用 db.prepare(...).run/get/all 与 db.exec(...)
db.close(); // flush patch -> 释放租约 -> 关闭
```

- 部署硬约束：`replicas: 1` + `strategy: Recreate`（禁止 RollingUpdate/双 Pod 挂同卷）；每个 DB 一个 durable 目录（`durableDir` 下的租约是目录级）；`/hot` 只放热库与 runtime-ops 统计库，非 SQLite 文件另放 PVC。
- RPO：最后一次成功应用的 patch 之后的数据在崩溃时由 pending patch 幂等重放补齐；若 patch 尚未写出，最多丢一个 `delta_flush_interval_ms` 窗口（与 OpenClaw 写入节奏相关，实测 120 turn 只产生 4 个 patch）。
- 观测：`db.stats()`（counters/usage/state/restoreInfo/backpressured/fenced）与 `db.runtimeOpsSummary()` / `db.runtimeOpsRootCause(op)`；重点看 `cold_start`、`patch_apply`、`history_read` 的 dominant bottleneck。
- 索引建议（来自实测计划）：`sessions` 目前只有 `idx_sessions_updated(updated_at DESC)`，最近会话列表 `SELECT id, title, updated_at, message_count ... ORDER BY updated_at DESC` 仍需回表；可评估覆盖索引（含 `id, title, message_count`）以去掉 `sql_table_lookup`/`temp_sort`。`messages` 的 `(session_id, id)` 索引命中后回表取 `content` 属预期。
- 不适用/需改架构：库远大于本地热盘（整份快照拷贝仍是 O(库大小)，见第 7 节）、要求本地提交也完全零事件循环阻塞（SnapshotApply 的 WAL 捕获/patch 发布已迁到 worker，见[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2；本地 SQLite 写仍在主线程）、多写者共享同一 durable 目录。

### B / C / D / E

保持 v1.1 结论：RWO 块设备用 `WAL+NORMAL`（可 `EXCLUSIVE`）；RWX 必须直连时用单写者 `PERSIST+FULL`（真实 NFS 比 DELETE 快 52%）+ 批处理 + 单连接时 `EXCLUSIVE`；`netvfs group=1` 在真实 NFS 无稳定收益，保持 `group=0`；`netvfs journal_cache=1` 仅单写者 PERSIST。跨节点 k3s 直连 NFS 的组提交与 `EXCLUSIVE` 实测见 `validation-report.md` §12。

---

## 5. Runbook 更新（迁移到 SnapshotApply 形态 A1）

阶段 0（预检）、阶段 1（预发）、阶段 4（回滚）与 v1.1 §5 基本一致，替换点如下：

### 5.1 迁移现有库到 SnapshotApply

1. 停写（`replicas: 0` 或停 Gateway），确认无 `.db/-wal/-shm` 打开者；`PRAGMA wal_checkpoint(TRUNCATE)`、`PRAGMA integrity_check` 必须 `ok`。
2. 复制单文件库（`VACUUM INTO` 或停写后直接拷贝主库）到新 Pod 的 `/hot/openclaw/state.db`（可先用临时 Pod 完成 bootstrap）。
3. 首次用 `openOpenClawSnapshotApplyDatabaseSync` 打开（durable 目录为空）：构造时 checkpoint → 原子拷贝为 `/pvc/.../snapshot.db` → 写 `state.json{seq:0}` → 打开热库。随后关闭即完成首个 durable 快照。
4. 重复对每个 agent DB（`agent-0.db` …）建立各自的热库与 durable 目录。
5. 正式部署：Pod 挂 `/hot` emptyDir 与 `/pvc` PVC，`replicas: 1` + `Recreate`；启动后检查日志/`stats()`：`restoreInfo.source === "durable"`，5 个 `snapshot.db` `integrity_check=ok`，行数与源库一致。
6. 观察：`runtime_ops` 表（`cold_start_phases`、`patch_apply`、`query_plan_stats`、root causes）；`state.json.seq` 单调推进；`patches/` 只保留最近 1 个；`backpressured`/`fenced` 为 false；`local_storage_limit_bytes` 高于热库 + WAL 峰值。

### 5.2 回滚（SnapshotApply → 旧形态）

- 停止新 Pod（保证单写者，避免双写）。
- **`/pvc/.../snapshot.db` 本身就是合法 SQLite 文件**：校验 `PRAGMA integrity_check` 后，直接把 `snapshot.db` 拷贝/原子发布为旧形态的 `state.db`（或交给旧版 `snapshot_tool.py` 的 `snapshot` 生成 baseline 代），再按旧配置启动。若发现 `patches/` 中存在 `seq > state.seq` 的 pending patch，应先用 SnapshotApply 打开一次完成重放并关闭，再取 `snapshot.db`。
- 启动旧实例后执行 `integrity_check`、行数与业务冒烟；记录 RPO（最后一次已应用 patch 之后、且未写出的热库数据会丢失；若需零丢失则保持只读/停写直到确认不回滚）。

---

## 6. 验证覆盖（v1.1 H1–H14 + 本版新增）

| 编号 | 计划项 | 状态 | 证据 |
|---|---|---|---|
| H1–H14 | NFS 基线/策略、WAL 边界、synchronous、批处理/组提交、journal、EXCLUSIVE、page_size、busy_timeout、本地热库+快照、页帧/组提交原型、OpenClaw doctor、多客户端/挂载参数 | 同 v1.1（H8/H9/H12 仍部分或未测） | 见 v1.1 文档 §6、§9 与 `validation-report.md` §1–§14 |
| H15 | Snapshot-apply 物化快照增量应用（无 shard/compaction） | **跨节点 k3s 验证** | 48 轮：7.33 MB 写 / 0 compaction / 3 文件 / 冷恢复 28.48 ms；崩溃变体重放 1 pending patch 后 3704 行完整（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.1） |
| H16 | 异步 `SnapshotApplyDatabase` + runtime ops 归因 | **跨节点 k3s 验证** | 7.76 MB durable / 52 patches / 零 compaction / 冷恢复 33.0 ms；四张统计表与 root cause（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.2） |
| H17 | OpenClaw 同步 `DatabaseSync` 门面（`SnapshotApplySyncDatabase`） | **跨节点 k3s 验证 + 单测** | 948.1 turns/s（13.9× 同次原版 68.4）、state 冷恢复 23.25 ms、5 库 integrity ok / 725 会话 / 14,590 消息、compaction 0；`test/snapshot-apply-sync.test.ts` 5 项通过（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.3） |
| H18 | 同步门面 main-thread timer 阻塞 | **已解决（发布 worker）** | 原 `patch_apply` 均值 6.07 ms（主线程）；现同步/异步 SnapshotApply 的 WAL 捕获与 patch 发布均在 worker 线程（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2） |
| H19 | 掉电/服务端重启/网络分区 | **未验证** | 仍需目标环境补测（第 7 节） |
| H20 | NFSv3 PVC（`vers=3,local_lock=none`） | **跨节点 k3s 验证 + 单测** | 597.7 turns/s（20.8× 原版）、12.61 MB / 0 compaction、冷恢复 40.34 ms（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §16、§9.1）；NLM 同节点双进程竞争通过（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §16.3） |
| H21 | 轻量可选 SQLite metrics | **跨节点 k3s 验证 + 单测** | 3 项单测通过；off/on/on_min/on_callback 开销 0.2–1.1 us/语句（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §17、§9.3） |
| H22 | 生产 NAS 跨节点 NFSv3 NLM / 网关 failover 锁回收 | **待目标环境验证** | 按 §9.2 检查表执行；本实验仅同节点双进程 NLM 竞争 |
| H23 | 真实 OpenClaw 2026.10.9 Gateway（WS、历史会话、冷重启） | **k3s 验证** | 18 插件 / 0 错误、WS 探针 5/5、`doctor` 0 errors（3 条 advisory）、`--session-sqlite inspect` `integrityCheck=ok`（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18、[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22）；嵌入式形态 A 多句柄并发仍失败（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3） |
| H24 | 原生 Rust 发布 sidecar（形态 B）与 v0.2.5 发布二进制 | **k3s e2e + `cargo test`** | 421 MB agent 库 9 patch / 128 页、`seq=10`、正常关闭后快照与本地库逐字节一致（102,842 页 0 页不同）、restore 1,024 ms；WAL-unlink 测试 `seq=2`（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.2–§22.3） |

---

## 7. 上生产前缺口（v2）

1. **持久性与故障注入**：`kill -9` 崩溃恢复已验证；掉电（`dm-flakey`/虚机断电）、NFS 服务端重启/网络分区未测；需验证 `quick_check` 与 pending patch 重放在真实故障下无数据丢失。
2. **大库冷启动**：SnapshotApply 冷恢复仍是整文件拷贝（O(库大小)）；若生产库远大于本地热盘或冷启动预算，需要按需页/分片索引 VFS（`shardvfs` 设计见 `docs/runtime-ops-and-index-layer.md`）。`netvfs.so` 已构建并带 P0 页校验/故障注入/直方图，但 `shardvfs` 按需页仍未实现。真实 OpenClaw 421 MB agent 库形态 B 的 `restore` 实测 1,024–1,699 ms（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22）。
3. **同步门面事件循环阻塞**：原主线程 timer 每次 patch apply 约 6 ms；现已由发布 worker 线程执行 WAL 捕获与 patch 发布（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2），本地 SQLite 提交仍在主线程，长时间同步写循环中仍可用显式 `flush()` 同步点。
4. **真实 OpenClaw 二进制（H12）**：已补测。真实 OpenClaw `2026.10.9 (8b18b55)` Gateway 在 k3s Pod 通过 WS `health`/`sessions.list`/`chat.history`、`openclaw doctor`、`--session-sqlite inspect` 与冷重启（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18）；形态 B Rust sidecar 完成真实 Gateway 的 agent 库发布/恢复端到端（§22.2–§22.3），并在真实镜像全新 Pod 中完成全局 state 库与 `agents/` 动态库的自动发现、空 durable seed 与空 `/hot` 恢复（§25）。未覆盖：持续模型 provider turn（实验环境 HTTP 403）、并发用户会话、断电、`openclaw.json` 配置同步与单库模式等待运行期才出现的本地库；嵌入式形态 A 在真实 Gateway 多句柄并发下失败（§18.3），未修改应用请用形态 B。
5. **打包发布**：v0.2.1 是本文数据对应的驱动版本；当前仓库已发布 v0.2.5（含原生 Rust sidecar 二进制与驱动包），本文档证据保留 v2.1 快照。旧 20261222 zip 保留为 v0.1.0 历史基线。
6. **运行方差**：本次同步 SnapshotApply 为单次运行；正式选型前按同环境多跑几次取中位区间，并与旧形态 A 的同负载冷恢复/持久字节对比。
7. **`syncfs` 副作用与多租户**：共享卷上 `netvfs group=1` 仍默认关闭；如目标环境开启需评估对邻居的影响。
8. **形态 A 嵌入多句柄与形态 B 范围**：嵌入式 `SnapshotApplySyncDatabase`/`SnapshotApplyDatabase` 假设所有访问都经同一属主门面，真实 OpenClaw 的多 worker 线程/子进程并发打开 state 库使其失败（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3）；进程级 handle broker 未实现，未修改应用请走形态 B。形态 B 的多 agent 模式已覆盖 `agents/` 下 22 个库（含运行期动态创建的 subagent 库）与 HTTP 同步门禁（§22.5），并在全新 Pod 中验证了全局 `state/openclaw.sqlite` 与 `agents/` 动态库的自动 seed/恢复（§25）；sidecar 停机期间 SQLite checkpoint/unlink 的 WAL 帧无法恢复。

---

## 8. 复现与文件清单

> 以下命令与文件清单对应 v2.1（2026-12-23）快照；当前仓库测试数已变化（驱动 72 项：68 通过 / 4 跳过，Rust sidecar `cargo test` Ubuntu 66/66、Windows 55/55（含 gate/dynamic_agents/single_bootstrap），`tests/test_vfs_features.py` 9/9，增量稳定性 harness 14/14），最新复现步骤见 `docs/zh-CN/migration-runbook.md` 与 `docs/zh-CN/validation-openclaw-sidecar.md` §19–§25。

本地（`D:\pro\sqlite-netvfs\drivers\ts-sqlite`）：

```bash
npm run typecheck
npm test                                  # v2.1 时 35 通过 / 0 失败 / 4 跳过（Windows）；当前 72 项中 68 通过 / 4 跳过
node bench/openclaw-e2e.ts --only ported_snapshot_apply_sync \
  --agents 2 --sessions 40 --messages-per-session 5 --turns 20 \
  --reads 5 --deletes 1 --delete-batch 3 --json bench/results/smoke.json
```

k3s（上传 `drivers/ts-sqlite` 到 `/pvc/code6` 后，在 Pod `sqlite-dsvfs-lab/dsvfs-node` 内）：

```bash
mkdir -p /pvc/oc-sync-nfs /hot/oc-sync-hot
cd /pvc/code6/drivers/ts-sqlite
node bench/openclaw-e2e.ts \
  --nfs-dir /pvc/oc-sync-nfs --local-dir /hot/oc-sync-hot \
  --json /pvc/oc-sync-nfs/sync-bench.json
# 只跑 SnapshotApply 场景：追加 --only ported_snapshot_apply_sync
```

文件：

- 结果：`drivers/ts-sqlite/bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`（§3 原始数据）；`openclaw-deltastream-k3s-crossnode-nfs.json`（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.1–15.2）；`openclaw-snapshot-apply-driver-runtime-ops.json`、`-cold-runtime-ops.json`、`-crash-cold-runtime-ops.json`；v0.2.5 后续结果见 `docs/zh-CN/validation-openclaw-sidecar.md` §19–§22（`incremental-stability-*.json`、`ext-perf-*.json`、`examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224*.json`）。
- 代码：`drivers/ts-sqlite/src/deltastream/snapshot-apply.ts`、`snapshot-apply-sync.ts`、`runtime-ops.ts`、`src/openclaw-adapter.ts`、`src/index.ts`；后续新增 `sidecar/`（Rust sidecar）、`snapshot-publisher-host.ts`、`lease-heartbeat.ts`、`sqlite-metrics.ts`。
- harness：`drivers/ts-sqlite/bench/openclaw-e2e.ts`（新增 `ported_snapshot_apply_sync` 与 `--only`）、`bench/deltastream-nfs-e2e.ts`；后续新增 `bench/incremental-sync-stability.ts`。
- 测试：`drivers/ts-sqlite/test/snapshot-apply.test.ts`、`test/snapshot-apply-sync.test.ts`、`test/runtime-ops.test.ts`；后续新增 `test/snapshot-publisher-worker.test.ts`、`test/lease-heartbeat.test.ts`、`test/sqlite-metrics.test.ts`、`tests/test_vfs_features.py` 与 `sidecar/` 的 `cargo test`。
- 文档：`docs/zh-CN/validation-snapshot-apply.md` §15–§17（本文数据）与 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18–§22（后续）；`docs/runtime-ops-and-index-layer.md`、`docs/zh-CN/deltastream.md`、`docs/zh-CN/extension-capabilities.md`、`docs/zh-CN/incremental-sync-pod-integration.md`、`sidecar/README.zh-CN.md`、`drivers/ts-sqlite/README.zh-CN.md`、`examples/openclaw-migration/README.md`。
- 旧版参考：`C:\Users\sheng1.zhang\Downloads\SQLite-NetVFS-方案接入与验证文档.md`（v1.1）；迁移交付包 `C:\Users\sheng1.zhang\Downloads\openclaw-sqlite-k8s-nfs-pvc-migration-20261222.zip`。

---

## 9. v2.1 增补：NFSv3 PVC、生产 NAS 与轻量 metrics

### 9.1 NFSv3 PVC 收益

验证环境与 §3 同一 k3s 跨节点集群；NFS 服务端启用 `+3 +4 +4.1 +4.2`，PV 使用 `examples/k8s/nfsv3-golden-lab.yaml`（`vers=3,hard,timeo=600,retrans=2,local_lock=none`，`/export`），Pod `dsvfs-node-v3` 固定 `k3s-103`。完整数据见 `validation-snapshot-apply.md` §16。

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

- 与 NFSv4.2 对比：v3 吞吐为 v4.2 的 63%（597.7 vs 948.1），冷恢复 28.50 vs 23.25 ms，`patch_apply` 9.20 vs 6.07 ms；本地热库 turn 路径不变（0.135 vs 0.133 ms p50）。存储可选协议时优先 v4.2。
- 成本/注意：5 库总启动 336.77 ms 包含 5 次 runtime-ops 建表与快照拷贝，在该 800 会话规模下高于原版 79.76 ms；冷恢复随快照大小线性增长，收益在写放大、历史读取、turn 吞吐与可预测恢复，不在小库启动。
- 崩溃恢复：内联崩溃变体重放 1 个 patch / 22 页（90,112 B，12.01 ms），驱动崩溃变体重放 1 个 patch / 10 页（40,960 B），恢复后 3704/3707 条消息且 `integrity_check=ok`。

### 9.2 生产 NAS 的 NFSv3 / NLM 检查

生产 PVC 位于支持 NFSv3 的 NAS 时，实验内核 NFS 服务端的数字可作机制与量级参考；落地前需在生产 NAS 网关上确认：

1. **协议选择**：若生产 NAS 支持 NFSv4.1/4.2，优先 v4.2（内建锁，不依赖 NLM/rpcbind 动态端口，本实验也更快）。只有 NFSv3 时再走下述检查。
2. **NLM 可达**：`rpcinfo -p <nas-vip>` 应看到 `nfs` 3（tcp 2049）、`mountd`、`nlockmgr`（3/4）；防火墙/rpcbind 显式固定或放通 mountd、lockd、NSM 端口。挂载显式写 `vers=3,hard,timeo=600,retrans=2,local_lock=none`；`cat /proc/mounts` 确认 `local_lock=none`。
3. **跨节点锁竞争**：两个不同节点的 Pod 挂同一 PVC，客户端 A `BEGIN IMMEDIATE` 持锁，B 以 `PRAGMA busy_timeout=0; BEGIN IMMEDIATE` 必须得到 `database is locked`；持锁时 `ss -tn` 应看到到 nlockmgr 的连接。若 B 也能写，NLM 未生效，禁止多客户端直连 SQLite。
4. **不要用 `nolock` / `local_lock=all` 绕过 NLM**：这会使跨客户端互斥失效。SnapshotApply 设计本身要求单写者（租约 + fencing，`replicas: 1` + `Recreate`），NLM 是额外防线。
5. **故障语义**：网关 failover/重启的 NLM grace/reclaim、`ESTALE`/`EIO`、`hard` 挂载卡住风险需实测；本次实验未覆盖。

### 9.3 轻量可选 SQLite metrics

`drivers/ts-sqlite/src/sqlite-metrics.ts`（导出 `SqliteMetrics`、`createSqliteMetrics` 及类型）是默认关闭的内存级指标收集器：

- 类别：`cold_start`、`query`、`write`、`commit`、`maintenance`；不用额外 SQLite 文件。
- 结构：固定计数器 + 对数桶直方图（p50/p95/p99 近似）+ `byOp` 聚合 + 有界 `recent` 环形缓冲（默认 64，可 0 关闭）+ 可选同步 `onEvent` 回调（可接 OTel/Prom/stderr）。
- 接入：`openSnapshotApplyDatabase`、`openSnapshotApplyDatabaseSync`、`openOpenClawSnapshotApplyDatabaseSync` 的 `metrics?: boolean | SqliteMetrics | SqliteMetricsOptions`；`runtimeOps: false` 可只测轻量 metrics。同步门面通过既有 SQL 分类器记录 commit/rollback、读、写/DDL、`patch_apply`/`local_checkpoint` 与构造期 `cold_start` 阶段。
- 读取：`db.metricsSnapshot()`（未开启返回 `null`）与 `db.resetMetrics()`；应采样读取（每次 6–14 us），不要逐语句调用。

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  runtimeOps: false,
  metrics: { recentLimit: 64, sqlLength: 80, onEvent: (e) => { /* export */ } },
});
db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(1, Date.now(), "user", "hi");
const snap = db.metricsSnapshot();   // cold_start / query / write / commit / maintenance + byOp + recent
```

开销（k3s，`bench/metrics-overhead.ts --ops 20000 --rounds 5`，中位数，关闭 runtimeOps；`bench/results/metrics-overhead-k3s-nfsv4.json`、`-nfsv3.json`）：关闭与开启的绝对差约 **0.2–1.1 us/语句**。事务内插入基线最低（本地热库无 fsync 约 2.6 us），相对增幅最高（`on` +13.9–17.3%，绝对 +0.24–0.45 us）；autocommit 写（12.8–13.0 us，受 WAL fsync 支配）增幅 1.5–7.8%；`recentLimit: 0` 仅聚合把写开销压到约 +0.2–0.4 us；`onEvent` 空回调 + `sqlLength` 与 `on` 同量级。默认关闭时语句路径只有一次布尔判断、无分配。结论：保持可选开关与采样读取；如线上要常开，先用 `recentLimit: 0` 并接受每语句亚微秒成本；暂时不需要为相对百分比增加更复杂的采样机制。
