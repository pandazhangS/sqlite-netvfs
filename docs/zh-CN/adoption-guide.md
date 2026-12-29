# 采纳指南：分层收益与组合选型

`sqlite-netvfs` 是一套 SQLite 访问栈，包含四个可独立采纳的层：OpenClaw 适配层、TypeScript 驱动、可加载 VFS 扩展，以及本地热库拓扑。每一层消除不同的成本；它们的收益**不是简单相乘**，合适的组合取决于持久性目标、连接模型，以及写入调用点能否改造。

本地热库拓扑之上现已实现增量发布层：TS `SnapshotApply` 驱动/门面（worker 线程 WAL 捕获与 patch 发布）以及原生 Rust 发布 sidecar（形态 B，`sidecar/`，让普通 SQLite 应用继续写本地热库）。下面 8 次运行矩阵仍是早期“本地热库 + 250 ms 全量快照”拓扑的实测基线；增量发布结果单列在“增量发布”一节。

以下主要数字来自跨节点 k3s NFSv4.2 PVC 验证（`docs/zh-CN/validation-report.md` §12）：现有 k3s v1.30.5 集群；NFS 服务端运行在 Ubuntu server 节点（`10.254.254.105`）的特权 host-network 容器中，PV/PVC 由 CentOS Stream 9 worker `k3s-103`（`10.254.254.103`）通过 NFSv4.2 挂载，Pod 固定调度到该 worker；Node 24.14.0、SQLite 3.51.2、800 会话×20 消息负载；**连续 8 次运行**（`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`，全部 `integrity_check=ok`）。NFS 流量经 `10.254.254.0/24` 跨两台节点。不同运行吞吐有波动，因此表格同时给出最小–最大范围和中位数，不挑选最快一次。

`1+1+1` 是全部优化项累加的最终组合：适配层本地策略 + TS 驱动组提交 + `netvfs.so` + 本地热库快照拓扑。该组合不启用 `EXCLUSIVE`（它会阻塞快照 sidecar 读连接）；`journal_cache` 会随扩展加载，但 WAL 下没有冷 `-journal` 可缓存，因此不产生增益。本地存储下组提交使用 `windowMs=0`；默认的 2 ms 窗口面向 NFS，在快速本地提交上会引入额外延迟。

## 四个层

| 层 | 组件 / 入口 | 改变什么 | 约束 / 默认 |
|---|---|---|---|
| **L1 适配层** | `drivers/ts-sqlite/src/openclaw-adapter.ts` 的 `openOpenClawDatabaseSync()` 与 `lockingMode` | 检测存储（本地 / NFS / SSHFS）、套用 OpenClaw journal 策略、切换 `PERSIST`、`synchronous=FULL`、可选 `locking_mode=EXCLUSIVE`，并可内联加载扩展 | `EXCLUSIVE` 要求每库单连接，会阻塞其他连接和快照 sidecar；不做提交合并 |
| **L2 定制驱动** | `openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` | 把并发的 `write(tx => ...)` 回调合并进一个 SQLite 事务/一次 COMMIT，每个回调带独立 `SAVEPOINT` 做错误隔离 | 写入调用点必须走 `write()`；进程内单写者/每库；基准使用 8 个并发异步写者；本地存储 `windowMs=0`，NFS 为 2 ms |
| **L3 VFS 扩展** | `netvfs.so`（`netvfs` 选项） | VFS 包装、操作计数器、延迟注入、可选 `journal_cache=1`（冷 `-journal` 缓存）、可选 `group=1` `syncfs`（仅真实 NFSv4.2 上的 PERSIST 有正收益，默认关闭），以及已实现的 P0 页校验（`page_checksum=1`，8 字节保留区）、故障注入（`netvfs_fault()`）与 9 类 op 延迟直方图（`timing=1`、`netvfs_hist()`） | 页校验要求数据库带 8 字节保留区且只覆盖满页写；`journal_cache` 假设单写者，新进程对每库仍需一次真实探测；`group=1` 默认关闭；本地热库 WAL 下无收益；故障注入/配置是进程级验证工具 |
| **L4 本地热库拓扑** | 适配层本地策略 + 本地 `WAL`/`NORMAL` 库 + 发布到 PVC：250 ms 全量快照 sidecar（8 次矩阵基线）或增量发布（`SnapshotApply` TS 驱动，或面向普通 SQLite 应用的形态 B `netvfs-sidecar`） | 把热提交路径移出 NFS，并把一致性 `snapshot.db`（增量路径附最新页 patch）发布到 PVC | 热库位于 Pod 本地 `emptyDir`/本地 PV；全量快照 RPO = 间隔 + 拷贝耗时；增量 RPO = 最后已发布 patch + 最多一个 flush 窗口（默认 100 ms）+ tick，并配合 pending patch 重放；单写者租约；恢复仍需整份拷贝，必须演练 |

## 实测组合矩阵——仅全量快照基线（跨节点 k3s NFSv4.2 PVC，8 次运行）

本矩阵测的是每 250 ms 发布全量快照的本地热库拓扑，保留为该快照组合的基线；增量发布（`SnapshotApply` / Rust sidecar）单独在下一节报告。

基线：原版 OpenClaw NFS 策略（`DELETE+FULL`、同步 `DatabaseSync`、无组提交、无扩展）。吞吐单位为 turns/s；中位数取 8 次运行的中位；倍率以基线中位（本组 8 次为 80.3 turns/s）为分母。原版基线波动较大（34.3–114.6），倍率应视为近似值并结合范围阅读。

| 采纳组合 | 包含层 | Turns/s（最小–最大，中位） | 相对基线（中位） | 主要效果与约束 |
|---|---|---:|---:|---|
| 原版 OpenClaw NFS 策略 | 基线 | 34.3–114.6（80.3） | 1× | 对照；严格 NFS `FULL` 持久性；运行间波动大 |
| `PERSIST+FULL`，同步 | L1 | 42.5–77.2（51.1） | ~0.64× | 仅策略切换；该路径无吞吐增益，但消除 DELETE churn |
| `PERSIST+FULL` + `EXCLUSIVE` + `journal_cache`，同步 | L1 + L3 | 87.7–130.2（102.2） | ~1.3× | 读取 p50 回到 0.061–0.097 ms；吞吐仍远低于组提交 |
| `PERSIST+FULL` + 驱动组提交 | L1 + L2 | 161.9–688.5（465.2） | ~5.8× | 直连 NFS 主要收益；写入需改走 `write()`；运行间波动大 |
| 组提交 + `EXCLUSIVE` | L1 + L2 | 425.7–1090.6（687.1） | ~8.6× | `EXCLUSIVE` 把读取 p50 降到 0.061–0.116 ms；直连路径中中位最佳 |
| 直连 NFS 全优化：`PERSIST+FULL` + 组提交 + `EXCLUSIVE` + `journal_cache` | L1 + L2 + L3 | 425.3–1000.5（603.5） | ~7.5× | 相对组提交 + `EXCLUSIVE` 无稳定增量；依赖环境 |
| 本地热库 `WAL+NORMAL` + 250 ms 快照 sidecar（同步驱动） | L1 + L4 | 1,706.8–2,357.6（2,102.2） | ~26× | 把 NFS fsync 移出提交路径；RPO ≈ 250 ms + 单轮快照周期 |
| **`1+1+1` 全优化叠加：本地热库 `WAL+NORMAL` + 组提交（`windowMs=0`）+ `netvfs.so` + 250 ms 快照 sidecar** | **L1 + L2 + L3 + L4** | **2,332.2–2,765.9（2,518.2）** | **~31×** | **本仓库实测的最终累加组合**；约为仅本地热库的 1.2×；RPO ≈ 250 ms + 单轮快照周期 |
| 本地 `WAL+NORMAL` 无快照（RWO 参考） | L1 + 本地 | 1,496.3–3,525.9（3,418.6） | ~43× | 仅参考；没有 PVC 快照，不能直接当作 RWX 方案 |

`1+1+1` 跨节点运行中的快照 sidecar：5 库一轮均值 34.6–76.6 ms（中位 50.8 ms），最大 36.7–120.2 ms（中位 54.7 ms）。最坏单轮最大耗时把 Pod 丢失 RPO 上界推到约 250 ms + 120 ms ≈ 370 ms；中位上界约 250 + 55 ms ≈ 305 ms。仅本地热库同步场景的快照周期相近：均值 33.6–119.2 ms（中位 49.0），最大 36.0–120.4 ms（中位 51.5）。

## 增量发布（已实现，与快照基线分开）

当前增量路径在 PVC 上物化一份 `snapshot.db`，只把变更页写成 `DSDELTA1` patch（`patches/patch-*.dsp`，IEEE CRC-32；临时文件 + fsync + rename，页写入 `snapshot.db` 后 fsync，再原子推进 `state.json`）。该路径不做 compaction。

| 实现 | 位置 | 改变什么 | 已验证结果 |
|---|---|---|---|
| **TS `SnapshotApply`**（`SnapshotApplyDatabase`、`SnapshotApplySyncDatabase`、`openOpenClawSnapshotApplyDatabaseSync`） | 嵌入 L1/L2 驱动层，含 `PublisherWorkerHost` WAL 捕获/发布与 `LeaseHeartbeat` | 用页 patch 取代定时全量快照，仍保持单一属主门面 | 跨节点 k3s 48 轮：持久写入 7.33 MB vs 全量快照 309.51 MB（约少 42×），0 compaction，最终 3 文件 7.07 MB，冷恢复内部 28.48 ms；崩溃变体重放 1 个 pending patch（22 页）且 `integrity_check=ok`。7 场景同步门面：948.1 turns/s vs 原版 68.4（13.9×），历史读 p50 0.099 ms，state 冷恢复 23.25 ms；5 个 `snapshot.db` `integrity_check=ok`，725 会话 / 14,590 消息精确匹配 |
| **Rust 发布 sidecar**（`sidecar/`，`netvfs-sidecar 0.1.0`，形态 B） | 独立进程；应用继续用普通 SQLite 写本地 `/hot`，sidecar 独占 PVC `durableDir` 写权限 | 把租约/发布/恢复与应用生命周期解耦，允许应用使用多线程/多进程/多句柄 | 真实 OpenClaw 2026.10.9 on k3s（421,224,448 B agent 库）：seed 1,599 ms，发布 8 个 patch，restore 1,699 ms 且 SHA-256 一致；v0.2.5 发布二进制复跑：12 次提交 → 9 patch / 128 页，`seq=10`，正常关闭后 `snapshot.db` 与本地库逐字节一致（102,842 页 0 页不同），restore 1,024 ms，WS 探针 5/5；确定性 Node 24 正常关闭 WAL-unlink 测试：2 次提交 → 2 patch，`seq=2`，restore 返回 `seed/row1/row2` 且 `integrity_check=ok`；Pod 删除 e2e：普通 `preStop: ctl stop` 丢 23/24 条 shutdown 行，原生 sidecar 与带预算 drain fallback 均持久化 24/24（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.4）；2026-12-25 多 agent 运行：22 个库（含运行期动态创建的 subagent 库），五场景同步门禁（发布/捕获停滞 2 s 内 503、1 s 内恢复），4 个恢复样本 `integrity_check=ok`（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.5）；2026-12-26 真实镜像全新 Pod：空 durable 下自动发现并 seed 全局 `state/openclaw.sqlite` 及其余动态库共 8 个库，全新 `/hot` 自动恢复全部 8 个库，50/50 断言（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25） |

约束与成本：

- 每个 `durableDir` 只能有一个写者（租约 + fencing）。`replicas: 1` + `Recreate`；形态 B 应用不得挂载/写入 PVC，Kubernetes 应使用 K8s 1.29+ 原生 sidecar（最后终止）或有界 `ctl drain`（配 `--drain-timeout-ms` / `--drain-quiet-ms` / `--finish-timeout-ms`；普通容器仅 `preStop: ctl stop` 可能在应用优雅关闭写入前退出）；`ctl stop` 同步 flush 并释放租约；形态 A 用 `close()`。
- 形态 B 要求 SQLite checkpoint/截断或 unlink WAL 前 sidecar 已在运行；sidecar 停机期间被 checkpoint 移除的帧无法恢复。Unix 已实现正常关闭 `-wal` unlink 排空；其他平台每 tick 重开，可能漏帧。
- 恢复（以及形态 B 冷启动）会拷贝整份 `snapshot.db`，冷启动成本为 O(库大小)；面向大库的按需页 VFS（`shardvfs`）仍未实现。
- 嵌入式形态 A 仍假设所有数据库访问都经同一属主门面；真实 OpenClaw 会由多个 worker 线程/子进程同时打开 state 库，其嵌入式接入失败（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3）。未修改的 Gateway 应使用已验证的形态 B。
- HTTP 同步门禁（`--gate-listen` `/ready`、`ctl gate`/`--require-gate`）是主容器 readiness/Service 信号，用于反映尚未发布/发布停滞与 fence 状态，不阻塞应用进程内写入；`PASSIVE`/`RESTART` checkpoint 后在 WAL 尾部残留的 stale 帧通过帧 salt 检查忽略（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.5）。
- 未覆盖：断电、持续模型 provider turn（实验环境 HTTP 403，只有 user 与 custom 消息）、多用户并发会话、`openclaw.json` 等配置文件同步；全局 `state/openclaw.sqlite` 已由 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25 在真实镜像全新 Pod 中验证（含空 durable 自动 seed 与空 `/hot` 自动恢复），[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.5 已同步 `agents/` 下全部库（含 legacy 库）。

证据：[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 与 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22；[`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3；[`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)。

## 如何解读各层归因

- **适配层（L1）：策略与安全层，不是吞吐倍增器。** 仅 `PERSIST+FULL` 中位 51.1（约 0.64×，在主机波动范围内）；它消除 DELETE churn，并带来读/启动回退，由 L3 修复。加 `EXCLUSIVE` + `journal_cache` 后读取 p50 回到 0.061–0.097 ms，中位 102.2（约 1.3×）。
- **驱动组提交（L2）：直连 NFS 的主要收益。** 中位 465.2 turns/s（约 5.8×），组提交 + `EXCLUSIVE` 中位 687.1（约 8.6×）。它把多个并发提交合并为一次；同一跨节点 PVC 上单行 autocommit 诊断（3 次运行中位）：`DELETE+FULL` 675 txn/s（p50 1.42 ms）→ `PERSIST+FULL` 856 txn/s（1.15 ms）→ `PERSIST+FULL+EXCLUSIVE` 1,728 txn/s（0.57 ms）→ `PERSIST+NORMAL+EXCLUSIVE` 2,168 txn/s（0.45 ms）。组提交需要并发写者才有收益。
- **扩展（L3）：依赖环境。** `journal_cache` 对同步 PERSIST 路径有帮助并减少读取探测，但启用组提交后直连 NFS 全优化中位（603.5）低于组提交 + `EXCLUSIVE`（687.1）。在 `1+1+1` 本地热库组合中扩展虽已加载，但 WAL 下没有冷 rollback journal，测不出增益。启用前务必在目标 NFS 实现上测量。
- **本地热库拓扑（L4）：相对原版中位约 26×。** 它把 NFS fsync 移出提交关键路径。叠加 `windowMs=0` 的驱动组提交后，`1+1+1` 中位达到 2,518.2 turns/s（约 31×，约为仅本地热库的 1.2×）。代价是持久性契约变弱：已确认写入在发布下一份快照前只存在于 Pod 本地热库，Pod 丢失 RPO ≈ 250 ms + 单轮快照周期（中位约 305 ms；最坏观测上界约 370 ms）。
- **增量发布（L4 扩展）：用页 patch 与小 flush 窗口取代全量快照周期。** 48 轮负载下持久字节从 309.51 MB 降到 7.33 MB；代价是 sidecar/worker 生命周期、单写者租约与 O(库大小) 的恢复。它不提高本地提交路径的上限。
- **组合非线性。** 每层消除不同瓶颈。直连 NFS 启用组提交后，重复热 journal 探测不再主要限制吞吐，L3 可能增加开销而不再提升吞吐。使用本地热库后，NFS 延迟不再约束提交，组提交的边际收益缩小（约 1.2×），且默认 2 ms 窗口必须降到 0；扩展在 WAL 上没有收益。

## 按部署目标选择组合

| 需求 | 建议起点 | 预期结果 |
|---|---|---|
| 严格逐事务 NFS `FULL`，调用点只能同步写 | L1（`PERSIST+FULL`；每库单连接时加 `EXCLUSIVE` + L3） | 该跨节点 k3s PVC 上中位约 1.3×；修复 PERSIST 读/启动回退；持久性接近原版 |
| 严格 NFS `FULL`，单进程内有并发异步写者 | L1 + L2（`openOpenClawGroupCommitDatabase`，写入改走 `write()`） | 跨节点 k3s NFS PVC 中位约 5.8–8.6×；保持单写者纪律；在目标 NFS 上测运行波动 |
| 多连接、多主机或滚动 Pod 共享 RWX PVC | 原版单写者策略，或 L1 + 外部写入 fencing；SQLite 不支持多主机并发写 | 没有安全的多写者直连 NFS 模式；使用 `replicas=1`、`Recreate` 或租约/fencing |
| RWX PVC，Pod 有本地存储，追求最简拓扑 | L4 本地热库 + 250 ms 快照 sidecar（L1 本地策略） | 相对原版中位约 26×；RPO ≈ 250 ms + 快照周期（中位约 305 ms；最坏观测约 370 ms）；需测试快照恢复与陈旧快照处理 |
| 追求最高吞吐且接受快照式 RPO | L1 + L2（windowMs=0）+ L3 + L4 = `1+1+1` 全优化叠加 | 相对原版中位约 31×（2,518.2 turns/s）；RPO ≈ 250 ms + 单轮；需把写入改走 `write()` 并演练快照恢复 |
| 本地热库，追求更低持久字节 / 更低 RPO | L4 + 增量发布：TS `SnapshotApply`（嵌入式）或形态 B `netvfs-sidecar`（普通 SQLite 应用） | 48 轮持久写入 7.33 MB vs 全量快照 309.51 MB（约少 42×）；state 冷恢复 23–28 ms；同步门面 948.1 turns/s（原版 13.9×）；形态 B 已完成真实 OpenClaw e2e。RPO = 最后已发布 patch + 最多一个 flush 窗口（默认 100 ms）+ pending 重放；单写者租约；恢复仍拷贝整份快照；断电未测 |
| 真实 OpenClaw / 应用由多线程或多子进程打开 SQLite | 形态 B `netvfs-sidecar`（普通 SQLite 写本地 `/hot`）；嵌入式形态 A 需要进程级 handle broker（未实现） | 真实 OpenClaw 2026.10.9 Gateway 已端到端验证（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.2–§22.3）；多 agent 模式已验证 22 个库（含运行期动态创建的 subagent 库）与 HTTP 同步门禁（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.5）；全新 Pod 空 durable 下已自动发现/seed/恢复全局 `state/openclaw.sqlite` 与 `agents/` 动态库（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25）；sidecar 必须在 WAL checkpoint/unlink 前运行；Pod 终止需用原生 sidecar 或有界 drain（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.4） |
| 数据库大于本地热盘或冷启动预算 | C `shardvfs` 按需页 VFS（未实现）；当前 SnapshotApply 恢复拷贝整份快照（O(库大小)） | 本仓库尚无实现；请控制库在本地预算内或按恢复耗时预留预算 |
| RWO 块设备（Ceph RBD / Longhorn） | L1 + `WAL+FULL` 或 `WAL+NORMAL`，在目标块设备上压测 | 无 NFS 元数据开销；需单独验证 fsync/断电行为 |

## 复现

```bash
cd drivers/ts-sqlite
node bench/openclaw-e2e.ts \
  --nfs-dir /mnt/pvc --local-dir /tmp/local-hot \
  --netvfs-so ../../netvfs.so \
  --json /tmp/openclaw-e2e.json
```

E2E 脚本会生成全部 9 个场景；加载 `netvfs.so` 的场景需要 `--netvfs-so`。`1+1+1` 本地热库场景内部使用 `windowMs=0`。容器回环 NFS 数据见 `drivers/ts-sqlite/README.zh-CN.md` 与 `drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`；跨节点 k3s PVC 数据见 `drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json` 与 `docs/zh-CN/validation-report.md` §12。

增量发布复现：`node bench/openclaw-e2e.ts --only ported_snapshot_apply_sync ...`（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.3 与 §16）、`node bench/incremental-sync-stability.ts`、`cd sidecar && cargo test`；sidecar 的 `seed`/`run`/`restore`/`ctl` 与 Kubernetes 清单见 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md) 与 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3。
