# DeltaStream：本地热 SQLite 的增量组提交、定时增量同步与冷热虚拟分片

**简体中文** | [English](../deltastream.md)

本文记录 `drivers/ts-sqlite/src/deltastream/` 的实现、2026-12-22 的验证数据，以及面向 OpenClaw 大库/小本地存储场景的社区调研和可选优化项。目标是用**页级增量流**替代本地热库的**定时全量快照**，消除全量快照的写放大；同时用虚拟分片与统计表驱动预取，为后续把读写路径下推到 SQLite C 扩展留出接口。

> 状态（v0.2.5，2026-12-24）：下文 shard+delta 的 DeltaStream 运行时仍是已实测的 TS 参考实现。`netvfs.so` 已编译并包含 P0 页校验、故障注入与直方图，但 §6 的 C `shardvfs`/扩展内 WAL 捕获仍未实现。仓库当前已落地的生产增量路径是 SnapshotApply（`snapshot.db` + 页 patch；TS 驱动/门面 + 发布 worker）与形态 B 原生 Rust 发布 sidecar（`sidecar/`）；见 §10、[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 与 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22、`incremental-sync-pod-integration.md` §1.3。

## 1. 结论摘要

- **写放大（已实测）**：同一 OpenClaw 形态负载（`sessions` + `messages` + 2 个索引，基线库约 6.07 MB，5 轮、每轮 3 个组提交波次、15 次提交）下，旧“本地热库 + 每轮全量快照”向共享目录写入 **29,986,816 B**；DeltaStream 仅写入 **468,865 B**（5 个 delta 段 + 5 个 manifest + LATEST 更新），**下降 63.96×**。相对逻辑工作负载字节（194,396 B）的写放大从 **154.26× 降到 2.41×**。
- **增量组提交/页合并（已实测）**：每笔提交单独同步时 12 次事务产生 **443,286 B / 12 次上传**；组提交 + 定时窗口内合并为 **145,231 B / 3 次上传**，上传次数下降 **4×**、durable 字节下降 **3.05×**，同一窗口内 43 个 WAL 帧合并为 27 个页镜像（页合并 **1.59×**）。
- **主负载内的页合并**：固定策略场景 5 轮共捕获 194 个 WAL 帧（15 个提交），最终只上传 100 个页镜像，合并 **1.94×**。
- **压缩（实验性）**：128 KB 分片 zstd 压缩比 **10.62×**、解压 **0.23 ms/分片**；4 KB 单页 zstd 压缩比 **5.02×**、压缩/解压 **0.037 / 0.032 ms/页**（合成可压缩文本，真实数据比例会低）。
- **恢复与冷加载（参考模拟）**：全量恢复仍要读完整 DB（约 6.07 MB）；按需页读取 + 1 MB 有界缓存的访问轨迹只读取 **430 KB**（无预取）/ **455 KB**（热分片预取），命中率 **47.8% → 76.6%**。缓存小于 2 个分片（64 KB 缓存、128 KB 分片）时发生抖振，命中率仅 **10–12%**。
- **增量 compaction**：只重写受 delta 影响的分片。实测一次 compaction 上传 **9 / 47 个分片（1.09 MB）** 而非全库 6.07 MB；compaction 后冷恢复读取从 6.31 MB 降到 6.07 MB、耗时从 240.5 ms 降到 133.3 ms（本机 Windows 本地盘；文件数与 fsync 主导，绝对值仅作相对比较）。
- **下推到 SQLite 扩展（设计结论）**：读路径天然适合 C VFS（`shardvfs`）；写路径可由 C 扩展以 `sqlite3_wal_hook` + 后台 WAL 尾随线程（或包装本地 VFS 观察 `-wal` 写入）实现，业务侧继续使用原版 SQLite 驱动，只需加载扩展并可选地使用标准 URI 参数 `vfs=shardvfs`。C 扩展（`netvfs.so`）现已编译并提供 P0 页校验、故障注入与延迟直方图，但 `shardvfs` 与扩展内 WAL 捕获仍未实现；详见 §6 与 §8。仓库已落地的生产增量路径是 SnapshotApply（TS 驱动/门面）与原生 Rust 发布 sidecar（形态 B），改用物化 `snapshot.db` + 页 patch 而非分片/delta（见 §10）。

> 环境：Windows，12 vCPU，Node v24.22.2，SQLite 3.53.4。写字节数与块大小、操作系统无关；延迟数字来自本机文件系统（非 NFS 挂载），仅用于相对比较。原始数据：`drivers/ts-sqlite/bench/results/deltastream-bench.json`，复现：`node bench/deltastream-bench.ts --out bench/results/deltastream-bench.json`。

## 2. 架构与数据路径

实现位于 `drivers/ts-sqlite/src/deltastream/`：

| 文件 | 职责 |
|---|---|
| `types.ts` | 常量、默认策略、窗口指标与类型 |
| `wal.ts` | SQLite WAL 解析（校验和、提交边界、大事务不卡死）、`DSDELTA1` / `DSSHARD1` 二进制格式、CRC32 |
| `durable.ts` | 共享目录布局、原子写（临时文件 + fsync + rename + 目录 fsync）、租约/fencing、manifest、内容寻址分片、GC、catalog |
| `metrics.ts` | 4 张统计表（窗口/会话热/分片热/策略）+ 自适应策略控制器 |
| `prefetch.ts` | 基于统计表的冷热虚拟分片划分与启动预取计划 |
| `shard-store.ts` | 全量恢复、增量 compaction、`RemotePageStore`/`BoundedPageCache` 参考实现 |
| `delta-stream.ts` | `DeltaStreamDatabase` 运行时：WAL 捕获、组提交联动、定时上传、checkpoint、compaction、策略循环、VFS 辅助函数桥接 |

共享目录布局（NFS/PVC 上只出现已关闭并校验的不可变文件）：

```
LATEST                              原子指针（唯一提交点）
manifests/rev-<rev>-e<epoch>.json   不可变 manifest（分片引用 + delta 链）
shards/s-<sha256>.bin               内容寻址基础分片（默认 64×4 KiB = 256 KiB）
deltas/e<epoch>/d-<seq>.bin         页级增量段（DSDELTA1）
leases/claim-<epoch>                写者 epoch 认领
owner.json                          当前租约/fencing 所有者
heat.json / policy.json             跨 Pod 的热度与策略快照
```

- **写路径**：SQLite 只在容器本地热库上以 `WAL + synchronous=NORMAL` 运行，`wal_autocheckpoint=0`，由运行时控制 checkpoint。`GroupCommitDatabase` 把并发 `write()` 回调折叠进一个事务/一次提交；后台 tick/flush 读取本地 `-wal` 的新提交帧（校验和验证，仅消费完整提交前缀），按页号合并最新页镜像，编码为一个 `DSDELTA1` 段并发布新 manifest/LATEST。SQLite 自身永不在 NFS 上运行，避免 NFS 锁、silly-rename 和 mmap WAL 问题。
- **大事务保护**：WAL 捕获按提交边界结束；若单个事务超过 `max_delta_pages/max_delta_bytes`，仍会在其提交帧处整笔捕获，避免流卡死（本轮修复，见测试 `WAL capture consumes an oversized single transaction without stalling`）。
- **读路径**：
  - 小库/全量模式：恢复全部分片与 delta 链到新本地库；
  - 大库/分片模式：写 `<local>.dscatalog`，由 `shardvfs` C VFS 按需取页（索引/热分片启动预取 + 有界页缓存 + 冷页淘汰），当前仓库提供 TS 参考实现和 catalog 格式。
- **compaction**：delta 链达到 `compact_delta_count` 或 `compact_delta_bytes` 时，只重写被 delta 触及的分片；未变分片保持内容寻址引用，不上传。
- **GC**：保留最近 `retain_revisions` 个 manifest 及其引用文件；关闭时清理孤儿文件。
- **租约/fencing**：`owner.json` + `leases/claim-<epoch>`；manifest 发布前验证 token/epoch/过期时间，旧 epoch 写者发布会被拒绝（`ERR_FENCED`）。

**已落地的生产变体（SnapshotApply / Rust sidecar）：** `SnapshotApplyDatabase` / `SnapshotApplySyncDatabase`（`src/deltastream/snapshot-apply.ts`）与原生 Rust 发布 sidecar（`sidecar/`，形态 B）把 shard+delta 持久层换成 PVC 上物化的 `snapshot.db` + 最新页 patch（`DSDELTA1`），不做 compaction；应用仍写本地热库 WAL。下面的 DeltaStream 运行时（分片、manifest、compaction）仍是分片/按需读设计的实测 TS 参考。见[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 与 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22，以及 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3。

### 2.1 增量组提交与本地容量联动

`GroupCommitDatabase` 新增 `updateBatching({ windowMs, maxBatch })` 与 `exclusive(fn)`（排空业务写队列后执行同步维护回调，如“捕获 WAL → 上传 → `PRAGMA wal_checkpoint(TRUNCATE)` → 标记缓存干净”）。`DeltaStreamDatabase` 每个统计窗口读取计数行并交给 `recommendPolicy`：

| 本地压力/信号 | 策略动作 |
|---|---|
| 压力低（≤ low water）且有业务活动 | 增大 `group_commit_window_ms`、`group_commit_max_batch`、`delta_flush_interval_ms`、`max_delta_bytes/pages`；把更多并发写合并进更少事务、把更多提交合并进更少 delta |
| 压力高（≥ high water）或 WAL 滞后超限 | 缩小上述值；请求立即 flush/checkpoint/trim cache；压力 ≥95% 时背压，`write()` 在无法降到阈值内时返回 `ERR_LOCAL_STORAGE_LIMIT` |
| 空闲窗口 | 不改变策略（避免空闲时阈值无限膨胀） |
| 预取浪费 >50% | 缩小预取预算与分片上限；命中率低且浪费少时上调 |
| RSS 超限 | 缩小页缓存高水位并触发 trim |

实测自适应策略在低压力下按 1.25×/窗口增长（2→6.104 ms、64→195、100→305 ms、1 MiB→3.2 MiB），负载字节与固定策略几乎相同（470,144 B vs 468,865 B，+0.27%）；压力测试验证了高压力缩小批处理、checkpoint、背压与限额提高后恢复写入。

### 2.2 统计表驱动的冷热虚拟分片

四张本地 SQLite 表（`deltastream_metrics_window`、`deltastream_session_hotness`、`deltastream_shard_hotness`、`deltastream_policy`）与跨 Pod 的 `heat.json/policy.json`：

- 分片热度按 `reads×1.0 + writes×2.0 + accesses×0.1`、按 `cold_tier_after_ms` 半衰期衰减；回填过一次且被用到的分片加 10%，预取但未使用的分片减 20%；
- `buildVirtualShardPlan` 把物理分片划入虚拟 hot/cold tier（不搬数据），在 `prefetch_budget_bytes` 与 `prefetch_max_shards` 内生成启动预取列表，分片 0（SQLite 头/schema）始终优先且始终热；
- 分片写入 `catalog` 的 `hot <idx>` 与 `prefetch <idx>` 行，供 C VFS 使用准入/保留策略。

## 3. 优化项收益数据（2026-12-22）

### 3.1 旧全量快照 vs DeltaStream

负载：`sessions` 240 行 + `messages` 1400 行（2.6 KB 文本，基线库 6,070,272 B）+ 2 个二级索引；5 个同步窗口，每窗口 3 个波次 × 8 个并发 turn 写事务（每事务插入 3 条消息 + 更新会话行）。旧方案每窗口用只读连接 `VACUUM INTO` 全量快照到共享目录（等价于 250 ms 快照 sidecar 的一轮）。

| 指标 | 旧：本地热库 + 全量快照 | 新：DeltaStream 定时增量 |
|---|---:|---:|
| 共享目录写入字节 | 29,986,816 | **468,865** |
| 相对逻辑负载字节写放大 | 154.26× | **2.41×** |
| 每窗口写入字节 | 5,931,008 | **93,773** |
| 共享目录文件数（工作负载期间） | 5 | 10（5 delta + 5 manifest） |
| 元数据原子重写次数 | 5 | 15（每段：delta + manifest + LATEST） |
| 恢复读取 / 耗时（本机） | 6,066,176 B / 128.8 ms | 6,310,040 B / 240.5 ms |
| compaction 后恢复读取 / 耗时 | — | 6,071,964 B / 133.3 ms |

- **写字节下降 63.96×**；DeltaStream 额外产生约 58.7 KB manifest/LATEST 元数据（占其写入量 12.5%），元数据操作次数是旧方案的 3 倍/窗口。后续可选优化：降低 manifest 频率、压缩 manifest（shard 列表较长时）、或把 LATEST 指针合并进 manifest 目录的原子目录改名；这些未在本次实现。
- **恢复耗时**：本机 Windows 上从 47 个分片文件重建并逐片 SHA-256/CRC 校验，比复制单个快照文件慢（240.5 ms vs 128.8 ms）；compaction 后降到 133.3 ms。该结果支持“大库不做全量恢复，走分片按需读取/后台水合”的方向；分片数量、校验开销和本地文件系统元数据性能是主要因素，NFS 上应按字节数而非本机延迟外推。
- **compaction 成本/收益**：工作负载结束时 delta 链 410,180 B；compaction 重写 9/47 个分片、上传 1,089,860 B，恢复读取减少 410 KB，耗时 240.5→133.3 ms。对 6 MB 库，一次工作负载的 delta 链远小于一个全量快照；compaction 应等链积累到阈值再做（默认 32 段或 8 MiB）。

### 3.2 组提交 + 定时合并 vs 逐提交上传

3 轮 × 2 波次 × 2 并发事务（共 12 个事务）对比（同一 schema、同一基线）：

| 指标 | 逐提交：`windowMs=0, maxBatch=1`，每事务 flush | 组提交 + 定时窗口：5 ms / 64，每轮 flush |
|---|---:|---:|
| delta 上传次数 | 12 | **3（−4×）** |
| delta 字节 | 291,532 | **110,808** |
| 共享目录总写入 | 443,286 | **145,231（−3.05×）** |
| WAL 帧 / 上传页 | 71 / 71 | 43 / **27（页合并 1.59×）** |
| 元数据原子重写 | 36 | **9** |

主负载（5 轮）中，捕获 194 帧 → 100 页，合并 1.94×；组提交把每波 8 个并发事务折成约 1 个批次（avg batch 7.56，15 个参数化写 + 基线事务等共 16 批）。

### 3.3 冷加载 / 小本地缓存参考实验

在 6.07 MB、47 个 128 KB 分片的只读参考存储上模拟 201 次页访问（页 1 + 70% 热点分片 0/1 + 20% 温分片 2–5 + 10% 冷历史分片），使用页级 `pread` 与有界 LRU 缓存（非编译后的 C VFS）：

| 本地缓存 | 策略 | 远程读取字节 | 命中率 | 淘汰页 | 估算远程读耗时* |
|---:|---|---:|---:|---:|---:|
| 全量恢复 | 读完整 DB | 6,070,272 | — | — | — |
| 64 KB | 无预取 | 737,280 | 10.4% | 164 | 59.4 ms |
| 64 KB | 预取分片 0 | 856,064 | 11.9% | 193 | 69.0 ms |
| 256 KB | 无预取 | 524,288 | 36.3% | 64 | 42.2 ms |
| 256 KB | 预取分片 0 | 561,152 | 47.8% | 73 | 45.2 ms |
| 1 MB | 无预取 | 430,080 | 47.8% | 0 | 34.7 ms |
| 1 MB | 预取热点 2 分片（256 KB） | 454,656 | **76.6%** | 0 | 36.6 ms |

\* 按 0.33 ms/4 KB 远程页读取估算（取自 `nfs_raw.json` 的 pwrite+fsync p50，仅作数量级参考）。

- **体积收益**：按需读取只需 0.43–0.86 MB，而全量恢复 6.07 MB（约 7–14× 字节减少）；要避免把整库装进本地。
- **缓存粒度**：64 KB 缓存小于 2 个分片（128 KB）时严重抖振，预取还会把仅有的缓存冲掉；建议缓存 ≥ 2×分片大小，预取预算 ≤ 缓存/2。
- **预取权衡**：1 MB 缓存下预取把命中率从 47.8% 提到 76.6%，但因整分片预取包含 6 个从未访问的页，总读取字节略增（430→455 KB，+5.7%）。预取主要收益是降低同步 miss 延迟/首屏抖动，不是减少总字节；策略需按 `preload_wasted` 缩容。

### 3.4 压缩实验（合成文本负载，仅供路线验证）

| 方式 | 压缩后 | 比例 | 压缩耗时 | 解压耗时 |
|---|---:|---:|---:|---:|
| gzip 全库 | 671,862 B | 9.03× | 92.6 ms | 10.0 ms |
| zstd 全库 | 101,535 B | 59.8× | 4.95 ms | 5.96 ms |
| brotli 全库 | 54,706 B | 111.0× | 1,390 ms | — |
| zstd 单分片（128 KB） | — | 10.62× | — | 0.23 ms |
| zstd 单页（4 KB）平均 | 815 B | 5.02× | 0.037 ms | 0.032 ms |

该负载由 24 个重复文本模板生成，压缩比明显高于真实 OpenClaw 数据；可迁移的结论是：**zstd 在速度与压缩比上全面优于 gzip/brotli**，且“按页/块独立压缩 + 索引”能让冷分片传输变小又保留随机页访问能力（zstd seekable format），代价是需要解码索引、CPU 与额外格式字段。

## 4. 社区/新方案调研：可作为可选策略的选项

> 关注前提：SQLite（可保持原版驱动）、单写者、共享 PVC/NFS、容器本地存储上限小、希望按需加载/低冷启动、业务数据持续增长。以下按“适配度”排序；“未验证/外部”表示本轮未在仓库实现。

| 选项 | 代表来源 | 可解决的问题 | 适配性/成本 | 建议状态 |
|---|---|---|---|---|
| **A. 页索引按需 VFS（Page-indexed VFS）** | Litestream 0.5 VFS/LTX 读副本（2025-10；LTX 页索引、按页取对象存储、缓存）；turbolite（Rust SQLite VFS，S3 上页级读取+压缩/加密） | 大库冷启动不再下载全库；小本地缓存下服务查询 | 高：与 `shardvfs` 设计一致；需 C VFS + 分页/索引 + 缓存；每页远程 RTT 是主要成本，需预取/缓存 | 设计已完成，TS 参考已验证（§3.3）；C `shardvfs` 仍未实现（当前 `netvfs.so` 只有 P0 页校验/故障注入/直方图） |
| **B. 可写 VFS + 本地写缓冲 + 后台水合** | Litestream Writable VFS（Fly.io 2026-02，Sprites/JuiceFS 场景）：写缓冲 ~1 s 同步到对象存储；后台把整库水合到本地文件，同时远程服务查询并切换 | 冷启动即读写可用；本地有空间时逐步变热 | 高：与我们“本地热库 + 增量流 + 预取”同构；单写者假设一致；其 ~1 s 同步弱于我们 100 ms 可配窗口；需治理水合文件占满本地盘 | 可选策略：`background hydration`（未实现） |
| **C. 官方 `sqlite3_rsync` 增量同步** | SQLite 3.47+ 官方工具（2025 文档可用，SSH 上页哈希交换、只传变化页，活跃库保持一致） | 迁移/重建/备份追赶时避免全量拷贝，可作 base 初始化或第二路冷备 | 中：适合批量/离线/迁移，不是低延迟按页缓存；要求 WAL/页大小兼容；依赖外部工具 | 可选：迁移/seed 策略（未集成） |
| **D. 冷分片压缩（zstd seekable/按页帧）** | zstd seekable format；SQLite zstd 压缩实验（2026-02） | 冷数据体积/传输减少，保留随机页访问 | 中高：只放冷层；需块索引；CPU 换带宽；合成负载测得 5–10× | 可选策略：catalog/policy 增加压缩标志（未实现） |
| **E. 分块懒加载思路：eStargz landmarks / Nydus chunk+dedup / EROFS fscache** | stargz-snapshotter eStargz 文档（landmark + 文件级预取）；Nydus（按 chunk 按需、跨镜像 chunk 去重、EROFS+fscache）；OCI seekability 对比（2026-02） | 启动只取关键块，按访问取剩余块；内容去重 | 中：不直接套 SQLite，但“manifest + 关键块预取 + 内容寻址去重”已被我们采用；还可引入**块级分片**（<1 分片）降低单页读放大 | 借鉴设计；块级分片未实现 |
| **F. 应用/文件系统层本地缓存（JuiceFS cache、EROFS fscache、本地页缓存）** | JuiceFS CSI cache 文档（cache-dir/size/prefetch）；Nydus/EROFS fscache | 本地 NVMe/内存缓存热数据，减少远端读 | 中：若 PVC 本身是 JuiceFS 可直接配置本地 cache；但节点级缓存大小难按容器硬约束，且本地缓存失败/污染影响读 | 可选：部署层对 JuiceFS 参数优化；应用内保留小而有界的 VFS 缓存 |
| **G. 自适应策略/统计表（已实现）** | 本仓库 `metrics.ts` / `heat.json` | 按压力调节组提交与 delta 窗口；按读热/写热/预取浪费调预取 | 高：无外部依赖；实测策略生效且空闲稳定 | 已启用；可调默认阈值 |
| **H. SQLite WAL2 / BEGIN CONCURRENT 分支** | sqlite.org 分支（非主线）：两个 WAL、并发写/低 checkpoint 停顿 | 降低 checkpoint 抖动/提高并发写 | 低：需替换 SQLite 引擎/自定义编译，违背“原版驱动/原版 SQLite”前提；不能替代跨节点持久化 | 观察；仅当可自编译 SQLite 时评估 |
| **I. 替代引擎路线：Turso/libSQL embedded replica、dqlite、DuckDB httpfs** | libSQL 嵌入式副本；dqlite 内存 VFS+Raft；DuckDB HTTPFS/S3 远程读 | 复制/一致性强或分析吞吐 | 低：新驱动/新引擎或架构，不满足“不换驱动”；DuckDB 更适合列式分析旁路 | 不采用；作为设计参考 |
| **J. 每库/每会话独立数据库 + 元数据小库** | Fly Sprites（每租户独立 SQLite，block map 小库 + NVMe 读缓存）；本仓库旧研究 | 把“大库冷启动”变为多小库按需打开 | 中：需改数据模型/路由；对小库集合可配合 A/B 使用 | 可选：业务层改造时评估 |

自 v0.2.2–v0.2.5 起，仓库已落地的增量同步路径是 SnapshotApply（TS 驱动/门面 + 发布 worker）与原生 Rust sidecar（`sidecar/`），使用 `snapshot.db` + 页 patch 而非分片/manifest；见 §10。上表选项仍是按需分片读、后台水合与压缩方向的候选工作。

**来源（外部链接）**

- Litestream Writable VFS（Fly.io，2026-02-04）：https://fly.io/blog/litestream-writable-vfs —— 页索引、按需读 S3、本地写缓冲、后台水合、单写者假设。
- Litestream 0.5 LTX 与 VFS 读副本讨论：https://news.ycombinator.com/item?id=45581761
- `sqlite3_rsync`（SQLite 官方，3.47+）：https://www.sqlite.org/rsync.html
- turbolite（SQLite VFS over S3，页级压缩/加密）：https://github.com/russellromney/turbolite
- zstd seekable format 与 SQLite 压缩实践：https://github.com/facebook/zstd/blob/dev/contrib/seekable_format/zstd_seekable_compression_format.md 、https://anyimossi.dev/journal/sqlite-250gb-zstd-compression/
- eStargz 预取/eStargz 文档：https://github.com/containerd/stargz-snapshotter/blob/main/docs/estargz.md
- Nydus snapshotter（按需加载/chunk 去重/EROFS+fscache）：https://github.com/containerd/nydus-snapshotter
- JuiceFS CSI 本地缓存文档：https://juicefs.com/docs/csi/guide/cache/
- 懒加载缓存边界/失败语义（2026-11）：https://arxiv.org/html/2611.11739v1
- SQLite WAL2 分支文档（非主线）：https://sqlite.org/cgi/src/doc/wal2/doc/wal2.md

## 5. 面向 OpenClaw 负载的可选策略建议

1. **默认（已实现并验证）**：本地热库 WAL + 组提交 + SnapshotApply 页 patch 到 PVC `snapshot.db`，默认 100 ms flush（TS 驱动 + 发布 worker；普通 SQLite 应用用形态 B 原生 Rust sidecar）。48 轮持久写入 7.33 MB vs 每轮全量快照 309.51 MB、shard+delta golden 10.58 MB；崩溃重放 1 个 pending patch；同步门面 948.1 turns/s vs 原版 68.4。下文 shard+delta 的 DeltaStream 方案实测写放大 2.41×（相对全量快照字节少 63.96×），配阈值 compaction 与全量恢复，作为分片设计参考。
2. **大库/本地存储受限**：启用分片模式 `shardvfs`（仍未实现；当前 `netvfs.so` 只有 P0 页校验/故障注入/直方图），本地缓存上限建议 `≥ 2×分片大小`、`≤ local_storage_limit × 0.5`；启动预取预算 `≤ 缓存 / 2`，只预取 hot tier；读路径按需取页 + 冷扫描拒绝/二次命中准入；热分片保留、dirty 页不淘汰；冷淘汰后重取走 PVC（NFS 读比同步写便宜）。
3. **冷数据成本敏感**：对冷分片启用 zstd 分块压缩（未实现；按 16–64 页/块建索引，或 zstd seekable frames），热库和当前 delta 不压缩；定期测量 CPU/延迟与传输收益，合成负载 5–10× 仅作上限估计。
4. **启动优先/有本地空间**：可选后台水合（未实现；Litestream Writable VFS 思路）：先按需服务查询，后台按热度顺序把整库/热分片拉到本地，完成后切换读取源；必须纳入本地容量预算和失败不阻塞读的语义。
5. **迁移/灾备**：用 `sqlite3_rsync` 做初次 base 追赶或第二路冷备，再切增量流；不要用它替代在线页缓存。已实现的 sidecar 也提供 `seed` 与 `restore` 用于初始播种与冷恢复。
6. **参数调优**：分片大小（64 KB / 256 KB）是“冷读放大 vs 分片/metadata 开销”的核心旋钮；本轮实验建议默认 256 KB（64 页）用于大库批量，小本地缓存可降到 64–128 KB 以降低单次冷读放大。当前 delta 链默认 32 段/8 MiB 触发 compaction。

## 6. 把增量流下推到 SQLite 扩展（避免更换驱动）

**结论：可以。** 读路径和写路径都能放进 loadable SQLite 扩展，业务继续使用原版 SQLite 驱动（Python `sqlite3`、Rust `rusqlite`、Go、Node `node:sqlite` 等），不需要引入新的 DB API/驱动层；差异仅在连接初始化时加载扩展，以及分片读模式使用标准 SQLite URI `vfs=shardvfs`。

### 6.1 读路径：`shardvfs` C VFS（设计）

- 注册名为 `shardvfs` 的 VFS（包装平台 `unix` VFS，链接 `-Wl,-z,nodelete` 防止关闭 bootstrap 连接后卸载）；SQLite 打开 `file:<local.db>?vfs=shardvfs` 时，`xOpen` 检测同路径 `.dscatalog`。
- `xRead/xWrite/xTruncate/xFileSize/xSync` 请求透明转发到平台 VFS 或远端分片/增量层：主库文件逻辑上仍是完整 DB，缺失页按“最新 delta → 旧 delta → base shard”顺序读取，写入进入有界本地缓存（dirty 页不可淘汰，clean 页用 `fallocate(PUNCH_HOLE|KEEP_SIZE)` 回收），`xFetch` 返回空指针避免把稀疏缓存文件 mmap 进进程。
- 启动时按 catalog 的 `prefetch`/`hot` 行做预算内预取；SQL 函数 `dsvfs_stats()`、`dsvfs_heat()`、`dsvfs_trim()`、`dsvfs_set_cache_limit()`、`dsvfs_mark_clean()` 暴露观测和控制。
- 冷扫描/一次性访问用 ghost 表二次命中才准入，热分片优先保留；对远程读失败要按“读失败返回错误但不破坏本地已提交页”的语义处理（参考懒加载容器缓存的失败教训：缓存失败不得变成业务读失败或无限占用节点盘）。
- 兼容性：使用 SQLite VFS abstraction version 3 的公开 ABI；只依赖 `sqlite3_vfs`/`sqlite3_io_methods` 结构，扩展加载后任何标准 SQLite 连接可通过 URI 选择它。

### 6.2 写路径：扩展内捕获 + 发布

两条可行路径：

1. **扩展 + WAL 尾随线程（推荐先做）**：扩展在业务连接加载时拿到主库路径，注册 `sqlite3_wal_hook`；后台 pthread 用与 `wal.ts` 相同的 WAL 解析逻辑（salt/offset/checksum、提交边界、页镜像合并）读取本地 `-wal`，按策略把页镜像编码为 `DSDELTA1` 并在本地暂存，随后原子发布 delta + manifest + LATEST 到共享目录；租约/fencing、GC、compaction 可复用现有文件协议。`sqlite3_wal_hook` 让线程在提交后立即醒来，免去轮询延迟；同时仍需保留周期性定时器以处理 WAL 重置/补扫。
2. **包装本地 VFS 观察 `-wal` 的 `xWrite/xSync`**：把业务 SQLite 连接包在 `unix` 之上，在写入 `-wal` 时直接拷贝页帧到内存/共享内存环，省去再读 WAL；提交边界可通过 WAL 提交帧（`dbSize>0`）或扩展的 `sqlite3_wal_hook` 判定。实现复杂度和与 SQLite WAL 内部锁的耦合更高，但捕获延迟最低。
3. **混合架构**：C 扩展只做本地捕获 + 暂存 + 读 VFS；发布/租约/compaction/策略由同 Pod sidecar（或可选的 SQL 调用控制面）完成。对本仓库现有 TS 代码迁移成本最低，也保留“不修改业务驱动”的优势。

### 6.3 不换驱动的使用方式

- 本地热库捕获（仅需增量流）：业务连接加载一次扩展（如 Python `conn.load_extension("/opt/sqlite-netvfs/dsvfs.so")`，或构建时 `sqlite3_auto_extension` 自动注册）；业务 SQL/驱动 API 不变。
- 分片按需读：先用一个 `:memory:` bootstrap 连接加载扩展注册 VFS（保持 `-z nodelete`），或用 `sqlite3_auto_extension`；业务连接使用标准 URI `file:/local/hot.db?vfs=shardvfs`。`node:sqlite` 需 `allowExtension: true`，并可像现有 `SqliteDriver` 一样传入 URI 路径。
- 配置和观测通过 SQL 函数/扩展参数（或环境变量）完成，不要求应用改调用 `DeltaStreamDatabase`。现有 TS 运行时保留为参考实现、非扩展环境回退方案和测试/基准工具。

### 6.4 风险与待验证

- 线程生命周期/进程退出：扩展线程需在连接关闭/进程退出时安全 join；进程被 `kill -9` 时未发布 delta 丢失但本地 WAL 仍在（同卷重启可用持久化 WAL 游标补传；新 Pod 只能以 durable 最新 manifest 为准，RPO 为 flush 窗口）。
- 单写者：仍假设每库单写者；跨进程/多连接需要文件锁/租约选出捕获者，读者只读；不能把 SQLite 直接放到 NFS 上多写。
- 构建与 ABI：针对 SQLite 3.x 头文件编译，VFS/IO 方法结构随版本向后兼容；不同平台（glibc/musl）需分别构建；`xShm*` 方法必须完整转发给基础 VFS。
- `netvfs.so` 已编译并验证 P0 页校验、故障注入与直方图，但 `shardvfs.c`、Makefile 目标与端到端测试仍需后续完成。文档中的分片/delta 读路径数据来自 TS 参考实现；当前生产增量同步请使用 SnapshotApply（TS 驱动/门面）或形态 B Rust sidecar（§10），TS 分片运行时或全量恢复保留为参考。

- Snapshot-apply 补充（PVC 物化快照）：页增量直接应用到 `snapshot.db`，配幂等 patch-ahead 日志，**无 compaction/merge 重写**。48 轮：工作负载持久写入 7.33 MB（3.663 MB journal + 3.658 MB apply），compaction 0 次，最终目录 7.07 MB / 3 文件；冷启动内部 28.48 ms / 进程总耗时 166.61 ms；崩溃恢复重放 1 个未应用 patch（22 页）后 `integrity_check=ok` 且 3704 条消息完整。见[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.1。
- 可复用驱动策略（2026-12-23）：`src/deltastream/snapshot-apply.ts` 的 `SnapshotApplyDatabase` / `openSnapshotApplyDatabase()` 实现同一协议，带租约 fencing、幂等重放、本地预算/背压与驱动内 `runtime_ops` 统计表（`src/deltastream/runtime-ops.ts`）。OpenClaw 形态端到端：持久写入 7.76 MB（6.24×）、52 个 patch / 946 页 / 1476 帧、compaction 0、冷恢复内部 33.00 ms（崩溃变体重放 1 个 pending patch / 10 页后 45.79 ms），`integrity_check=ok` 且 3704/3707 条消息完整。runtime ops 归因：冷启动 `metadata_rpc` 54%（租约）+ `nfs_read` 34%（拷贝）+ `verify_cpu` 9.6%；最近会话查询 `temp_sort`、最近 50 条消息 `sql_table_lookup`；patch 应用 `nfs_write` 69.4% + 元数据 RPC 24.8%。见[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.2。

## 7. 测试与复现

- 单元/集成：`cd drivers/ts-sqlite && node --test test/deltastream.test.ts`（覆盖二进制格式、WAL 解析/撕裂尾/超大事务、全量恢复、组提交批处理与跨提交页合并、压缩/GC/租约 fencing/损坏检测、checkpoint、compaction 复用、虚拟分片计划、参考页缓存、策略联动与本地背压）。
- 基准：`cd drivers/ts-sqlite && node bench/deltastream-bench.ts --out bench/results/deltastream-bench.json`（约 31 s；场景：旧全量快照、DeltaStream 固定/自适应策略、逐提交 vs 组提交合并、冷缓存参考、压缩）。
- 跨节点 NFS E2E：`cd drivers/ts-sqlite && node bench/deltastream-nfs-e2e.ts all --root /pvc/dsvfs-lab --local-root /hot/dsvfs-lab --rounds 48 --delta-flush-ms 100 --compact-deltas 16 --local-limit-mb 10 --out /pvc/dsvfs-lab/results/result.json`（`npm run bench:nfs-e2e`）。
- 原始结果：`drivers/ts-sqlite/bench/results/deltastream-bench.json`、`drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`。

## 8. 限制

- 基准写字节/文件数由确定性负载统计（与文件系统无关），但吞吐/恢复时间来自 Windows 本机盘（非 NFS）；不能把本机恢复毫秒数当作 NFS 指标。
- 冷缓存实验是 TS 页级参考模拟，不是编译后的 `shardvfs` C VFS；访问轨迹和压缩文本均为合成负载，绝对值不可直接外推到生产。
- 尚未实现：C `shardvfs`/扩展内 WAL 捕获、后台水合、冷分片压缩、块级分片、`sqlite3_rsync` 集成、跨 Pod 多写者（设计假设单写者）。后续已实现：`netvfs.so` P0 页校验/故障注入/直方图、SnapshotApply（TS 驱动/门面 + 发布 worker）与原生 Rust 发布 sidecar 形态 B（§10）。
- 数据持久性边界：异步发布（DeltaStream delta、SnapshotApply/sidecar 页 patch）在进程崩溃时最多丢失未 flush 窗口（默认 100 ms，可由策略调整；已写入 durable 的 pending patch 会重放）；本地 SQLite 已提交数据在 `WAL+NORMAL` 下的断电行为未做硬件验证；形态 B 要求 SQLite checkpoint/unlink WAL 前 sidecar 存活。仍应按 `docs/data-guarantees.md` 的边界评估。

## 9. 跨节点 k3s NFS golden case（2026-12-23）

在 Ubuntu/CentOS k3s 集群验证：PV 从 `10.254.254.105` 通过 NFSv4.2 挂载到固定在 worker `10.254.254.103` 的 Pod（`/pvc` 为 NFS，`/hot` 为 emptyDir）。验证脚本：`node bench/deltastream-nfs-e2e.ts all ...`；原始 JSON：`bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`；清单：`examples/k8s/deltastream-golden-lab.yaml`；完整表格与原始 SQLite 操作延迟见 `docs/zh-CN/validation-snapshot-apply.md` §15。

- Golden 配置：本地热库 WAL+NORMAL，组提交 5 ms / maxBatch 64，定时 delta flush 100 ms，max_delta_pages 256，compact_delta_count 16，本地预算 10 MiB + 自适应批处理，读路径立即执行。
- 48 轮（OpenClaw sessions/messages，768 turn，1.244 MB 逻辑负载）：持久写入 **10.58 MB**，全量快照 309.51 MB（约 29× 更少）；写放大 8.50× vs 248.8×；写阶段 8.14 ms；历史读取 p50 **0.058 / 0.096 ms**；冷启动内部 80.14 ms（读 7.61 MB），进程总耗时 259.72 ms。
- 同负载 8 轮对比：逐提交 128 次上传 / 3.272 MB / 写阶段 285 ms；组提交 + 定时窗口 8 次上传 / 0.537 MB / 11.4 ms（上传次数 16×、delta 字节 6.1×）。
- 读路径修复：`GroupCommitDatabase.read()` 在无排队写时立即执行，不再等待写批处理窗口或开启写事务；历史读取 p50 从 ~5.3 ms 降到 0.06–0.11 ms（回归测试见 `test/driver.test.ts`）。
- compaction 阈值 16：链保持 1 delta / 冷读 7.05 MB / 66.94 ms；不压缩为 58 delta / 10.14 MB / 144.89 ms，代价约 +5.3 MB compaction 写入。
- 冷启动注意：7 MB 时 DeltaStream 全量恢复比单快照拷贝慢约 3.4×（66.94 vs 19.41 ms）；小库适合快照，大库/长期运行需要按 §6 设计的按需页/分片索引 VFS（`shardvfs`）。运行时 ops 统计表与索引层方案见 `docs/runtime-ops-and-index-layer.md`。
- 驱动策略 + runtime ops 端到端（`snapshot_apply_driver_openclaw` / `_crash`）：`SnapshotApplyDatabase` 持久写入 7.76–7.84 MB（6.24–6.30×），compaction 0，冷恢复内部 33.0 ms；崩溃恢复重放 1 个 pending patch（10 页）后 `integrity_check=ok`。runtime ops 表把冷启动归因到租约元数据 RPC（6–28 ms）+ 快照拷贝（22–28 ms）+ `quick_check`（~6 ms），历史查询归因到 `temp_sort`（最近会话）与 `sql_table_lookup`（最近 50 条消息），patch 应用归因到 NFS 写入（69%）+ 元数据 RPC（25%）。见[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.2。
- OpenClaw 同步门面（`SnapshotApplySyncDatabase` / `openOpenClawSnapshotApplyDatabaseSync`）：OpenClaw 用同步 `DatabaseSync`（`prepare/exec`）调用 `node:sqlite`，而非异步 `write(tx => ...)`。同步门面包 `SqliteDriver`，构造时从 durable 冷恢复，代理 `prepare().run/get/all/iterate` 自动归类语义操作与查询计划，并由共享 `PublisherWorkerHost` 在 worker 线程捕获 WAL 与发布 patch（见[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2）。同一跨节点 k3s 运行（`ported_snapshot_apply_sync`，5 库、800 会话 × 20 消息、120 turn、15 次删除）：948.1 turns/s（p50 0.133 ms，原版 68.4 的 13.9×），历史读取 p50 0.099 ms，state 冷恢复 23.25 ms（拷贝 2.01 MB 15.72 ms + `quick_check` 4.88 ms + 租约 3.59 ms），state 持久层 4 个 patch / 205 KB journal + 205 KB apply，compaction 0，5 个 `snapshot.db` 全部 `integrity_check=ok` 且 725 会话 / 14,590 消息精确匹配。runtime ops：冷启动 `nfs_read` 60.5% + `metadata_rpc` 18.9% + `verify_cpu` 18.8%；`patch_apply` `nfs_write` 50.7% + `local_io` 34.1%；warm 历史读取 `sql_table_lookup` 86–100%（均在 0.05 ms 内，本地热库）。见[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.3。
- NFSv3 PVC（`vers=3,local_lock=none`，清单 `examples/k8s/nfsv3-golden-lab.yaml`）：同一 SnapshotApply 设计保持零 compaction、每库 4 个 patch。OpenClaw 形态：597.7 turns/s（v3 原版 28.8 的 20.8×、v3 组提交 113.0 的 5.3×），历史 p50 0.105 ms，state 冷恢复 28.50 ms；48 轮内联 Snapshot-apply 总写入 12.61 MB（全量快照 315.41 MB 的约 1/25），冷恢复 40.34 ms（delta golden 509.39 ms 的 1/12.6），driver 48.41 ms，崩溃重放 59.97–78.60 ms（1 patch / 10–22 页）。挂载把 POSIX 锁交给服务端 NLM；同节点双进程 `BEGIN IMMEDIATE` 竞争返回 `database is locked`，`ss -tn` 可见 nlockmgr 连接。本实验 v3 吞吐为 v4.2 的 63%（597.7 vs 948.1）；可选协议时优先 v4.2，生产 NAS 上需跨节点复验 NLM。原始数据：`bench/results/openclaw-e2e-k3s-nfsv3-pvc.json`、`openclaw-deltastream-k3s-nfsv3-pvc.json`；[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §16。
- 轻量可选 metrics（`src/sqlite-metrics.ts`）：默认关闭的内存级计数器 + 对数桶直方图 + 有界 recent 环形缓冲，覆盖 `cold_start`、`query`、`write`、`commit`、`maintenance`；在 SnapshotApply/OpenClaw 工厂传 `metrics` 开启，`metricsSnapshot()` 读取。k3s 实测：`metrics: true` 约 +0.2–1.1 us/语句（事务内插入 +0.24–0.45 us，因基线约 2.6 us 而相对 +13.9–17.3%），`recentLimit: 0` 更低。原始数据：`bench/results/metrics-overhead-k3s-nfsv4.json` / `-nfsv3.json`；[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §17。

## 10. 实现状态：SnapshotApply 与原生 Rust sidecar（v0.2.2–v0.2.5）

- DeltaStream（分片 + manifest + compaction）仍是已实测的 TS 参考实现；仓库当前的生产增量同步使用 SnapshotApply：本地热库 `WAL+NORMAL`，WAL 捕获 → 页 patch（`DSDELTA1`）→ PVC 上物化 `snapshot.db` + `state.json`，pending patch 幂等重放，无 compaction。两种实现共享同一磁盘协议：
  - TS `SnapshotApplyDatabase` / `SnapshotApplySyncDatabase` / `openOpenClawSnapshotApplyDatabaseSync`，使用 `PublisherWorkerHost`（worker 线程 WAL 捕获/发布）与 `LeaseHeartbeat`。
  - 原生 Rust `netvfs-sidecar 0.1.0`（`sidecar/`，MSRV 1.71，v0.2.5 发布资产）形态 B：应用继续用普通 SQLite 写本地热库；sidecar 独占租约、tail `<db>-wal`、发布 patch、Unix 正常关闭时排空已 unlink 的 `-wal`，并提供 `seed`/`run`/`restore`/`ctl`。
- 跨节点 k3s NFSv4.2 实测（[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16、[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22）：48 轮 SnapshotApply 持久写入 7.33 MB vs 全量快照 309.51 MB（约少 42×），0 compaction，最终 3 文件 7.07 MB，冷恢复内部 28.48 ms，崩溃重放 1 个 pending patch（22 页）且 `integrity_check=ok`（§15.1）；同步门面 948.1 turns/s vs 原版 68.4（13.9×），state 冷恢复 23.25 ms，5 个快照 `integrity_check=ok` 且 725 会话 / 14,590 消息精确匹配（§15.3）；NFSv3 597.7 turns/s、48 轮 12.61 MB（§16）。形态 B 真实 OpenClaw 2026.10.9 on k3s（421,224,448 B agent 库）：seed 1,599 ms，8 patch、restore 1,699 ms（§22.2）；v0.2.5 发布二进制复跑：12 次提交 → 9 patch / 128 页，`seq=10`，正常关闭后 `snapshot.db` 与本地库逐字节一致（102,842 页 0 页不同），restore 1,024 ms；确定性 Node 24 WAL-unlink 测试：2 次提交 → 2 patch，`seq=2`，restore 返回 `seed/row1/row2` 且 `integrity_check=ok`（§22.3）。
- 限制：早期单 agent sidecar e2e 只覆盖一个 agent 库（全局 state 库与 `agents/` 动态库已在全新 Pod 运行中补齐并验证，[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25）；实验环境无模型 provider 凭据（HTTP 403，只有 user/custom 消息）；未测断电与持续并发 turn；真实 OpenClaw 的嵌入式形态 A 多句柄接入失败（§18.3）；恢复拷贝整份快照（O(库大小)），大库后续仍需 `shardvfs`。见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 与 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)。
