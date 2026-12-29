# 扩展能力选型：把社区能力吸收进 `netvfs.so`

[English](../extension-capabilities.md) | **简体中文**

`src/netvfs.c` 目前提供 unix VFS 包装、操作计数、固定延迟注入、实验性 `group=1`（同进程 `syncfs` 合并 `xSync`）、`journal_cache=1`（冷 rollback journal 缓存），以及 `netvfs_config` / `netvfs_stats` / `netvfs_reset` SQL 入口；并已落地 P0 的页校验、故障注入与精确计时：9 类 op 的 32 桶延迟直方图（`timing=1`、`netvfs_hist()`）、按 op 序号/路径后缀的故障注入（`netvfs_fault()`，支持 `eio`/`enospc`/`short_read`/`short_write`/`torn_write`）与 8 字节页校验（`page_checksum=1`、`netvfs_reserve_bytes()`；数据库保留字节为 8 时每页尾部写入 CRC32C + `NFCK`）。实测表明这些能力只在特定路径有收益：`journal_cache` 对同步 `PERSIST+FULL` 路径有效；`group=1` 在真实 NFSv4.2 上只有 `PERSIST` 有正收益（`DELETE`/`WAL` 退化，默认关闭）；在本地热库 + 快照组合中扩展虽然已加载，但 WAL 下没有冷 rollback journal，测不到增益（见 [`adoption-guide.md`](adoption-guide.md)）。

本页记录下一步值得吸收进扩展的社区/官方能力。筛选目标是：**单独加载扩展就产生价值、充分利用 C 的 syscall/内存/线程控制、适配单写者共享 PVC + 本地热库/快照的设计场景**。除注明“已实现”外，以下均为选型，不代表已实现。原生 Rust 发布 sidecar（`sidecar/`，[`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 的形态 B）已实现并验证：它在应用进程之外独占租约、WAL tail、发布与恢复，不依赖 Node.js。

## 1. 设计约束与筛选标准

- **原版 SQLite 驱动即可受益**：Python `sqlite3`、Node `node:sqlite`、Rust `rusqlite`、Go 等只加载扩展或使用 `vfs=` URI，不要求业务改走新的 DB API。
- **C 层真正发挥作用**：syscall 合并/绕过、页级缓存与内存池、零拷贝校验、pthread 预取/后台发布、固定大小无分配热路径。
- **适配现有拓扑**：NFS/PVC 上单写者、共享 RWX、Pod 本地热库 `WAL+NORMAL` → PVC 物化快照/增量 patch、K8s 内存与本地盘预算有限、OpenClaw state + agent 多库（本验证环境 agent 库 421,224,448 B）。
- **可验证**：复用 `drivers/ts-sqlite/bench/openclaw-e2e.ts`、`deltastream-nfs-e2e.ts` 与真实 OpenClaw Gateway WS 探针（见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18）。

增量同步路径分层结论：数据面（WAL 帧扫描、CRC/校验、有界缓冲、后台页应用/发布、fsync 耗时与错误计数）适合 C/VFS（`shardvfs` 与扩展内 WAL 发布线程）；策略与生命周期面（停滞阈值/回调、写语句与事务的 fence 边界、租约获取/续期/fencing、恢复/背压、错误码）适合驱动层。仓库已实现驱动层停滞看门狗与 worker 线程租约心跳以化解当前生产风险（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §19）；已经卡在 NFS 系统调用中的操作同样无法被 C 辅助线程打断，仍需进程级健康检查与重启。

## 2. C 高性能/内存精细控制类（核心候选）

| 能力 | 社区/官方来源 | C 层实现要点 | 独立收益 | 优先级 |
|---|---|---|---|---|
| **页级按需读 VFS + 有界页缓存（C `shardvfs`）** | Verneuil `verneuil_snapshot`（file-backed mmap 块缓存、多进程共享映射、manifest、freshness pragma）、`sqlite_web_vfs`（自适应合并 range 读 + 后台预取 + `.dbi` 索引）、Litestream 0.5 VFS/LTX、turbolite | 固定大小 slab 帧池；开放寻址 hash 做页号→帧映射；clock/2Q 淘汰 + ghost 准入；`preadv2`；`fallocate(PUNCH_HOLE)`/`madvise` 回收；后台 pthread 预取；热路径零 malloc | 大库冷启动从整库拷贝变为只读 schema/索引/热页；原版驱动通过 `file:...?vfs=shardvfs` 即可使用。仓库已有 [TS 参考设计](deltastream.md) §6 与 [索引层方案](../runtime-ops-and-index-layer.md) | P1 |
| **批量原子写 VFS（`SQLITE_IOCAP_BATCH_ATOMIC`）** | SQLite 官方 `xBeginAtomic`/`xCommitAtomic`/`xRollbackAtomic` 与 `SQLITE_FCNTL_BEGIN/COMMIT_ATOMIC_WRITE`；wa-sqlite `IDBBatchAtomicVFS` 证明 SQLite 会把 rollback journal 留在内存 | 预分配脏页缓冲池；commit 时编码成一条 patch-ahead 记录 + 原子切换 `seq`（复用 SnapshotApply 的幂等重放协议）；页校验用 CRC32C/xxh3 | 消除 rollback journal 落盘与 DELETE/PERSIST 的创建/删除抖动。[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.1 测得 SnapshotApply 的 journal + apply 为 3.663 + 3.658 MB，批量原子写有机会降到约 1×（待实测）；WAL 路径仍由 WAL 帧协议承担 | P1 |
| **扩展内 WAL 捕获 + 异步发布线程** | dqlite 自定义 VFS（VFS 层拦截写事务，复制完成前不放行提交）、Verneuil 复制缓冲（有界 spool、重启丢弃）、SQLite `sqlite3_wal_hook` | 在 `xWrite`/`xSync` 或 WAL hook 直接解析 WAL 帧（salt、checksum、commit 边界），mmap 环形缓冲暂存，pthread 后台发布；热路径无 JSON/驱动包装开销 | 摆脱 TS 驱动包装：原版驱动加载 `.so` 即可获得毫秒级 RPO 的增量同步。需要先解决下面的多句柄/单写者协调 | P2 |
| **页校验 + 故障注入 + 精确计时（已实现）** | 官方 `cksumvfs`、`vfsstat` / `vfslog`、`test_vfs` | 每页保留 8 字节（`reserve_bytes=8`，DB 页头 byte20==8 时生效）：CRC32C（x86_64 SSE4.2 运行时派发，回退 slice-by-8）+ `NFCK` magic 写入页尾，`page_checksum=1` 在全页读校验失败时返回 `SQLITE_IOERR_DATA`；`netvfs_reserve_bytes([schema])` 通过 `sqlite3_file_control(SQLITE_FCNTL_RESERVE_BYTES)` 设置（SQLite 3.45.1 无 `PRAGMA reserve_bytes`）；9 类 op × 32 桶无分配直方图（`timing=1` / `netvfs_hist()`）；`netvfs_fault(op, after, kind[, count[, path_suffix]])` 按匹配 op 序号注入 `eio`/`enospc`/`short_read`/`short_write`/`torn_write` | 检出 NFS 静默损坏与半写 patch；把原有“计数 + 固定延迟注入”升级为可回归的崩溃/撕裂写验证底座。远程 Ubuntu 24.04 / SQLite 3.45.1 验证：`tests/test_vfs_features.py` 9 项通过（直写与 WAL 模式页校验、损坏检出、5 类故障注入、直方图与配置），已并入 `make test`。xxh3 与后台 scrub 尚未实现 | P0 |
| **冷层页压缩 / 静态加密** | `sqlite_zstd_vfs`（每页 zstd、后台线程、字典训练）、CEVFS、SQLite3MultipleCiphers（3.32+ 基于 VFS 的多算法加密）、ZIPVFS（商业参考） | 每线程复用 `ZSTD_CCtx`/`DDict` 与压缩缓冲池；AEAD 走 AES-NI/VAES + Poly1305；密钥 `mlock`、退出 `explicit_bzero`；只作用于 PVC 上的冷分片/补丁，不碰本地热库 | 减少跨节点 NFS 持久字节（仓库实验 zstd 冷分片 5–10×）并支持 PVC 静态加密；与页校验协调保留字节 | P2 |

低成本的官方机制可随上述能力顺手接入：

- **`sqlite3_file_control` / IOCAP**：`SQLITE_FCNTL_PRAGMA`（把控制/观测做成标准 SQL，例如 freshness pragma、`checksum_verification`）、`SQLITE_FCNTL_MMAP_SIZE`/`xFetch`、`SQLITE_FCNTL_COMMIT_PHASETWO`、`SQLITE_FCNTL_CKPT_START/DONE`、`SQLITE_FCNTL_RESERVE_BYTES`，以及 `POWERSAFE_OVERWRITE` / `SAFE_APPEND` / `SEQUENTIAL` / `ATOMIC64K` 设备特性位。
- **`libcephsqlite`**：[Ceph 官方文档](https://docs.ceph.com/en/latest/rados/api/libcephsqlite/) 描述的 RADOS VFS（条带化、RADOS 锁做单客户端互斥、PERSIST/EXCLUSIVE、64K 页）。目标集群是 Ceph 时可以作为可选后端，让扩展直接替代 NFS 路径；依赖较重，不放进默认构建。
- **Verneuil `c/linuxvfs.c`**：把 SQLite `unix` VFS 裁成 Linux-only 的干净实现，可作为 `netvfs` 的底层基座参考，减少包装层的兼容包袱。

## 3. 实用型能力（面向我们的部署场景）

这些能力不全是微基准优化，但能直接决定 OpenClaw/本地热库拓扑能否稳定落地。真实 OpenClaw Gateway 的验证结果（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18）暴露了其中最关键的缺口。

| 能力 | 社区/官方依据 | 实现要点（扩展与配套工具） | 对我们场景的收益 | 优先级 |
|---|---|---|---|---|
| **进程级单写者与多句柄复用（handle broker / connection multiplexer）** | dqlite VFS 拦截写事务；Verneuil 多进程共享映射与复制缓冲；SQLite WAL 单写者约束；仓库已有 TS 租约/fencing | 每个 DB 在 Pod/进程内只有一个 owner（跨 worker 线程与子进程）；RW/RO 句柄共享或代理到同一连接/缓存；restore 只在无其他句柄时串行执行；clean-close marker 记录逻辑对齐，允许只读连接持有非空 WAL；重叠 lease 排队或拒绝 | **真实 OpenClaw Gateway 接入的前提**：实测 OpenClaw 由多个 worker 线程/子进程（`sqlite-store.worker.js`、`sqlite-readonly-location.worker.js`、`openclaw-state-ownership.worker.js` 等）反复打开同一 state/agent 库；当前 per-thread 包装 + 全量 restore 会与存活句柄竞争，导致 `quick_check`/`disk I/O error`（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3）。也避免误删其他连接的 `-wal`/`-shm`。Pod 部署前提（PID 1 单属主）与接入 schema 见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)。形态 B（`sidecar/`，原生 Rust 发布 sidecar）已实现并验证，适用于应用继续用普通 SQLite 写本地热库的场景；嵌入形态 A 的进程内 handle broker 仍是缺口（该文档 §1.3） | **P0** |
| **在线备份/初始同步与迁移预检** | SQLite Online Backup API、`VACUUM INTO`、`sqlite3_rsync`；OpenClaw `doctor --session-sqlite inspect`；仓库 `openclaw_migrate.py` | 大库初始化/迁移走 backup API/rsync，不裸拷贝活跃 WAL 库；扩展可提供 `PRAGMA netvfs_backup`/状态查询，或由配套 CLI 检查 `journal_mode`、`-shm`/`-wal`、`local_lock`、NLM 锁；NFS 上先切 `DELETE` 并清除陈旧 sidecar | 421 MB 级 agent 库迁移/扩容可重复。实测把 WAL 模式的 state/agent 库原样复制到 NFS 后，OpenClaw 启动报 `database is locked`；转为 `journal_mode=DELETE` 并移除陈旧 `-shm` 后，真实 Gateway 的 WS/历史会话全部通过（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.2） | P0/P1 |
| **完整性校验、后台 scrub 与 quarantine 管线** | SQLite `PRAGMA quick_check` / `integrity_check` / `foreign_key_check`；`cksumvfs`；`test_vfs`；OpenClaw `doctor` 与 `database-verify`；仓库隔离/恢复工具 | 复用第 2 节页校验；扩展提供 `PRAGMA netvfs_integrity`、后台低优先级 scrub、损坏页定位/隔离；与 SnapshotApply manifest/CRC 关联，失败时回退上一份快照或进入 quarantine | 检出 NFS 静默损坏、迁移错误与半写 patch；上传/恢复后自动做完整性门禁；与现有 quarantine 流程衔接 | P0 |
| **可观测性、有界内存与背压** | 官方 `vfsstat`、`sqlite3_status*` / `sqlite3_db_status*`；仓库 `runtime_ops` / `sqlite-metrics`；OpenClaw `health`/doctor；`sqlite3_soft_heap_limit64` / `hard_heap_limit64`、`cache_size`、`mlock`/`madvise` | 每线程/每库固定桶直方图、慢操作环形缓冲、无分配 SQL/PRAGMA 暴露；对每连接/每库设页缓存与内存上限、`madvise` 回收冷页、向驱动返回压力信号；文本指标交给外部 Prometheus/OTel 抓取 | 定位冷启动/查询/`patch_apply` 瓶颈；避免多库 + 多连接在容器内 OOM；为每个扩展开关提供实测开销（现有 metrics 约 0.2–1.1 µs/语句） | P1 |
| **只读快照服务 / 固定快照读副本** | Verneuil snapshot VFS、`sqlite_web_vfs`、Litestream 0.5 读副本、SQLite URI `vfs=` | 增加 `vfs=netvfs_ro`：从不可变 `snapshot.db` + manifest 读取，pin 某一 epoch/seq 做一致的历史查询（`sessions.list` / `chat.history`），有界页缓存 + 预取；写连接继续走本地热库 | 历史读取、仪表盘、备用实例不占用写者，也不阻塞发布；大库冷启动可先服务历史查询再水合热数据 | P1 |
| **WAL/变更数据捕获（CDC）与逻辑复制** | SQLite Session extension（`sqlite3session` changesets/patchsets）、`sqlite3_update_hook` / `preupdate_hook`、WAL 帧解析（dqlite/Verneuil） | 可选的表/列级 changeset 流，与页级 WAL/快照流并存；按表配置（如 `sessions`/`messages`）与远端副本或分析端对齐 | 页级 delta 太粗或需要跨副本/审计时使用；减少无关页传输，为多读副本/分析仓提供基础；保持非默认路径 | P2 |

## 4. 实施顺序（按独立价值/工作量）

1. **P0：多句柄单写者协调 + 安全恢复**——先修真实 OpenClaw 接入的阻塞点：Pod/进程级 owner、RW/RO 句柄共享或代理、restore 串行化、容忍只读连接持有 WAL 的 clean-close marker。没有这一步，真实 Gateway + SnapshotApply 仍不可用。在句柄代理落地前，Pod 按 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §2 的「单 Pod、单属主进程（PID 1）、所有访问经同一 facade 实例」前提接入。应用可以继续用普通 SQLite 写本地热库时，改用形态 B（`sidecar/`，原生 Rust 发布 sidecar，已验证）。
2. **P0：校验 + 故障注入 + 计时 → 完整性/quarantine 管线**——计时、故障注入与页校验已落地（见第 2 节与 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.1）；后续是把校验接入 `PRAGMA netvfs_integrity`/后台 scrub/quarantine 管线。
3. **P0/P1：在线备份/迁移预检工具**——把 WAL→DELETE、stale `-shm`/`-wal`、NLM/`local_lock`、大库初同步做成可重复脚本/CLI；可与扩展 PRAGMA 配合。
4. **P1：批量原子写 VFS + `shardvfs` 按需读 + 有界页缓存**——分别砍掉 rollback journal 双写与大库冷启动的全量拷贝；配合可观测性/内存预算一起落地。
5. **P1/P2：只读快照服务、扩展内 WAL 捕获线程、冷层压缩/加密、WAL/CDC 逻辑复制**——在单写者与校验基础稳定后推进；`libcephsqlite` 仅在目标集群是 Ceph 时评估。

## 5. 暂不优先

- **WAL2 / `BEGIN CONCURRENT`**：需要替换 SQLite 构建，VFS 层无法实现。
- **LiteFS（FUSE/Go）与 Litestream sidecar**：与现有 TS DeltaStream / SnapshotApply 和本地热库拓扑重叠；作为设计参考保留。仓库的原生 Rust 发布 sidecar（`sidecar/`）已覆盖“本地热库 + 生命周期解耦”的 sidecar 形态，不使用 FUSE，也不依赖 Node.js；见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3。
- **SEE / ZIPVFS**：商业组件；用 `sqlite3mc` / `sqlite_zstd_vfs` 作为可用替代。
- **跨 Pod 多写者直连 NFS**：SQLite 本身不支持；扩展只做单写者 fencing，不把多写者伪装成安全能力。

## 参考来源

- Verneuil：[backtrace-labs/verneuil](https://github.com/backtrace-labs/verneuil)、[Snapshot VFS 设计](https://github.com/backtrace-labs/verneuil/blob/main/doc/SNAPSHOT_VFS.md)
- `sqlite_web_vfs`：[mlin/sqlite_web_vfs](https://github.com/mlin/sqlite_web_vfs)
- `sqlite_zstd_vfs`：[mlin/sqlite_zstd_vfs](https://github.com/mlin/sqlite_zstd_vfs)
- wa-sqlite `IDBBatchAtomicVFS`：[rhashimoto/wa-sqlite discussions #78](https://github.com/rhashimoto/wa-sqlite/discussions/78)
- dqlite replication：[Canonical dqlite docs](https://canonical.com/dqlite/docs/explanation/replication)
- SQLite 官方：`cksumvfs`（<https://www.sqlite.org/cksumvfs.html>）、`vfsstat`/`vfslog`（`ext/misc`）、`test_vfs`（<https://www.sqlite.org/testing.html>）、Online Backup API（<https://www.sqlite.org/backup.html>）、`VACUUM INTO`（<https://www.sqlite.org/lang_vacuum.html#vacuum_into>）、Session extension（<https://www.sqlite.org/sessionintro.html>）、WAL（<https://www.sqlite.org/wal.html>）
- SQLite3MultipleCiphers：[utelle/SQLite3MultipleCiphers](https://github.com/utelle/SQLite3MultipleCiphers)、CEVFS：[techrah/sqlite3-compression-encryption-vfs](https://github.com/techrah/sqlite3-compression-encryption-vfs)
- Ceph SQLite VFS：[libcephsqlite 文档](https://docs.ceph.com/en/latest/rados/api/libcephsqlite/)
- 仓库内验证与设计：[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18–§22、[`adoption-guide.md`](adoption-guide.md)、[`deltastream.md`](deltastream.md) §6、[`runtime-ops-and-index-layer.md`](../runtime-ops-and-index-layer.md)、[`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)
