# PVC 指南：为 SQLite 选择并配置存储

[English](../pvc-guide.md) | **简体中文**

本指南把 [`validation-report.md`](validation-report.md) 中的实测结果转化为 Kubernetes 网络存储 PVC 上 SQLite 的部署选择。上线前请在真实 StorageClass 与挂载参数上验证。

## 1. 先识别存储类型

```bash
findmnt -T /data/app.db -o TARGET,SOURCE,FSTYPE,OPTIONS
stat -f -c 'f_type=0x%t f_bsize=%S' /data/app.db    # 0x6969=NFS, 0x517b=SMB
mount | grep -Ei 'nfs|cifs|smb|fuse|ceph'
python3 examples/openclaw-migration/tools/openclaw_preflight.py /data
```

| 检测结果 | 含义 | 策略 |
|---|---|---|
| 本地磁盘或 `emptyDir` 上的 `ext4`/`xfs` | 本地文件系统 | 形态 A / 本地热库 |
| **RWO 块设备 PVC**（RBD/Longhorn/iSCSI）上的 `ext4`/`xfs` | 对 SQLite 看起来像本地盘，同一时间只挂一个节点 | 形态 C（WAL + 单写者） |
| `nfs*`、`nfs4`、`cifs`/`smb`、`9p`、`virtiofs`、`ceph`、`gluster` | 共享网络文件系统 | 首选形态 A；只有必须直接跑 live SQLite 时才用形态 B |
| `fuse.sshfs` / SSHFS | 没有正确的 POSIX 锁语义 | **拒绝** |

## 2. 三种形态

### A. 本地热库 + 持久快照（RWX 首选）

- SQLite 放在 `emptyDir` 或本地 PV；写入使用 `WAL + synchronous=NORMAL`。
- 用 SQLite backup API 或 `VACUUM INTO` 向 PVC 发布一致性快照，然后 `fsync(file)` → 原子 `rename()` → `fsync(dir)`。保留 N 份快照。
- 启动时由 initContainer 从最新快照恢复。
- 实测（250 ms 全量快照原型）：本地写入 2.6–3.2 万 txn/s；快照拷贝 mean 43.5 ms / max 56.6 ms，完整性 `ok`；最后一份快照滞后 8,049 行 ≈250 ms 的写入量。循环在每次发布后等待 250 ms，因此 RPO 上界为 250 ms + 拷贝耗时：**最坏观测 ≤307 ms**。
- **增量发布（已实现，降低写放大）**：不再每个间隔拷贝整库，TS `SnapshotApply` 驱动/门面（或面向普通 SQLite 应用的形态 B Rust `netvfs-sidecar`）tail 本地 WAL，只把变更页以 `DSDELTA1` patch（`patches/patch-*.dsp`，IEEE CRC-32）发布并应用到 PVC 上物化的 `snapshot.db`；恢复时幂等重放 pending patch。默认：tick 20 ms、flush 间隔 100 ms、租约 TTL 10 s。实测 48 轮：持久写入 7.33 MB vs 全量快照 309.51 MB（约少 42×），0 compaction，最终 3 文件 7.07 MB，冷恢复 28.48 ms；同步门面 948.1 turns/s vs 原版 68.4（13.9×），state 冷恢复 23.25 ms；形态 B 真实 OpenClaw 2026.10.9 on k3s：9 patch / 128 页，正常关闭后 `snapshot.db` 与本地库逐字节一致（102,842 页 0 页不同），restore 1,024 ms。RPO = 最后已发布 patch + 最多一个 flush 窗口（默认 100 ms）+ tick，并配合 pending patch 重放。sidecar 必须在 SQLite checkpoint 或 unlink WAL 前运行；恢复仍拷贝整份快照（O(库大小)）；嵌入式形态 A 要求所有数据库访问都经同一属主门面，真实 OpenClaw 需用形态 B（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3）。详见[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16、[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22 与 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3。
- 备选：Litestream/LTX sidecar 做持续复制。
- 清单示例：`examples/k8s/local-hot-snapshot.yaml`（通用）以及 `examples/openclaw-migration/k8s/openclaw-local-hot-snapshot.yaml`。
- 权衡：RPO = 快照间隔 + 拷贝耗时（250 ms + 均值 43.5 ms / 最大 56.6 ms；非优雅 Pod 丢失时最坏观测 ≤307 ms）；`emptyDir` 随 Pod 调度迁移丢失，必须测试恢复路径；全量快照成本 = 整库大小 × 频率。
- 按需模式：将 `SNAPSHOT_INTERVAL` 设为 `0` 可关闭周期快照，sidecar 仅在收到 `SIGUSR1` 和优雅退出（`SIGTERM`/`SIGINT`）时发布快照。它去掉周期快照开销，代价是 RPO 变为距上次发布快照的时间；只有能接受强杀后丢失上次快照之后写入的部署才适用。

### B. RWX / NFS 上直接运行 live SQLite（仅单写者）

实测起步配置：

```sql
PRAGMA journal_mode = PERSIST;    -- 真实 NFSv4.2：145.8 vs 95.8 txn/s（比 DELETE +52%）
PRAGMA synchronous = FULL;        -- 基线；只有能接受丢失最近提交时才用 NORMAL
PRAGMA busy_timeout = 30000;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -65536;
-- 可选，仅当数据库整个生命周期由单连接/单进程独占时：
-- PRAGMA locking_mode = EXCLUSIVE;   -- 实测 145.8 -> 315.1 txn/s（2.2×）
```

规则：

- `replicas: 1`、`strategy: Recreate`，绝不用 RollingUpdate；不允许第二个 Pod/节点挂载或写入。
- 把写入批处理进事务（每事务 100 行：PERSIST+EXCLUSIVE 下 12,918 行/s，单行约 315 行/s）。
- 共享挂载绝不用 `WAL`（`-shm`/mmap 是主机本地的；第二个 NFS 客户端在 `PRAGMA journal_mode=WAL` 会报 `disk I/O error`）。
- 绝不用 `nolock`；避免 `noac`（吞吐只有默认缓存的 0.4–0.7×）。使用 NFSv4.1/4.2、`hard,timeo=600,retrans=2`、默认缓存。
- 在 AppArmor/容器下，确保进程能打开数据库并创建 `-journal`。
- 如果应用可以保留本地热库，优先使用形态 A 增量发布（TS `SnapshotApply` 或形态 B `netvfs-sidecar`），而不是在共享挂载上直接跑 live SQLite；sidecar 路线也适用于真实 OpenClaw 这类多句柄应用（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22）。
- 如果目标存储元数据操作很便宜而 fsync 很贵，对比 `DELETE` 与 `PERSIST`；我们的 NFSv4.2 回环测试中元数据（`create+fsync+unlink` p50 5.61 ms）占主导。
- 清单：`examples/k8s/rwx-nfs-single-writer.yaml`。

### C. RWO 块设备 PVC

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;   -- 更严格持久性可用 FULL（实测延迟）
PRAGMA busy_timeout = 30000;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -65536;
```

- 单 Pod 写者；`strategy: Recreate`；新 Pod 启动前确保旧节点已 fencing/卷已卸载。
- 只有一台主机挂载该卷，所以共享内存/WAL 是完整的。
- 清单：`examples/k8s/rwo-block-pvc.yaml`。

## 3. 使用 netvfs.so

它提供：

1. **预发决策工具**：注入目标存储延迟，用计数器对比 PRAGMA/批量/EXCLUSIVE/PERSIST 方案，再决定生产配置。
2. **生产指标可选方案**（零延迟，包装器 + 计数器）：每事务 `syncs`、journal 打开/删除次数、写入字节数、锁次数。需要应用/SQLite binding 能加载扩展并以 `vfs=netvfs` 打开。
3. **页校验**（`page_checksum=1`）：数据库带 8 字节页保留区（经 `netvfs_reserve_bytes()` 设置；DB 页头 byte 20 == 8）时，满页写在页尾写入 CRC32C + `NFCK`；满页读不匹配返回 `SQLITE_IOERR_DATA`。只覆盖满页写；没有保留区的数据库计入 `page_checks_skipped`。由 `tests/test_vfs_features.py`（9/9）验证。CRC32C 在 x86_64 上派发 SSE4.2、回退 slice-by-8；它是检错校验，不是密码学保护。
4. **故障注入与延迟直方图**（验证工具）：`netvfs_fault(op, after, kind[, count[, path_suffix]])` 注入 `eio`/`enospc`/`short_read`/`short_write`/`torn_write`；`timing=1` 记录 9 类 op 的 32 桶直方图，用 `netvfs_hist()` 读取。进程级工具，生产环境保持关闭。
5. **组提交**（`group=1`、`syncfs`），面向同一进程内的多个数据库：在模拟串行 RPC 模型中有效（syncs/txn 3.0→0.49，65→150 txn/s），但在**真实 NFSv4.2 回环上没有稳定收益**（PERSIST +24%，DELETE −10%，WAL −23%；`syncfs` 比 `fsync` 慢 4.2×），因此除非你的存储证明有收益，否则保持 `group=0`。注意这只是 VFS 层的 `xSync` 合并，不会合并 SQLite 事务/语句（详见 `validation-report.md` §4）。

集成检查清单：

- 每个进程在打开数据库前加载一次 `netvfs.so`（`sqlite3_load_extension`）；连接使用 URI `file:/path/db?vfs=netvfs` 或 `sqlite3_open_v2(..., "netvfs")`。
- 编译时保留 `-Wl,-z,nodelete`；否则关闭 bootstrap 连接会卸载 `.so`，破坏已注册的 VFS。
- 校验二进制：仓库 `netvfs.so` 的 SHA-256 为 `6dda4664…d30ac991`，`v0.2.5` 发布资产为 `c0df435a…d71bea5e`（release CI 重建会因 build-id 不同；release 安装以随附 `SHA256SUMS` 为准）。
- 启用 `page_checksum=1` 时，先用 8 字节保留区创建或重建数据库（例如设置保留区后 `VACUUM INTO`），并验证 `page_checks` 计数；没有保留区的已有库会跳过校验。
- 生产环境把所有延迟参数设为 0，并保持 `timing=0`、`group=0`、不启用故障注入。
- `netvfs_stats()` 计数器是进程级；`netvfs_config` 也是进程级。
- 运行 `python3 examples/python_open.py`、`make test` 与 `make test-vfs-features` 验证。

## 4. FAQ

**为什么 PERSIST 在模拟配置里变慢，在真实 NFS 上却更快？**
注入配置对每次 open/delete/access 收 `meta_us=1000`。真实 NFSv4.2 实测 `create+write+fsync+unlink` p50 5.61 ms，而 `fsync` 只有 0.33 ms，所以省掉 journal 创建/删除（PERSIST）比多付一次 fsync 更划算。请按真实存储调整延迟注入，或者更好：直接在真实端点跑 `scripts/nfs_bench.py`。

**单 Pod 的 RWX PVC 能用 WAL 吗？**
在回环/同主机 NFS 上可能看起来可用，但 SQLite 的 WAL 依赖跨进程/跨主机的共享内存；我们的双客户端测试中第二个客户端失败，而且 `WAL+NORMAL` 每提交 0 次 fsync（只写 NFS 页缓存）。不要在共享挂载上部署 WAL，改用本地热库 + 快照。

**为什么不全开 EXCLUSIVE？**
它会阻止其他连接访问数据库，只有在单连接/单进程独占每个数据库整个生命周期时才安全。多连接 worker/应用不能直接使用。

**批处理或 page_size 有帮助吗？**
批处理显著提升行吞吐（摊薄每事务固定开销）。`page_size=64K` 使 autocommit 慢约 32% 并放大写字节；除非对大事务负载做过压测，否则保持 4K。

**`busy_timeout`、`cache_size`、`mmap_size` 怎么设？**
设置 `busy_timeout=30000`（慢存储可更高）、`temp_store=MEMORY`、`cache_size=-65536`（受内存预算限制）。不要在共享/NFS 存储上使用 `mmap_size`；按 SQLite 官方指引，它只适用于本地 POSIX + WAL。

**netvfs 能保证数据安全吗？**
它是 VFS 包装器；正确性来自 SQLite 的 journal/WAL 语义加上存储语义。它还可以通过 `page_checksum=1` 检出满页损坏（不匹配返回 `SQLITE_IOERR_DATA`）。进程 `kill -9` 的崩溃测试通过；断电持久性取决于 `synchronous` 与存储缓存行为，未验证。增量发布（SnapshotApply / Rust sidecar）是独立层，有各自的租约、patch 与恢复保证，见 [`data-guarantees.md`](data-guarantees.md)。

**什么时候该用增量发布，而不是 250 ms 全量快照 sidecar？**
当持久写入字节或快照间隔导致的 RPO 重要时使用：48 轮运行写入 7.33 MB 而非 309.51 MB（约少 42×），并支持 pending-patch 重放；真实 OpenClaw 形态 B 运行以 1,024 ms 恢复出逐字节一致的 421 MB 快照。它增加了发布者生命周期（worker 或 Rust sidecar）、单写者租约，并要求发布者在 SQLite checkpoint/unlink WAL 前已在运行。恢复仍拷贝整份快照，因此库大于本地热卷时仍需要尚未实现的 `shardvfs` 按需页路径。见 [`adoption-guide.md`](adoption-guide.md) 与 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)。
