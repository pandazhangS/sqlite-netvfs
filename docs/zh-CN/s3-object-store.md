# S3 对象存储持久化后端：设计增补（Litestream 借鉴与防御边界）

**简体中文** | [English](../s3-object-store.md)

> 状态（2026-12-29）：可选 S3 / S3-compatible 持久化后端已在 `sidecar` 中以非默认 Cargo feature `s3` 实现（`cargo build --features s3`）；现有 PVC `durableDir` 协议与默认 sidecar 行为保持不变。本文 §1–§10 为设计与协议、验收依据；§11–§14（OpenDAL 评估、实施阶段与实现状态、残余风险、参考来源）见 [`s3-implementation-notes.md`](s3-implementation-notes.md)。按主题查阅：k3s MinIO 验证实验与实测结果见 [`s3-k3s-lab.md`](s3-k3s-lab.md)；逐步实测记录见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26；sidecar 资源取值见 [`sidecar-resource-limits.md`](sidecar-resource-limits.md)；后续工作（含 GlideFS 式扁平化）见 [`roadmap.md`](roadmap.md)。既有行为见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 与 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)。

**分篇。** 本页为 §1–§10（设计与协议、验收依据）；§11–§14（OpenDAL 评估、实施阶段与实现状态、残余风险、参考来源）见 [`s3-implementation-notes.md`](s3-implementation-notes.md)。

## 1. 结论摘要

- **S3 是新增后端，PVC 保留不变。** 应用继续用普通 SQLite 写本地热库（`WAL + synchronous=NORMAL`）；`netvfs-sidecar` 继续捕获 WAL、恢复本地库、提供控制面与同步门禁。S3 后端只替换 `durableDir` 的存储对象与发布/恢复协议。
- **S3 不能原地改页，也不能 rename/fsync。** 写路径改为**不可变对象 + 单一条件写提交点**：每次 flush 上传一个不可变 `.dsp` patch 对象（沿用现有二进制格式），再用 `If-Match` 条件写 `state.json` 原子推进引用；恢复只读 `state.json` 引用的对象，不依赖 list。完整基线快照与因 VACUUM/链重置产生的新版全量库同样以不可变对象上传。
- **单写者与 fencing。** 根租约对象 `lease.json` 使用 S3 条件写：`If-None-Match: *` 首次获取、`If-Match` 续期/接管已过期租约、释放用条件写一条已过期记录（规避部分 S3-compatible 存储忽略 `DELETE` 的 `If-Match`）。提交点 `state.json` 的 `If-Match` CAS 与 `lease_generation` 写入屏障提供**存储侧 fencing**，比 Litestream `s3lease` 文档声明的 best-effort 进程监督更严格。
- **防御边界。** 默认失败关闭：条件写能力探测不通过时拒绝启动 S3 后端；每个对象带 SHA-256 并在恢复时校验，`.dsp` 保留 IEEE CRC-32；校验 `seq` 连续、页号有序、大小/页大小一致；对条件写/多段上传的**结果不确定**（超时、断连、5xx、412/404 歧义）先读取状态核对再决定，不把不确定直接当成失败；恢复写入临时文件、检查目标与 SQLite 边车、可选 `quick_check`/`integrity_check` 后原子 rename；大对象下载支持分段续传；GC 只删引用已释放且超过宽限期的对象；上传队列有界，未提交字节计入门禁 pending，上传停滞关闭 `/ready`。
- **默认参数按对象存储调整。** S3 模式 `--flush-interval-ms` 默认 1000 ms（PVC 默认 100 ms 保持不变）；建议 `max_delta_bytes=1 MiB`、`max_delta_pages=256`、补丁链阈值 64 个 patch 或 64 MiB 或 24 h、租约 TTL 30 s；快照续期由后台完成，不阻塞 WAL 捕获。成本估算见 §10。
- **OpenDAL 结论：适合作为可选 S3 适配器，但必须包在自有存储接口与协议之下。** 它覆盖 S3/S3-compatible、条件写、range/multipart、list、可组合 retry/timeout/concurrency 层与 blocking 入口；但最新 `0.60.0` 要求 Rust **1.95**（sidecar 当前 MSRV 1.71），条件写 API 到 `0.50.1`/`0.51.0` 才具备（对应 MSRV 1.75），异步运行时与依赖树显著膨胀（当前 sidecar 24 个唯一 crate；OpenDAL 0.60 仅 S3+blocking+tokio 约 105 个，0.52 约 127 个）。其通用重试层不能决定条件写的最终语义（见 [`s3-implementation-notes.md`](s3-implementation-notes.md) §11.2）。建议以 `feature = "s3"` 或独立 crate/二进制隔离，固定版本并把条件写核对、哈希、重试策略放在自有层。若只做 S3 且追求更薄依赖，可比选 `object_store`；若需要最完整的 AWS S3 语义，可比选 `aws-sdk-s3`。

## 2. 现状与 S3 不兼容点

现有 `netvfs-sidecar` 的 durable 协议依赖 POSIX 文件语义（`sidecar/src/format.rs`、`lease.rs`、`publisher.rs`、`main.rs`）：

| PVC 现有机制 | 位置 | S3 上的问题 | 新后端的对应设计 |
|---|---|---|---|
| `snapshot.db` 原地 `pwrite` + `set_len` + `fsync` | `apply_pages_to_snapshot` | 对象不可原地改页；只能整对象覆盖 | 物化基线为不可变 `snapshots/s-<seq>-<sha>.db`；变更只写不可变 patch 对象；定期生成新基线 |
| `patches/patch-NNNNNNNN.dsp` 临时文件 + fsync + rename | `atomic_write_file` | 无 rename/目录 fsync；普通 PUT 覆盖同 key 是 last-writer-wins | 不可变 key（含 seq + SHA-256）一次 PUT 创建；对象可见性由 `state.json` CAS 决定 |
| `state.json` 重命名覆盖作为提交点 | `atomic_write_file` | 无条件 PUT 无 CAS | `state.json` 用 `If-Match` / `If-None-Match: *` 条件写；schema 2 内嵌 base/patch 引用 |
| `owner.json` + `leases/claim-<epoch>` 由 `create_new` 独占创建 | `lease.rs` | 无 `create_new`；无原子 rename | 根 `lease.json` 条件写 + generation；释放写过期记录；epoch 跳过由 generation 承担 |
| 启动时重放 `seq > state.seq` 的 pending patch | `recover_pending_patches` | S3 没有“已上传未应用”阶段；孤儿对象不可见 | 恢复只认 `state.json`；未提交对象由 GC 清理；重启通过对账本地 DB/缓存补回未提交页 |
| 多 agent 启动时遍历 durable 目录恢复缺失本地库 | `find_durable_entries` | S3 需要 list 前缀（分页；兼容存储的 list 一致性可能较弱） | 以 `list dbs/` 发现、逐库读 `state.json` 恢复；正确性始终以指针为准，list 只用于发现与 GC |
| 同步主循环 20 ms tick 内直接做文件 I/O | `Publisher::auto_tick` | S3 RTT/重试/多段上传可能阻塞数秒；阻塞捕获会让 WAL 堆积 | 捕获与上传解耦：捕获线程继续 tick，独立上传 worker/队列；门禁把队列和未提交字节计入 pending |
| 恢复直接复制 `snapshot.db` | `cmd_restore` | 需要按引用依次下载 base 与 patch 并校验 | 下载到临时文件 → 校验/应用 → 完整性检查 → 原子 rename；目标安全检查 |
| TS `SnapshotApply` 与 `DeltaStreamDatabase` 直接以 durableDir 为 POSIX 目录 | `drivers/ts-sqlite` | 不在本次范围 | 首期仅 Rust sidecar 支持 S3；TS 驱动保持 PVC 路径 |

>S3 后端不改变本地热库上的 SQLite 行为：仍是单写者、`WAL`、sidecar 被动 tail `<db>-wal`；不要求应用加载扩展或改 API。

## 3. 目标与非目标

**目标**

- 在 `netvfs-sidecar` 上补一个可选的 S3/S3-compatible durable 后端，覆盖 `seed`、`run`（单库/多 agent）、`restore`、控制面、同步门禁、`drain`/`stop`。
- 保持 PVC 后端的行为、磁盘协议与全部现有测试不变；两种后端共享 WAL 捕获、`.dsp` 编解码、租约语义（对外字段）、门禁语义与 CLI 体验。
- 在不可靠网络、进程崩溃、租约过期/接管、重复请求与不确定性响应下不产生静默数据损坏；任何无法确认的提交都保持 pending 或关闭门禁。
- 给出成本、RPO、恢复粒度和 S3-compatible 兼容性边界，并明确哪些尚未验证。

**非目标（首期）**

- 替换 PVC durable 后端；把 S3 挂成 POSIX 文件系统（s3fs/goofs 等）再跑 SQLite。
- 多写者、多 sidecar 分片共用同一前缀、无租约的并发发布。
- 时间点恢复（PITR）、多级 patch 压缩（L1–L3 类比）、不可变历史 manifest；首期只保留最新已提交状态与快照续期。（演进路径见 [`s3-implementation-notes.md`](s3-implementation-notes.md) §12。）
- 直接通过 SQLite VFS 从 S3 按页读（读副本见 [`deltastream.md`](deltastream.md) §4 的独立路线）。
- TS 驱动的 S3 后端、客户端字段级加密/KMS 之外的自持密钥管理。
- 在实现与验证前承诺具体的 S3 后端 RPO 毫秒数、断电持久性或跨区域延迟。

## 4. Litestream 借鉴与边界映射

参考对象为 Litestream v0.5.x 的设计文档、`docs/ARCHITECTURE.md`、`docs/PATTERNS.md`、`s3/leaser.go`、`cmd/s3lease/main.go`、`docs/SQLITE_INTERNALS.md`、`docs/PROVIDER_COMPATIBILITY.md`（2026-12 查阅，来源见 [`s3-implementation-notes.md`](s3-implementation-notes.md) §14）。

| Litestream 机制 | 边界/目的 | 本设计的采纳 |
|---|---|---|
| 不可变 LTX 文件 + 单调 TXID + 连续 TXID 链；恢复规划器跨压缩层选连续文件，缺口直接报错 | 不可变对象 + 可验证的连续变更链；部分/跳号恢复被拒绝 | `.dsp` patch 对象不可变、按 `seq` 命名；`state.json` 列出从 `base.seq` 到 `state.seq` 的连续 patch；恢复与状态解析对缺口/重复/乱序 fail closed |
| L0 原始批、L1/L2/L3 定时合并、L9 全量快照；保留策略与恢复粒度（文件边界） | 控制恢复读取量与对象数；保留历史点 | 首期采用「不可变 base 快照 + 有界 patch 链」，链达到 64 patch / 64 MiB / 24 h 时由本地缓存生成新 base；L1–L3 多级合并与时间点历史列为阶段 2（[`s3-implementation-notes.md`](s3-implementation-notes.md) §12） |
| `s3lease`：`If-None-Match: *` 获取、`If-Match` 接管/续期、条件 PUT 写已过期记录释放（MinIO 忽略 DELETE 的 `If-Match`）；默认 TTL 30 s；看 `expires_at` 而非对象存在 | 无外部协调服务的单写者租约 | 根 `lease.json` 采用同一套条件写租约与代次（generation）；释放写 `expires_at_ms=0`；**额外**用 `state.json` 条件写 CAS 与 `lease_generation` 屏障实现存储侧 fencing |
| 官方 `s3lease` 的明示边界：“best-effort process supervision, not storage-enforced fencing”；暂停/SIGKILL/逃逸子进程/续期丢失期间的 in-flight 上传仍可能重叠 | 仅靠租约进程监督不够 | 所有发布都经 `state.json` 的 `If-Match` CAS；旧写者即使仍在上传，也只能产生未被引用的不可变孤儿对象；新写者先写 `lease_generation` 屏障，使旧 ETag 失效 |
| 恢复：输出文件不存在才写、检查 `-wal/-shm/-journal` 边车、`-force` 才覆盖、临时文件原子发布、`-dry-run` 计划、`-integrity-check none|quick|full` | 防止误覆盖运行库；恢复前可审计 | S3 `restore` 采用同名安全语义：默认拒绝非空目标或存在边车的目标、临时文件 + fsync + rename、`--dry-run`、`--integrity-check quick|full`、`--force` |
| `ResumableReader`：range 续传、有限重试、约 30 s 卡顿超时、250 ms 起退避、识别提前 EOF | S3 连接空闲被断开/流中断时不把短读当完整文件 | S3 下载器按固定块 range 请求，记录已写偏移；超时/断连从偏移重连；校验完整 SHA-256 与最终大小后才接受 |
| WAL 捕获跳过 SQLite 锁页（`0x40000000 / page_size + 1`；4K 页为 262145，8K 为 131073，16K 为 65537，32K 为 32769） | 锁页含临时锁字节，不应进入备份/压缩 | S3 路径的 patch 编码、快照续期生成与恢复应用都跳过该页；加入跨页大小测试 |
| 主动持有长读事务阻止其他连接 checkpoint；建议应用 `wal_autocheckpoint=0`；外部 checkpoint 导致断链时开新 generation + 全量快照 | 避免漏采 WAL；链重置有确定恢复路径 | sidecar 保持被动 tail（不改应用连接）；首次启动与链重置用现有 ReSync 思路，对“本地主库 vs 从 S3 物化的状态”做页级 diff；文档建议高写入应用关闭自动 checkpoint，并保留“本地库先被覆盖/删除会丢未发布窗口”的边界 |
| 错误处理原则（`PATTERNS.md`）：DR 工具在循环中不得只记日志继续；返回错误由调用方决定重试；临时文件原子写；保留策略关闭时必须提醒由生命周期策略接管；时间戳随对象保留 | 静默失败比报错更危险 | 上传/CAS 失败进入计数器、事件、`status.last_error` 与 pending；超时门禁关闭；有界退避重试；`--retention=disabled` 时告警；对象元数据与 `state.updated_at` 保留时间 |
| 提供方兼容性（R2 并发/签名、B2 强制 path-style/签名 payload、DigitalOcean `aws-chunked`、Hetzner 带引号 ETag、Scaleway 需 Content-Length、MinIO 条件 DELETE 差异） | 兼容 API 名义相同、细节不同 | 启动做条件写/读取能力探测；显式配置 endpoint/region/path-style/checksum 开关；首批验证矩阵覆盖 AWS S3、MinIO 与至少一个第三方 S3-compatible |

## 5. 架构、接口与对象模型

### 5.1 存储抽象与代码边界

在 `sidecar/src/` 中抽出持久层接口，PVC 实现复用现有 `format.rs` 与落盘逻辑，S3 实现走新的对象协议：

```rust
// 概念接口，具体签名以落地为准
trait DurableStore {
    // 对象读取；range 为闭开区间 (start, end)，None 表示全对象
    fn get(&self, key: &str, range: Option<(u64, u64)>) -> Result<ObjectData, StoreError>;
    fn stat(&self, key: &str) -> Result<ObjectMeta, StoreError>;
    // 创建不可变对象：If-None-Match: *
    fn put_create(&self, key: &str, body: UploadBody, sha256: &str) -> Result<PutResult, StoreError>;
    // 条件覆盖：If-Match: <etag>
    fn put_if_match(&self, key: &str, body: UploadBody, etag: &str, sha256: &str) -> Result<PutResult, StoreError>;
    // 仅 GC/发现使用，按页返回
    fn list(&self, prefix: &str, token: Option<&str>) -> Result<ListPage, StoreError>;
    fn delete(&self, key: &str) -> Result<(), StoreError>;
}

enum StoreError {
    PreconditionFailed { current_etag: Option<String> },
    NotFound,
    // 请求可能已提交但未收到确定响应（超时、断连、5xx 等）；不得等同于“条件失败”
    Ambiguous { cause: String },
    Retryable { cause: String },
    Unsupported { capability: String },
    Permanent { cause: String },
}
```

关键约束：

- `Ambiguous` 必须与 `PreconditionFailed` 区分；上层收到 `Ambiguous` 先读取目标核对，不直接重放条件写。
- S3 适配器在启动时探测并缓存能力：条件 PUT（`If-None-Match: *` 与 `If-Match`）、读、range、multipart、list；任何必需能力缺失时拒绝启动 S3 后端（退回 PVC 部署，不降级为无条件写）。
- 上传使用独立的 `UploadBody`（内存字节或文件流），由后端决定单 PUT 或多段上传（S3 单 PUT ≤ 5 GiB、多段最小 5 MiB/段、最多 10000 段）。
- 共享层继续使用现有 `wal.rs` 的 WAL 捕获、`format.rs` 的 `.dsp` 编解码与 CRC-32；`Publisher` 中文件专属的 `snapshot_path`/`patches_dir`/`apply_pages_to_snapshot`/`recover_pending_patches` 由新状态机替换，PVC 代码路径不改变字节输出。

### 5.2 对象布局

单库模式（`--s3-url s3://<bucket>/<prefix>`）：

```text
<prefix>/
├─ lease.json                                根租约（条件写）
├─ state.json                                唯一提交点（schema 2，条件写）
├─ policy.json                               运行策略（建议性；最后写入生效）
├─ snapshots/s-<seq16>-<sha256>.db           不可变全量快照
└─ patches/p-<seq16>-<sha256>.dsp            不可变页增量（DSDELTA1 + IEEE CRC-32）
```

多 agent 模式（`--agents-root DIR --s3-root s3://<bucket>/<prefix>`）：

```text
<prefix>/
├─ lease.json                                覆盖全部受管库的根租约
├─ policy.json
└─ dbs/
   ├─ main/                                  id=main
   │  ├─ state.json
   │  ├─ policy.json
   │  ├─ snapshots/s-...
   │  └─ patches/p-...
   ├─ helper%2Fagent%2Fcodex-home%2Fstate_5.sqlite/
   └─ state%2Fopenclaw.sqlite/
```

- `db-key` 是对现有多 agent `id` 的 UTF-8 百分号编码：仅保留 `[A-Za-z0-9_-]`，其余字节编码为 `%XX`（`.` 也编码，避免 `.`/`..` 与保留目录歧义）；拒绝空值、超长（>255 字节编码前）、控制字符；同一 id 在本地与 S3 必须稳定映射。示例：`helper/agent/codex-home/state_5.sqlite` → `helper%2Fagent%2Fcodex-home%2Fstate_5.sqlite`。
- `state.json` 中的 `key` 是相对 `<prefix>` 的完整对象 key（单库为 `snapshots/...`/`patches/...`，多 agent 为 `dbs/<db-key>/snapshots/...`）；§5.3 示例为多 agent 的 `main` 库。解析 `state.json` 时校验 key 位于本库前缀的 `snapshots/` 或 `patches/` 下，拒绝 `..`、绝对路径、跨库或跨前缀引用。
- `policy.json` 仅作策略输入与观测，不参与一致性判断；加载顺序仍为默认 ← durable policy ← CLI（与现有 sidecar 一致）。
- S3 是首期唯一新增后端；PVC 仍使用 `<durableDir>/snapshot.db`、`patches/patch-NNNNNNNN.dsp`、`state.json`（schema 1）、`owner.json`、`leases/claim-<epoch>`。

### 5.3 `state.json`（schema 2）

```json
{
  "schema": 2,
  "backend": "s3",
  "revision": 47,
  "seq": 1202,
  "db_size": 684032,
  "page_size": 4096,
  "updated_at": "2026-12-28T10:00:00Z",
  "lease_generation": 7,
  "base": {
    "seq": 1200,
    "key": "dbs/main/snapshots/s-0000000000001200-a3f1c9e2...db",
    "sha256": "a3f1c9e2...",
    "size": 612352,
    "created_at_ms": 1766912400000
  },
  "patches": [
    {
      "seq": 1201,
      "key": "dbs/main/patches/p-0000000000001201-9c2e41...dsp",
      "sha256": "9c2e41...",
      "size": 8220,
      "pages": 2
    },
    {
      "seq": 1202,
      "key": "dbs/main/patches/p-0000000000001202-54aa07...dsp",
      "sha256": "54aa07...",
      "size": 4116,
      "pages": 1
    }
  ],
  "retired": [
    {
      "key": "dbs/main/snapshots/s-0000000000001000-77bd...db",
      "sha256": "77bd...",
      "size": 604160,
      "eligible_after_ms": 1767003600000
    }
  ]
}
```

- `revision`：每次状态写入（flush、快照续期、租约代次屏障、GC 清理 `retired`）递增；`seq`：已提交数据变更序号；`base.seq + 1 ..= seq` 必须恰好等于 `patches[].seq` 的严格连续序列（无 patch 时 `seq == base.seq`）。快照续期不改变 `seq`，只改变 `revision`、`base` 与 `patches`。
- `lease_generation`：写入该状态时的租约代次；新属主首次写某库时先做一次不改变数据的屏障写，使旧属主持有的 ETag 失效。
- `base.created_at_ms`（实现新增，可选）：base 快照创建时间，用于 `snapshot_max_age_ms` 按 base 年龄触发续期；不含该字段的旧状态只按链长度/字节阈值触发，直到下一次续期写入包含它。
- 校验规则（写入与读取都执行）：`schema == 2`、`backend == "s3"`；`page_size` 为 512–65536 的 2 的幂；`db_size` 为页大小整数倍；`patches.len()` 不超过 `max_chain_patches`；每个 `sha256` 为 64 位十六进制；`patches[].pages > 0`；`state.json` 序列化后不超过上限（实现为 64 KiB）；`retired` 有界（实现为 128 条且受 64 KiB 限制）。
- 与 PVC `state.json`（schema 1）不互通：S3 路径拒绝 schema 1，PVC 路径不接受 schema 2；不把同一 durable 位置混用于两种后端。

### 5.4 `lease.json`

```json
{
  "schema": 1,
  "token": "sidecar-1234-18f3c0a2...",
  "generation": 7,
  "owner": "pod-hostname:1234",
  "hostname": "pod-hostname",
  "pid": 1234,
  "boot_id": "9b2f...",
  "pid_namespace": "pid:[4026531836]",
  "acquired_at_ms": 1766916000000,
  "expires_at_ms": 1766916030000,
  "ttl_ms": 30000
}
```

- 租约作用域：单库为 `<prefix>/lease.json`；多 agent 为 `<prefix>/lease.json`（根租约覆盖全部受管库，对应现有 sidecar 单属主假设）。写入任何库的 `state.json` 前必须持有根租约。
- 获取：`GET lease.json`；不存在则 `PUT If-None-Match: *`；存在且未过期则等待或返回 `ERR_LEASE_HELD`；已过期（`expires_at_ms <= now`）则 `PUT If-Match: <etag>`，`generation = old + 1`。`--takeover` 允许对未过期租约强制接管（仅在确认旧实例已停止时使用）。
- 续期：每 `max(1s, ttl/3)`（TTL 30 s 时 10 s）用 `If-Match: <last-etag>` 重写并延长 `expires_at_ms`；核对发现 token/generation 不匹配、租约已过期或对象缺失 → `fenced`（`owner_changed`/`lease_expired`/`owner_missing`），立即停止发布并关闭门禁。临时 I/O 失败在安全边界内按 1 s 间隔快速重试；若到安全边界（`expires_at - ttl/3`）仍无法确认，则视为 `lease_uncertain` 并停止发布。
- 释放：`PUT If-Match: <last-etag>` 写入同 `generation`、`expires_at_ms: 0` 的记录；**不用条件 DELETE**（Litestream 实测 MinIO 等会忽略 `DELETE` 的 `If-Match`，可能误删后继租约）。下次获取看到过期记录后 `generation + 1` 接管。`lease.json` 的存在不代表租约有效，判断依据是 `expires_at_ms` 与 `token`。
- 同一进程域（hostname + boot_id + pid_ns）内的死 PID 快速回收在 S3 上可沿用为可选优化；首期默认按到期回收，避免跨 Pod 同名主机或 PID 复用导致的误接管。无论是否快速回收，安全性由 §7 的 state CAS 屏障保证。

### 5.5 本地缓存（`--s3-cache-dir`）

S3 后端需要一个可丢弃的本地物化缓存，用于 ReSync 页级 diff、生成新基线快照以及避免每次恢复全量下载：

```text
<cache-dir>/
├─ <db-key>.db             从 base + 已提交 patches 物化出的 SQLite 文件
└─ <db-key>.meta.json      {"state_revision":47,"state_sha256":"...","seq":1202,"db_size":684032,"page_size":4096}
```

- 缓存不是事实来源；S3 的 `state.json` 是唯一事实来源。启动或使用时校验 meta 与当前 `state.revision`、`state_sha256`（可对 `state.json` 字节求 SHA-256）、文件大小与页头；不匹配即从 base + patches 重建或丢弃重下。
- 缓存只在对应 `state.json` CAS 成功提交后更新，或从 S3 重建；`<db-key>.meta.json` 以临时文件 + fsync + rename 更新（本地文件系统仍可用现有原子写）。
- 缓存占用本地盘；多 agent 时总和约为各库大小之和。超出 `--cache-size-limit` 时按 LRU 淘汰空闲库缓存，下次按需重建（代价为 S3 GET）；不得把缓存文件当作 durable 数据。
- 建议将 `--s3-cache-dir` 放在 `emptyDir` 或本地 SSD；重建 421 MB 缓存需要下载同量对象，冷 Pod 启动时间应按此预算。

## 6. 写路径与提交协议

### 6.1 线程模型

- **捕获侧**保持现有 20 ms tick 与 `wal.rs` 逻辑：读取 `<db>-wal` 新提交帧，校验 salt/checksum 与提交边界，把页放入 staged map；首次启动或 WAL 链重置/截断/删除时触发 ReSync。S3 模式下的 ReSync 基线是“缓存中已提交状态”；若缓存无效，先按需重建再 diff。
- **上传侧**为独立 worker（每进程一个或多个线程，受 `--s3-concurrency` 限制）：按库串行提交（同一库同一时刻只允许一个 in-flight flush/CAS），跨库并发；队列按字节有界，超过上限时暂停该库新捕获（或关闭门禁），不无限占内存。
- **捕获不阻塞网络。** 上传失败不会让 20 ms tick 卡在 S3 调用上；失败页保留在 staged / 重试队列，未读 WAL 与 staged/未提交字节共同决定门禁 pending。`--tick-interval-ms`、`--flush-interval-ms` 语义保留，但 S3 的 flush 在 worker 中执行。
- **全局速率控制**：`--s3-max-requests-per-sec`（可选令牌桶）与并发上限避免 22 个库同时 flush 触发 429/限流；重试使用指数退避 + 抖动（如 250 ms 起，上限 30 s，最多 5–8 次），退避期间保持 pending。

### 6.2 一次 flush 的提交协议

设当前缓存的已提交状态为 `S`（`revision=r`, `seq=s`, ETag `E`），staged map 含页集合 `P`、`db_size` 更新：

1. **租约检查**：本地租约状态必须为有效且不处于 `uncertain`；若已知被 fence，直接返回 `ERR_FENCED`。
2. **生成 patch**：`seq' = s + 1`；沿用 `encode_delta_segment` 生成 `DSDELTA1`（跳过锁页；`db_size` 取 staged 值或 `S.db_size`）；计算 SHA-256 与大小；key = `<db-prefix>/patches/p-<seq':016>-<sha256>.dsp`。若单个事务超过 `max_delta_bytes/max_delta_pages`，仍按提交边界整笔进入一个 patch（沿用现有行为）；仅当 patch 超过单 PUT 上限（如 >5 GiB）才用多段上传并在完成前不推进指针（极端情形，见 [`s3-implementation-notes.md`](s3-implementation-notes.md) §13 内存限制）。
3. **上传不可变 patch**：`put_create(key, bytes, sha256)`（`If-None-Match: *`）。
   - 成功：记录 PUT 结果（ETag 仅作对象存在标识，不作内容校验）。
   - `PreconditionFailed`（key 已存在）：`stat`/`get` 核对大小与 SHA-256；一致则继续（重试幂等），不一致按永久错误处理（哈希碰撞/被篡改）。
   - `Ambiguous`：`stat`/`get` 核对；存在且一致则继续；不存在则按退避重试上传；仍无法确认则保持 staged 并上报，不推进指针。
4. **条件写状态（提交点）**：构造 `S'`：`revision=r+1`、`seq=s+1`、`base` 不变、`patches` 追加新引用、`lease_generation` 为当前代次、必要时把已达阈值的旧引用保留到 `retired`（快照续期时处理）。发出 `put_if_match("state.json", S', ETag E, sha256(S'))`。
5. **处理结果**：
   - 成功：更新内存状态 `S'` 与 ETag；更新本地缓存（应用 P、更新 meta，按需 fsync）；清空 staged；计数 `patches_written/patch_bytes/state_writes` 与 `seq` 推进；触发快照续期/GC 检查。
   - `PreconditionFailed` / `NotFound` / `Ambiguous`：进入**核对流程**——`GET state.json`（带重试）与 `GET lease.json`：
     - 若 `state.json` 已是 `seq'` 且 `patches` 尾部引用同一 patch `sha256`，且 `lease_generation` 为当前代次 → 视为提交成功（响应丢失场景），按成功收尾；
     - 若 `lease.json` 的 `token`/`generation` 已变化或租约已过期且被接管 → 标记 `fenced`（`owner_changed`/`lease_expired`），关闭门禁，丢弃 staged（或保留供人工排查但不得再提交），停止发布；
     - 若 `state.json` 的 `revision` 仍为 `r`、ETag 仍为 `E` 且租约仍属于本进程 → 视为未提交，按退避重试步骤 4（patch 对象已存在，幂等）；
     - 其他变化（如另一个属主的屏障或提交）→ 视为冲突/过期写者；重新读取状态，按新 `state.revision` 重建本地缓存并 ReSync，不盲目覆盖。
6. **重试不产生重复变更**：同一 patch 对象可重试上传；同一逻辑提交在 `seq'` 上只会被 `state.json` 的 CAS 接受一次。若 CAS 失败后同一批 staged 需要换新 `seq`，旧 patch 成为孤儿并由 GC 清理。

### 6.3 快照续期（compaction）

触发条件（任一）：`patches.len() >= max_chain_patches`（默认 64）、`sum(patch.size) >= max_chain_bytes`（默认 64 MiB）、`base.created_at_ms` 超过 `snapshot_max_age_ms`（默认 24 h；无该字段的旧状态只按链阈值触发）。由上传 worker 串行执行，不阻塞捕获：

1. 确认本地缓存与当前 `state.revision` 一致（否则先从 S3 重建）；以缓存文件为当前已提交状态的全量视图（`seq` 不变）。
2. 可选对缓存副本做 SQLite `quick_check`（或按配置跳过），校验页大小、文件大小与 `db_size`。
3. 以流式多段上传生成新对象 `snapshots/s-<seq:016>-<sha256>.db`（校验大小；`If-None-Match: *`；失败/中断必须 abort 多段上传）。上传完成后 `stat` 核对大小；SHA-256 在流式读取时计算并记录。
4. `put_if_match("state.json", S_snap, E)`：`base = 新快照引用`、`patches = []`、`seq` 不变、`revision = r+1`、`retired` 追加旧 base 与旧 patches（`eligible_after_ms = now + gc_grace_ms`）；`lease_generation` 当前代次。成功即新基线可见，旧引用进入宽限期；失败按 §6.2 步骤 5 的核对流程处理（结果不确定时先读状态；若新 base 未被引用则对象为孤儿）。
5. 快照续期本身不改变 SQLite 数据；期间到达的新 WAL 页继续进入 staged，续期提交后再以 `seq+1` 刷出。若续期占用 worker 较久，WAL 仍由捕获侧读取并由门禁反映 pending。

> 与 PVC 的区别：PVC 保持单文件 `snapshot.db` 原地应用、零 compaction；S3 用不可变 base + patch 链 + 定期新 base 达到相同的恢复语义与有界链长度。Litestream 的 L1–L3 多级合并在首期不实现：单个 patch ≤1 MiB、链 ≤64 MiB 时，恢复额外下载量有限，先避免多级元数据与合并校验复杂度。

### 6.4 Seed、重置与冲突

- `seed --s3-url ... --snapshot FILE`：先在 prefix 上获取根租约（或确认无活跃租约；有活跃租约则等待/失败）；若 `state.json` 已存在则拒绝覆盖（`--force` 才允许，且显式生成新 base 作为 `seq=0`，旧引用进入 `retired` 并告警）。流式上传 base 快照对象（若源有非空 `-wal` 仍按现有行为告警）；`put_create("state.json", S0)`，`base.seq=0`、`patches=[]`、`revision=1`、`lease_generation` 当前代次；写 `policy.json`。释放租约。
- `run` 首次启动：prefix 无 `state.json` 且本地热库存在时，按现有 single-bootstrap/多 agent 行为自动 seed（上传当前主库为 base，`seq=0`），然后从 WAL 头开始捕获；本地不存在且无 remote state 时按现有规则失败/等待（多 agent 模式持续发现）。
- 本地库重建/冲突：若 local DB 在 sidecar 运行期间新出现而对应 S3 `state.json` 已存在，且该库不是本进程 seed/restore 出来的（例如 list 曾漏掉、`emptyDir` 被清空后应用新建空库），**不得**直接把空库/新库当作最新状态覆盖远端：标记 `ERR_DB_CONFLICT` / `discover_failed`，告警并跳过，要求操作者先恢复或显式处理。S3 的强一致（AWS S3）降低但不等同于消除该风险；以本检查作为防御。

## 7. 租约、fencing 与一致性边界

这一节列出必须实现且必须有测试覆盖的防御边界。

1. **条件写能力必须存在。** 启动探测 `If-None-Match: *` 创建、`If-Match` 更新、普通读/写/删除、range、list、multipart（若可能上传 >5 GiB 或使用流式多段）。探测失败输出明确错误并退出，不启用到无条件写/无条件覆盖的降级路径；PVC 后端不受影响。
2. **单写者不是仅靠租约时钟。** 租约只决定谁应该写；真正的写入次序由 `state.json` 的 `If-Match` CAS 决定。每个状态写入都携带递增 `revision` 与当前 `lease_generation`；新属主接管后对每个库做一次“同数据、新 generation”屏障写（或首次 flush 时一并写入），使旧属主缓存的 ETag 失效。旧属主所有后续 CAS 失败；旧属主已上传的 patch/base 对象因不可变且未被引用而不会生效。
3. **租约释放与过期语义。** 释放用 `PUT If-Match` 写 `expires_at_ms=0`，不依赖条件 DELETE；租约对象存在性不等于持有。续期失败/`412`/`404`/`token` 或 `generation` 不匹配 → `fenced`；已到 `expires_at` 或进入 `uncertain` → 停止提交，门禁关闭，等待人工或重启。`--takeover` 是显式危险操作，不自动触发。
4. **不确定结果核对。** 对 `state.json`、`lease.json` 的条件写，任何 `Ambiguous`（超时、连接重置、5xx、无法解析的响应）都先重新读取对象并按“是否已是本请求结果”判断；只有确认未提交时才重试。禁止通用重试层在未核对的情况下重放条件写（见 [`s3-implementation-notes.md`](s3-implementation-notes.md) §11.2）。对 `CompleteMultipartUpload` 的不确定结果同理：先 `HEAD`/`GET` 目标对象核对大小与 SHA-256，再决定是否重传。
5. **内容完整性。** 每个快照与 patch 在 `state.json` 中记录 64 位十六进制 SHA-256 与大小；写入时在流上计算，读取/恢复时重算并比对；`.dsp` 再校验 IEEE CRC-32、`DELTA_MAGIC`/version/page_size/page_count/db_size、页号严格升序、记录长度精确。ETag 不当作内容哈希（多段上传、SSE-KMS 等场景的 ETag 语义不同），也不作为唯一完整性依据。S3 提供方 checksum 头（可用时）只作为传输层附加校验。
6. **连续性与 fail closed。** `state.json` 的 `base.seq + 1..=seq` 必须与 `patches[].seq` 严格连续；恢复遇缺口、重复、乱序、页大小不符、最终大小不等于 `db_size`、哈希/CRC 不匹配、SQLite 头不合法、对象 key 越界时立即失败，保留原目标文件不动。
7. **SQLite 锁页。** 对任意页大小，锁页页号是 `0x40000000 / page_size + 1`（4K: 262145，8K: 131073，16K: 65537，32K: 32769）。编码 patch/快照续期读取页与恢复应用页时跳过锁页；锁页不承载用户数据，包含的是临时锁字节。测试覆盖每种受支持页大小的页号计算，并在大于 1 GiB 的稀疏库上覆盖页迭代跳过（可选集成用例）。
8. **WAL 链重置与本地库边界。** sidecar 不持有 SQLite 长读事务来阻止 checkpoint，因此应用/其他连接可能 checkpoint/截断/复用/删除 WAL（与现有 PVC 形态 B 相同）。S3 后端在首次捕获与每次链重置时，对“本地热库主文件 vs 缓存中的已提交状态”做页级 ReSync，把未发布页以新 patch 发布；若本地库已被删除或重置，则 S3 的已提交状态是唯一可恢复基线，最后一次已提交 state 之后的本地写入会丢失（RPO 语义同现有形态 B）。建议高写入应用设置 `wal_autocheckpoint=0` 并控制 checkpoint 时机；这一建议与 Litestream 一致。
9. **门禁与观测。** `pending_bytes` = 未读 WAL 字节 + staged 估算字节 + 上传队列/在途未提交字节 + `resync_pending` 估算；只有 CAS 提交成功才归零。上传失败不静默：计入 `counters.upload_errors`、`status.last_error`、stderr 事件；持续 `--sync-stall-timeout-ms` 后门禁关闭。`ping`、`gate`、HTTP `/ready`/`/live` 只读内存快照，绝不访问 S3 或取 publisher 锁。
10. **并发与背压。** 每库串行提交；全局并发与请求速率可配；队列按字节有界；队列满时暂停捕获（保留 WAL 未读字节并让门禁反映），或按策略拒绝继续写入本地卷（sidecar 无法阻止应用写本地库，只能通过门禁摘流量）。不无限缓存页；不在网络阻塞期间持有控制面响应。
11. **GC/保留的引用保护。** 只删除 `retired` 中 `eligible_after_ms <= now` 且确认当前 `state.json` 不再引用的对象；孤儿对象仅在其服务端 `Last-Modified` 早于 `orphan_grace_ms`（默认 24 h）且不在当前/retired 引用中时删除。GC 以读取当前状态为前置，删除失败或 list 不完整只重试，不影响正确性；任何情况下保留至少一个完整 base 与其被引用的 patch。`retention=disabled` 时只停止主动删除并打印警告，由桶生命周期策略接管（否则存储无界增长）。
12. **安全。** 凭据只从环境/配置文件/实例角色（如 IRSA）读取，不写入日志、状态或对象；TLS 校验证书（支持自定义 CA 包）；支持 path-style 与自定义 endpoint；建议桶 Block Public Access、SSE（SSE-S3/SSE-KMS）、最小权限前缀（`GetObject`/`PutObject`/`DeleteObject`/`ListBucket`/`AbortMultipartUpload`）；不在对象 key 中放任何秘密；防止 `db-key` 路径穿越（§5.2）。启用桶版本/对象锁时需验证与条件写组合，并明确生命周期不会删除当前引用。

## 8. 读路径：seed、恢复与冷启动

### 8.1 恢复流程（`restore` 与多 agent 启动自动恢复）

1. 读取 `state.json`（一次 GET；解析并执行 §5.3 校验）；失败则不回退到猜测/列目录拼恢复，直接报错并保留目标。
2. 可选 `--dry-run`：输出 base 与按 seq 排序的 patch 计划（seq、key、size、sha256、pages、updated_at），不下载内容。
3. 目标安全检查：目标路径已存在且非空、或存在 `<target>-wal`/`<target>-shm`/`<target>-journal` 时默认拒绝；`--force` 才允许覆盖并清理边车。目标父目录不可写/磁盘空间不足在下载前报错（可用 `state.db_size + 链大小` 预估）。
4. 写入目标同目录临时文件 `<target>.restore-<pid>.tmp`（`create_new`）；下载 base 与 patches：
   - 支持 range 分段读取与续传：单块约 4–8 MiB，连接空闲/超时约 30 s，重试有限次（3–5 次，250 ms 起退避），从已写偏移继续；任何短读或提前 EOF 必须续传或失败，不能当作完整对象。
   - 可按 `--s3-concurrency` 并行预取后续 patch，但应用顺序严格按 seq。
   - 每个对象校验大小与 SHA-256；base 还需校验 SQLite 文件头与 `page_size`。
5. 按 seq 应用 patch：解码并校验 CRC/字段/页号有序/页大小；`seek + write` 写入临时文件；`pgno == lockPgno` 跳过；按 patch 的 `db_size` 在末尾截断（支持 VACUUM 收缩）；验证最终文件大小等于 `state.db_size`、页对齐。
6. 可选 `--integrity-check quick|full`：用内嵌 SQLite 对临时文件执行 `PRAGMA quick_check` 或 `PRAGMA integrity_check`；失败则不发布目标。
7. `fsync` 临时文件 → `rename` 到目标（同目录原子）→ 删除目标残留 `-wal`/`-shm` → `fsync` 目标目录；任何中途失败删除临时文件，不留下半成品（`--force` 覆盖前旧文件仍在，直到 rename 成功）。
8. 恢复粒度：每次 `state.json` 提交（每个 flush 或快照续期）是一个可恢复点；`seq`/`revision` 是边界，不能应用半个 patch。首期只恢复最新已提交状态，不做时间点回放。

**租约与在线恢复**：默认 `restore` 像现有 PVC 行为一样获取根租约（若存活 writer 持有则等待/失败），从而不与发布/GC 竞争，并符合“停应用再恢复”的常规流程。可选 `--online`（后续能力）读取一次 `state.json` 后不持租约下载不可变对象，依赖 `gc_grace_ms` 大于恢复耗时；若无法保证宽限期，必须使用持租约模式。多 agent 启动自动恢复发生在本 sidecar 已持根租约期间。

### 8.2 Seed

- 流程与保护见 §6.4。`seed` 必须确认没有活跃租约（等待或失败），或获取租约完成写入后释放；prefix 已有 `state.json` 时拒绝（除非 `--force` 并告警）。

### 8.3 多 agent 启动恢复

- 启动时先列 `<prefix>/dbs/` 前缀（分页处理 `IsTruncated`/continuation token）得到持久化库集合；对每个本地缺失的库调用 §8.1 恢复。list 失败或返回不一致时，不删除/不覆盖任何远端对象；已存在本地库的库仍按 state 打开。
- 恢复并发受 `--s3-concurrency` 限制；大库（如 421 MB）的下载时间应计入启动时间与 `terminationGracePeriodSeconds` 之外的 readiness 预算。侧车可在恢复完成前提供 `/live` 200 但 `/ready` 应反映未就绪（或按现有启动顺序在初始化完成后才开放控制面；以不谎报可用为准）。
- 发现本地库在运行期新出现时的冲突防御见 §6.4。

## 9. 多 agent、门禁、控制面与部署

- CLI 建议新增（命名可在实现时最终确定）：
  - 单库：`--s3-url s3://bucket/prefix`（与 `--durable-dir` 互斥）；
  - 多 agent：`--s3-root s3://bucket/prefix`（与 `--durable-root` 互斥）；
  - 通用：`--s3-endpoint URL`、`--s3-region`、`--s3-force-path-style` / `--s3-virtual-host-style`、`--s3-cache-dir DIR`、`--s3-connect-timeout-ms`、`--s3-request-timeout-ms`、`--s3-max-retries`、`--s3-concurrency`、`--s3-part-size-mb`、`--s3-storage-class`、`--s3-sse`/`--s3-kms-key-id`、`--s3-ca-bundle`；凭据走环境/实例角色/`AWS_PROFILE`，不接受命令行明文密钥。
  - 策略：S3 模式默认 `--flush-interval-ms 1000`、`--max-pages 256`、`--max-bytes 1048576`、`--max-chain-patches 64`、`--max-chain-bytes 67108864`、`--snapshot-max-age-ms 86400000`、`--gc-grace-ms 3600000`、`--orphan-grace-ms 86400000`、`--ttl-ms 30000`；CLI 显式值优先于 S3 默认，`policy.json` 与现有优先级一致。
- 控制面命令与 JSON 形状保持兼容：`status|ping|gate|flush|pause|resume|stop|drain`。
  - `status` 增加 `backend`（`fs`/`s3`，不包含凭据）、`state.revision`/`state.seq`/`lease_generation`、`upload`（队列字节、在途、最近成功/失败、重试次数、最后错误码/消息、最近 ETag 摘要）、`cache`（路径、是否有效、大小）、`gc` 摘要；多 agent 每库字段一致，聚合 gate 规则不变。
  - `ping`/`gate`/HTTP 探针仍读无锁内存快照；`flush` 请求上传队列排空并 CAS 完成（客户端超时应覆盖 S3 重试）；`stop`/`drain` 在预算内完成最终排空 + flush + 释放租约，超时则返回 `final_flush_ok=false` 并按规则处理租约（不谎报 committed）。
- 门禁：每库 pending 包含未读 WAL + staged + 队列/在途未提交 + `resync_pending`；发布失败、租约 `fenced`/`uncertain`、超过 `--sync-stall-timeout-ms` 都会关闭 `/ready`；零库/零写入保持 open 的现有语义不变。
- Kubernetes 部署：不再需要 `durable` PVC；`/hot`（本地热库）、`/cache`（本地缓存，建议与 `/hot` 同节点本地盘）与控制 socket 用 `emptyDir`；挂载 ServiceAccount/云凭据（如 IRSA）并允许到 endpoint 的 egress；`terminationGracePeriodSeconds` ≥ drain + finish 预算 + 最大在途多段上传收尾时间；镜像需要包含 S3 构建特性（或独立二进制），启动前探测失败应让 Pod CrashLoop 并暴露明确日志。主容器 readiness 继续指向 sidecar `/ready`。

## 10. S3 兼容性、成本与数据保证

### 10.1 S3-compatible 兼容矩阵与探测

| 提供方/类别 | 已知差异（来自 Litestream 兼容文档与公开资料，落地前需实测） | 本设计处理 |
|---|---|---|
| AWS S3 | 条件写（`If-None-Match: *`/`If-Match`）支持；读后写/列强一致；默认 checksum 行为可能触发 `aws-chunked` | 基准目标；启用校验关闭/按提供方配置；对象 key 不含特殊字符 |
| MinIO | 强制条件写 PUT 可用；**忽略 `DELETE` 的 `If-Match`**；通常要求 path-style | 释放租约用条件 PUT 过期记录；启动探测 `If-Match` PUT；默认 path-style 可配置 |
| Cloudflare R2 | 自定义 endpoint/region `auto`；多段并发建议 ≤2；对可选 checksum/trailer 有兼容问题 | 并发可调；checksum 行为按探测/配置；避免依赖任意 `If-None-Match` ETag |
| Backblaze B2 | 需要签名 payload、path-style；Object Lock 桶要求 Content-MD5（单段） | 配置开关 + 能力探测；首期不依赖 Object Lock |
| DigitalOcean Spaces / Hetzner / Scaleway / Garage / OSS/COS 等 | `aws-chunked`、签名字段、带引号 ETag、Content-Length、region 等差异 | 显式 endpoint/region/path-style；ETag 规范化（去引号）再用于 `If-Match` 前按提供方验证；逐家探测 |
| 不支持条件写的 S3-compatible | 无法安全实现租约与提交点 CAS | **fail closed**，拒绝启动 S3 后端；继续使用 PVC 后端 |

启动探测应使用本 prefix 下专用探测 key（随机后缀，完成后删除），确认：`put_create` 首次成功、第二次返回可识别的 `PreconditionFailed`、`put_if_match` 用错误 ETag 失败、用正确 ETag 成功、`stat`/range 读取正确、list 可用（仅告警，不阻断正确性）。探测失败不得留下最终 URL 的误配置状态。

### 10.2 请求量、成本与延迟

S3 的每次 flush 至少 2 次 PUT（patch 对象 + `state.json` CAS）；租约续期约每 `ttl/3` 一次 PUT；无写入时不产生 flush；恢复按对象数与大小产生 GET。以 AWS S3 Standard 的 PUT 约 $0.005/1000 次为例（价格随区域/档位变化，以账单为准）：

| 场景 | 请求估算 | 月度 PUT 费用量级 |
|---|---|---|
| 单活跃库，1 s flush（每 flush 2 PUT） | 172,800 PUT/天 | 约 $26/月 |
| 单活跃库，5 s flush | 34,560 PUT/天 | 约 $5.2/月 |
| 单库租约续期（30 s TTL，10 s 续期） | 8,640 PUT/天 | 约 $1.3/月 |
| 22 个库全部 1 s flush | 3,801,600 PUT/天 | 约 $570/月 |
| 22 个库全部 5 s flush | 760,320 PUT/天 | 约 $114/月 |

- 这解释了 S3 模式把 flush 默认值从 100 ms 提高到 1 s：100 ms flush 的每库 PUT 成本约为 1 s 的 10 倍，且无助于降低 S3 PUT 延迟本身。实际 OpenClaw 多库中大部分时间只有少数库有写入（`state/openclaw.sqlite` 与当前活跃 agent），空闲库不产生 flush；仍应观测实际 dirty 库数量并按预算设置 flush 间隔/请求限速。
- 快照续期每次上传整库（如 421 MB）产生多段上传 PUT/GET/存储成本；链阈值与 `snapshot_max_age_ms` 是恢复时间与请求成本的旋钮。恢复读取整库 + 链内 patch；首期不做 Litestream 式多级压缩的额外请求。
- 延迟：同区域 S3 PUT 的时间尺度通常是数十到数百毫秒（随提供方/网络变化），因此捕获 tick 与上传线程必须解耦；`publish` 延迟直接进入 RPO 上界（未实测）。跨区域/公网/代理会显著放大，建议同区域 endpoint/VPC endpoint。

### 10.3 数据保证与 RPO（设计目标，未实测）

- 已提交 = `state.json` CAS 成功；之后即使 sidecar/节点立即崩溃，恢复读取到的对象（不可变、带 SHA-256）仍在 S3。CAS 之前的 staged/WAL 页可能丢失于 Pod 删除或节点丢失；存在积压时，丢失范围可超过一个 flush 窗口，取决于 WAL/本地库保留与上传吞吐。
- 本地 `WAL + synchronous=NORMAL` 的断电丢失边界沿用现有 `docs/data-guarantees.md`；S3 后端不改变本地 SQLite 的提交语义。S3 提供方自身的持久性/一致性由其 SLA 决定，S3-compatible 实现需单独验证。
- 未验证前不给 S3 后端的具体 RPO 毫秒承诺；验收时应在目标提供方/区域用真实负载测量 `commit -> state CAS 返回` 尾部、上传停滞恢复、以及 22 库多 agent 场景的门禁行为。
