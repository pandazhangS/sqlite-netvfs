# S3 对象存储持久化后端：OpenDAL 评估、实现说明与参考来源（§11–§14）

[English](../s3-implementation-notes.md) | **简体中文**

本页是 S3 持久化后端设计增补的第二部分。§1–§10（现状、目标、架构与对象模型、写入与读取路径、租约与 fencing、兼容性、成本与数据保证）见 [`s3-object-store.md`](s3-object-store.md)；章节编号沿用该页。

## 11. OpenDAL 评估

### 11.1 场景需求清单

| 需求 | 级别 | 说明 |
|---|---|---|
| S3 与常见 S3-compatible（自定义 endpoint/region、path-style、TLS/自定义 CA） | 必须 | 目标部署可能不是 AWS |
| 对象 PUT 条件写：`If-None-Match: *` 与 `If-Match: <etag>`，返回新 ETag | 必须 | 租约与 `state.json` CAS 的基础；不能接受“读后无条件写”模拟 |
| GET/HEAD/stat、range 读、流式/多段上传、分页 list、delete | 必须 | 恢复、续传、快照上传、GC、发现 |
| 明确区分条件失败、未找到、暂不可重试与结果不确定 | 必须 | 决定是否重试/核对/关闭门禁（OpenDAL 的 ErrorKind 需再映射） |
| 可配置超时、重试、并发限制、错误分类、日志/指标 | 必须 | 异步网络与 k8s 资源约束 |
| 校验和/完整性钩子（或允许应用层 SHA-256） | 必须 | 对象级端到端校验 |
| 凭据链（环境、profile、实例角色/IRSA/STS AssumeRole）与 SSE 选项 | 期望 | 生产部署便利与安全 |
| 同步（blocking）入口或可控 runtime | 期望 | 当前 sidecar 同步主循环；需要 worker 隔离 |
| MSRV 与依赖/二进制体积可接受 | 硬约束（需决策） | 当前 `rust-version = 1.71`、24 个唯一正常依赖 |
| 其他后端（GCS/Azure/OSS/COS…） | 期望（非必须） | 未来多对象存储可复用 |

### 11.2 OpenDAL 能力与适配性

截至 2026-12-28 的公开版本与文档：

- **能力覆盖**：`services-s3` 覆盖 S3 与 S3-compatible；配置面包含 `endpoint`、`region`、`profile`、AK/SK/session token、STS `role_arn`/`external_id`、容器凭据、SSE（S3/KMS/C）、`default_storage_class`、`enable_virtual_host_style`、ListObjects V1/V2 兼容、`checksum_algorithm`（`crc32c`/`md5`）等。写路径通过 `write_with(...).if_not_exists()` 与 `.if_match(etag)` 提供条件写；`Capability` 暴露支持项，条件未声明时返回 `Unsupported`，不会静默忽略（条件操作规范明文禁止用 `stat` + 无条件写模拟）。读取支持 range/reader；上传支持 Writer（并发多段）；list 支持分页；有 Retry/Timeout/ConcurrentLimit/Logging/Metrics 等层；0.60 提供 `blocking` 特性，但 blocking API 需要捕获并保持一个 Tokio runtime。
- **错误映射**：OpenDAL `ErrorKind` 区分 `ConditionNotMatch`、`NotFound`、`RateLimited`、`Unsupported`、`ConfigInvalid` 等；0.59 引入 `Conflict`。S3 协议细节（429/5xx/超时/断连）仍由适配层映射到 [`s3-object-store.md`](s3-object-store.md) §5.1 的 `Ambiguous`/`Retryable`/`Permanent`，不能直接把 `ConditionNotMatch` 当作确定失败（见下）。
- **S3 条件写边界**：S3 本身只支持 `If-None-Match: *`，不支持任意 ETag 的 `If-None-Match`（OpenDAL issue #7889）；因此“创建”用 `if_not_exists`，“接管/续期/状态更新”用 `if_match(current_etag)`。不同 S3-family 后端的条件写能力并不一致（GCS/Azure 的实现路径不同），能力探测是必需的。
- **OpenDAL 的重试与结果不确定性风险**：issue #8584（针对 `0.59.5`/main，2026-11-21 报告、2026-11-26 关闭）指出：S3 条件写/条件删除/`CompleteMultipartUpload` 在第一次尝试已提交但响应丢失时，通用 `RetryLayer` 会重放并收到 `412`/`404 NoSuchUpload`，从而返回错误的 `ConditionNotMatch`/`NotFound`。这说明即使库声称支持条件写，**本项目的协议层也必须在收到条件失败或不透明错误时读取 `state.json`/`lease.json` 核对**，并且最好对条件写禁用通用自动重试、改由自有层做带核对的退避重试。所用 pinned 版本是否包含修复需在落地时按变更记录与测试确认，不能假定。
- **能力/版本**：当前 crates.io 最新 `opendal 0.60.0`（2026-12-08）MSRV **1.95**；`0.59.x` MSRV 1.91；`0.57/0.56` 1.85；`0.54` 1.82；`0.53` 1.80；`0.52` 1.75。条件写 API 按 changelog：`if_none_match` 写入 `0.50.1`，`if_match` 写入 `0.51.0`；因此**能用于本场景的最低版本至少是 0.51/0.52（MSRV 1.75）**，低于此的 0.45.x 虽 MSRV 1.67 但缺少写条件 API，不能满足租约/CAS 要求。0.59 对 `Metadata`/raw options 有破坏性重写，0.60 又拆分为核心/服务/传输/执行器/图层多个 crate 并调整默认特性（`default-features=false` 时需显式选择 `services-s3`、`blocking`/`executors-tokio`、HTTP transport 等）；必须固定版本、提交 `Cargo.lock` 并记录特性组合。
- **依赖与构建足迹**：在本机用 `cargo tree` 解析（2026-12-28，`default-features=false`，仅 `services-s3` + `blocking` + `tokio/rt-multi-thread`）：OpenDAL `0.60.0` 约 **105 个唯一正常 crate**（`Cargo.lock` 125 个包）；`0.52.0` 约 **127 个**；当前 sidecar 为 **24 个**（`Cargo.lock` 44 个包）。会引入 Tokio、reqwest/hyper、rustls 或 native-tls、quick-xml/XML、签名（reqsign）、futures 等；二进制大小、编译时间、离线 vendoring 与供应链审计成本未在本轮测量，但方向和量级明确。默认特性与 TLS 选择会改变这些数字（例如默认特性可能带入不需要的服务/传输）。
- **许可证**：OpenDAL 为 Apache-2.0，与仓库 MIT 许可的项目集成无冲突（保留 NOTICE/许可文本）。

### 11.3 结论与备选对比

**结论：OpenDAL 可以用于这个场景，适合作为可选 S3/S3-compatible 的传输与对象适配库；它不适合被直接当作提交协议或重试/一致性语义的实现。** 推荐使用方式：

1. **隔离构建。** 以 Cargo feature（如 `s3`）或独立 workspace crate/二进制提供 S3 构建；默认 PVC sidecar 继续保持 MSRV 1.71 与 24 crate 的小依赖树。S3 构建单独声明最低 Rust 版本（若用 0.60.x 为 1.95，若锁定 0.52.x 为 1.75），并在 CI 中分别验证。是否允许 S3 构建提升 MSRV 是产品决策；不允许时不要强行引入 OpenDAL 0.5x+。
2. **固定版本与特性。** 选择包含最新条件写修复的版本（优先 0.60.x；若必须降低 MSRV，锁定 0.52.x 并在自有层规避 #8584 类问题），`default-features=false` 精确选择 `services-s3`、`blocking` 或专用 Tokio runtime，关闭不需要的服务/层。
3. **自有协议层。** 只把 OpenDAL 用于 `get/stat/put/create/conditional put/list/delete/range/multipart` 的传输实现；租约状态机、`state.json` CAS 核对、SHA-256、`.dsp` 校验、重试分类（特别是 `Ambiguous` 核对）、限速/队列、GC 均由本项目掌握。条件写不要交给通用 `RetryLayer` 自动重放。
4. **同步化。** 在上传 worker 内建专用 Tokio runtime（或在 `blocking` API 下保持 runtime 存活）；对外仍暴露同步接口给捕获/控制面。设置连接/请求超时与重试上限，防止 worker 永久挂起。
5. **能力探测与兼容测试。** 启动探测条件写；用 MinIO + AWS S3（若可达）+ 至少一个第三方 S3-compatible 做矩阵验证（ETag 引号、checksum/`aws-chunked`、path-style、多段 aborted、list 分页）。

**备选（若 OpenDAL 的 MSRV/依赖不满足决策）**：

| 选项 | 版本/MSRV（2026-12-28） | 适配点 | 主要代价/限制 |
|---|---|---|---|
| `object_store`（Apache Arrow） | 0.14.3，MSRV 1.95，MIT/Apache-2.0 | S3/GCS/Azure/memory 的对象存储抽象；`PutMode::Create` / `Update(UpdateVersion)` 一等公民；range/multipart/list/retry | 同样要求新 Rust（0.14.2 为 1.85）；服务种类少于 OpenDAL；仍需自有条件写核对与协议层 |
| `aws-sdk-s3`（官方） | 1.167.0，MSRV 1.94.1，Apache-2.0 | S3 语义最完整（条件写、checksum、multipart、凭据链、S3 Express 等），S3-compatible 兼容经验丰富 | 依赖与编译体积最大，AWS 为中心；MSRV 仍远高于 1.71；放在独立 S3 二进制中更合适 |
| `rust-s3` 等轻量客户端 | 需按版本核对 | 体量较小 | 条件写、重试/多段/一致性行为需自行验证与补齐；不建议直接承载租约/CAS 核心路径 |
| 手写 SigV4 + HTTP | — | 依赖最少 | 需自行实现签名、TLS、重试、多段、range/续传、checksum、XML/错误分类；DR 路径风险最高，不推荐 |

若团队决定“只支持 S3，且不希望 async/多服务抽象”，`object_store` 比 OpenDAL 更聚焦；若需要对 AWS S3 行为最完整的覆盖，`aws-sdk-s3` 独立二进制更稳妥；若未来明确要 OSS/COS/OBS/GCS/Azure 多后端，OpenDAL 的抽象价值才充分体现。**在三者之上，[`s3-object-store.md`](s3-object-store.md) §5–§8 的自有协议与防御边界都不变。**

## 12. 实施阶段、代码落点与验证计划

### 12.1 分阶段

| 阶段 | 内容 | 完成标准（建议） |
|---|---|---|
| P0 选型 spike | 用 MinIO（本机/容器）和至少一个真实 S3-compatible 验证 OpenDAL 选定版本的条件写、ETag、range/多段、list、错误分类、MSRV/依赖/二进制体积；对比 `object_store` 的最小原型 | 记录条件写/多段/限流测试结果与依赖/二进制测量；确认 pinned 版本与特性；不合并到发布路径 |
| P1 存储抽象与租约 | 抽取 `DurableStore`/错误分类；`FsStore` 包装现有逻辑并保证 75 项现有测试逐字节通过；实现 S3 适配器 + 能力探测 + `lease.json` 协议 + 假 store 单元测试 | `cargo test --locked` 全过（PVC）；S3 租约/条件写/丢失响应模拟测试全过；默认构建 MSRV/依赖不回归 |
| P2 单库 S3 发布/恢复 | `state.json` schema 2、patch 上传、CAS 提交、结果核对、缓存/ReSync、快照续期、`seed`/`run`/`restore`/`ctl`/门禁、GC/retired；MinIO 端到端 | `seed → 写入 → flush → 崩溃/重启 → restore` 全链路通过；`integrity_check=ok`；注入 CAS 丢响应/412/412 后 404/多段中断/断连/磁盘满；门禁在停滞时关闭、恢复后重新打开 |
| P3 多 agent 与部署 | 多 agent 发现/恢复/冲突防御、根租约、动态新库 seed、状态/计数/事件、S3 参数与默认策略、Docker/K8s 示例与文档更新 | 多 agent（含动态库）在 MinIO 上 22 库形态端到端；缺失本地库自动恢复；list 漏项/本地空库冲突不覆盖远端；资源/请求预算测试 |
| P4 可选增强 | 中间合并 patch（L1 类比）、不可变历史 manifest/PITR、`restore --online`、分块快照对象、按需读 VFS | 单独设计评审与数据；不阻塞 P1–P3 |

### 12.2 代码落点（现有文件，建议）

- 新增 `sidecar/src/store/mod.rs`（`DurableStore`、错误、key 编码、能力探测接口）、`fs.rs`（适配现有 `format.rs`）、`s3.rs`（OpenDAL/备选适配）、`s3_lease.rs`、`s3_state.rs`（schema 2 校验/序列化）、`s3_publisher.rs`、`gc.rs`、`cache.rs`。
- 改造 `sidecar/src/publisher.rs`：把 WAL 捕获/staging 与 durable 提交拆开；PVC 路径继续调用现有函数；新增 S3 publisher 使用同一 `wal.rs`/`format.rs` 编码。
- 改造 `sidecar/src/main.rs`：新增 S3 CLI 参数与互斥检查；`AgentDbDescriptor.durable_dir: PathBuf` 扩展为位置枚举（FS 目录 / S3 前缀 + db-key）；多 agent 发现/恢复/seed 适配；`cmd_seed`/`cmd_restore` 后端分派；控制面/门禁读取 S3 状态。
- `sidecar/src/control.rs`：`Shared`/`status_json` 增加后端、上传队列、缓存与 GC 摘要；保持 `ping`/`gate` 无锁且无 I/O；`stop`/`drain` 等待上传队列完成。
- 不改 `sidecar/src/wal.rs` 的解析语义（除复用与锁页跳过函数外）；不改 `sidecar/src/downgrade.rs`；不改 TS/PVC 协议。

### 12.3 测试与验证清单

- **契约测试**：同一套测试参数化跑 `FsStore`（回归现有语义）与 `S3Store`（MinIO）；覆盖 `put_create`/`put_if_match`/`get`/range/stat/list 分页/delete/multipart abort/能力不支持必须 `Unsupported`。
- **故障注入（假 store 与代理）**：在提交前后注入超时、连接重置、5xx、412、404、重复响应、延迟/限流；验证 [`s3-object-store.md`](s3-object-store.md) §6.2/§7 的核对分支、孤儿清理、租约 barrier、fenced 停止发布与门禁关闭；模拟旧写者与新写者竞争。
- **恢复**：缺口 seq、重复/乱序 seq、哈希/CRC 失败、页大小不符、截断对象、对象缺失、key 越界、目标非空/有边车/`--force`、`--dry-run`、`quick_check`/`integrity_check`、大文件 range 续传、VACUUM 收缩（`db_size` 减小）。
- **SQLite 边界**：4K/8K/16K/32K 页大小的锁页页号单元测试；>1 GiB 稀疏库的页迭代跳过（可选集成）；WAL 链重置/截断/复用/删除后的 ReSync（复用现有 `tests/resync.rs` 场景并迁到 S3 假对象存储）。
- **多 agent**：动态建库 seed、缺失本地库启动批量恢复、list 漏项时的新库冲突拒绝、聚合门禁。
- **端到端（MinIO，至少一个真实 S3-compatible）**：`seed`、`run`、并发提交、`ctl flush`、`sigterm`/`drain`/`stop`、冷重启、`restore` 与 `PRAGMA integrity_check`；记录请求数、上传字节、flush 延迟、恢复时间、门禁时序；与 PVC 相同负载对比对象数/成本。大库用例（例如 421 MB OpenClaw agent 库）验证多段上传/恢复与内存峰值。
- **回归**：现有 sidecar 全部测试（Linux 75 项等）与 TS 驱动测试在 PVC 路径不变；默认构建（无 `s3` feature）的 MSRV 1.71 与 `cargo test --locked` 保持通过；新增 S3 构建单独 CI job 声明所需 Rust 版本与 MinIO 服务。

### 12.4 本轮实现状态与差异

可选 S3 后端已在 `sidecar` 中通过非默认 Cargo feature `s3` 实现（`cargo check/build --features s3`）。默认构建仍保持 Rust 1.71，不引入 OpenDAL、tokio、sha2、reqwest；S3 feature 固定 OpenDAL `=0.52.0`（`default-features = false`，仅 `services-s3` + `executors-tokio`），要求 Rust 1.75+。Dockerfile 与 release 构建启用 `--features s3`，CI 增加 `cargo check --locked --features s3` 编译检查。

- **模块布局**：`store.rs`（`DurableStore`、错误分类、`MemoryStore`）、`s3_store.rs`（OpenDAL 适配与能力/条件写探测）、`s3_state.rs`（schema 2、对象 key、校验）、`s3_io.rs`（带校验下载、range 读、缓存物化）、`s3_lease.rs`（条件写根租约 + 续期线程）、`s3_restore.rs`（`seed`/`restore`）、`s3_gc.rs`（引用保护 GC）、`s3_publisher.rs`（捕获/发布 worker）、`managed.rs`（PVC `Publisher` 与 `S3Publisher` 统一门面）。
- **schema/策略扩展**：`S3BaseRef.created_at_ms` 可选（`serde(default)`）；base 年龄续期以它为准，避免无关状态写入触发续期。`S3Policy` 新增 `gc_interval_ms`（默认 60 s，`--gc-interval-ms 0` 关闭周期 GC）。`retired` 限制为 128 条且序列化 `state.json` ≤64 KiB；被上限丢弃的引用按孤儿对象走 `orphan_grace_ms` 清理。
- **GC 顺序与保护**：先从 `state.json` 的 CAS 中移除符合宽限期的 `retired` 引用，CAS 成功后再删除对应对象；该 CAS 失败时本轮跳过孤儿扫描，避免用过期引用集误删。GC 运行前还会向远端核对根租约仍归本进程所有，不只依赖本地租约缓存。
- **租约续期**：临时续期失败按 1 s 间隔快速重试，不等待完整 `ttl/3`；`OwnerChanged`/`Expired`/`Missing` 仍立即 fence，安全边界到期仍标记 `uncertain`。条件写返回 `Ok` 但缺少 ETag 时会回读对象取得已提交 ETag。
- **冲突/重载与 drain**：`state.json` CAS 冲突触发缓存重载与本地库 ReSync；`drain` 对持续不稳定的 ReSync 设置 256 次上限并返回 `ERR_RESYNC`。Windows 下 `restore` 即使未带 `--force` 也可替换 0 字节目标（非空目标仍需 `--force`）。
- **已实现 CLI**：`seed`/`run`/`restore` 支持 `--s3-url`，多 agent `run` 支持 `--s3-root`，以及 `--s3-endpoint`、`--s3-region`、`--s3-force-path-style`/`--s3-virtual-host-style`、`--s3-cache-dir`、`--s3-connect-timeout-ms`、`--s3-request-timeout-ms`、`--s3-max-retries`、`--s3-concurrency`、`--s3-part-size-mb`、`--s3-storage-class`、`--s3-sse`、`--s3-kms-key-id`、`--s3-checksum-algorithm`、`--s3-ca-bundle` 与 S3 策略参数（`--max-chain-patches`、`--max-chain-bytes`、`--snapshot-max-age-ms`、`--gc-grace-ms`、`--orphan-grace-ms`、`--gc-interval-ms`）。单库 `run` 在远端为空且本地库存在时自动 seed；多 agent 启动时自动恢复缺失本地库，并对运行期新发现但远端已存在的本地库拒绝覆盖。
- **本轮未实现**：`--s3-max-requests-per-sec` 全局令牌桶/进程级请求并发上限（当前每库一个串行上传 worker，`--s3-concurrency` 仅控制多段上传并发）、恢复时并行预取 patch、`restore --online`、续期 base 前的可选 `quick_check`（当前校验大小/页头/SHA-256）、恢复前的磁盘空间预检（后续范围与验收见 [`roadmap.md`](roadmap.md) §3–§5）。快照多段上传因 OpenDAL 0.52 不暴露多段完成阶段的 `If-None-Match`，采用预检查 + 同内容覆盖式多段上传；patch 与 state/lease 仍全部使用条件 PUT。

## 13. 残余风险与未决问题

- **MSRV/依赖规模**：本轮把 S3 构建隔离在 `--features s3` 后并固定 OpenDAL 0.52（Rust 1.75+），默认构建仍保持 Rust 1.71 与 24 个唯一依赖；S3 产物的二进制大小/编译时间/供应链审查仍待 CI 量化。
- **结果不确定的条件写**：OpenDAL #8584 及同类问题需在 pinned 版本上复测；即便库已修复，协议层核对仍是必须的。多段 `CompleteMultipartUpload` 的不确定结果、S3-compatible 的 409/412 语义差异需逐家验证。
- **S3-compatible 条件写支持参差**：不支持的提供方必须 fail closed；需明确部署文档中的支持矩阵，不因配置了 endpoint 就假定兼容。
- **性能与 RPO 未实测**：同区域 PUT 延迟、跨区/代理、22 库并发、快照续期占用、恢复 421 MB 库时间、缓存重建时间；不给出实现前的 RPO 毫秒承诺。存在积压时丢失窗口可超过 flush 间隔。
- **被动 WAL 捕获的固有窗口**：与现有形态 B 相同，sidecar 不阻止应用 checkpoint；链重置靠 ReSync，本地库被删除/覆盖则依赖最后一次 S3 提交。需要部署文档明确建议（`wal_autocheckpoint=0`、sidecar 先启动/后退出、`terminationGracePeriodSeconds`）。
- **本地缓存容量与一致性**：多 agent 缓存总量可能接近总库大小；缓存重建成本；缓存与状态版本校验必须在实现中严格测试。
- **超大事务/超大对象**：现有实现会把超过 `max_delta_bytes/max_delta_pages` 的单个事务整笔编码为一个 patch，可能造成内存峰值；S3 单 PUT 5 GiB/多段约束与内存限制需在 P2 明确上限、流式编码或失败策略。
- **首期只恢复最新状态**：没有 PITR/多级保留；若产品需要时间点恢复，应在 P4 引入 Litestream 式不可变 manifest/TXID 级别与保留策略，届时恢复粒度、GC 和成本模型都要重新设计。
- **list 一致性与发现**：AWS S3 强一致；其他提供方可能较弱。正确性不依赖 list，但多 agent 启动恢复与动态发现需要冲突防护；漏库场景仍需人工/显式处理。
- **加密与合规**：首期依赖 S3 SSE/桶策略；客户端加密、密钥轮转、Object Lock/合规保留未设计。
- **TS 驱动/形态 A**：S3 后端首期只在 Rust sidecar；若未来要在 TS `SnapshotApplyDatabase` 或应用嵌入形态支持 S3，需要单独的异步发布与跨语言协议实现，不能直接复用 PVC 文件 API。

## 14. 参考来源

**Litestream（2026-12 查阅）**

- How it works（LTX/TXID、compaction 层级、恢复连续性、VFS 读副本）：https://litestream.io/how-it-works/
- Tips & Caveats（WAL、`wal_autocheckpoint=0`、数据丢失窗口、边界）：https://litestream.io/tips/
- Command: restore（安全保护、`-dry-run`、`-integrity-check`、follow/`-txid`、恢复粒度）：https://litestream.io/reference/restore/
- Architecture（副本、租约、compaction/retention 摘要）：https://github.com/benbjohnson/litestream/blob/main/docs/ARCHITECTURE.md
- Code Patterns（错误处理、原子文件、条件写/释放模式）：https://github.com/benbjohnson/litestream/blob/main/docs/PATTERNS.md
- SQLite internals（WAL、锁页、checkpoint、`busy_timeout`）：https://github.com/benbjohnson/litestream/blob/main/docs/SQLITE_INTERNALS.md
- Provider compatibility（S3-compatible 差异）：https://github.com/benbjohnson/litestream/blob/main/docs/PROVIDER_COMPATIBILITY.md
- S3 leaser 实现与 `s3lease` best-effort 声明：https://github.com/benbjohnson/litestream/blob/v0.5.11/s3/leaser.go 、https://github.com/benbjohnson/litestream/blob/main/cmd/s3lease/main.go
- Litestream Revamped（CASAAS、generations、VFS 方向）：https://fly.io/blog/litestream-revamped/
- S3 conditional writes 公告：https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes/

**OpenDAL（2026-12 查阅）**

- S3 服务文档（能力、条件写、checksum）：https://opendal.apache.org/docs/rust/opendal/services/struct.S3.html
- 条件操作规范（capability 校验、原子性、错误语义）：https://opendal.apache.org/docs/specifications/conditional-operations/
- Getting started / blocking 与 runtime：https://opendal.apache.org/docs/core/getting-started/
- 版本、MSRV 与特性（crates.io API，2026-12-28）：https://crates.io/crates/opendal
- Issue #7889（S3-family 条件写支持不一致；S3 仅通配符 If-None-Match）：https://github.com/apache/opendal/issues/7889
- Issue #8584（结果不确定的重试导致伪 ConditionNotMatch/NotFound；0.59.5/main）：https://github.com/apache/opendal/issues/8584
- Changelog（条件写 `if_none_match` 0.50.1、`if_match` 0.51.0、条件 DELETE 0.59 等）：https://github.com/apache/opendal/blob/main/CHANGELOG.md

**备选与现状**

- `object_store`（版本/MSRV/许可与 `PutMode`）：https://crates.io/crates/object_store 、https://docs.rs/object_store/latest/object_store/enum.PutMode.html
- `aws-sdk-s3`（版本/MSRV/许可）：https://crates.io/crates/aws-sdk-s3
- 本仓库现有形态 B 与 durable 协议：[`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)、[`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3、[`data-guarantees.md`](data-guarantees.md)
- 增量流与读副本方向：[`deltastream.md`](deltastream.md) §4（Litestream VFS/LTX 读副本作为独立读路径）
