# 后续规划

[English](../roadmap.md) | **简体中文**

> 状态（2026-12-29）：本页记录可选 S3 持久化后端（`8ad25fb`，v0.2.8+）及其 k3s MinIO 验证（`validation-report.md` §26）之后的后续工作。这里列出的都是计划而非已实现能力；每项在改动默认 PVC 协议前都需要单独设计评审。

## 1. 已落地基线

- 非默认 Cargo feature `s3` 下的可选 S3 / S3-compatible 持久化后端：不可变 `.dsp` patch 对象、不可变全量快照、`state.json` 条件写提交点、根 `lease.json`、generation fencing、引用保护 GC、本地缓存/ReSync 与多 agent 防护。设计见 [`s3-object-store.md`](s3-object-store.md)。
- 2026-12-29 在 k3s MinIO 实验上端到端验证（能力探测、自动 seed、flush/CAS 提交、MinIO 中断与门禁 503、恢复、强删 Pod、全新 Pod restore + `integrity_check=ok`）；见 [`validation-report.md`](validation-report.md) §26。
- 实验清单 `examples/k8s/s3-minio-k3s.yaml` 增加 `wait-bucket` init 容器等待桶就绪；`scripts/s3-k3s-check.sh` 可在 `set -u` 下运行。

## 2. 下一步：S3 增量碎片化与 GlideFS 式扁平化

**问题。** 当前 S3 写路径是每次 flush 一个 `.dsp` 对象的扁平链，加上周期性整库基线续期（`s3-object-store.md` §6.2–§6.3）：

- 每次 flush 上传一个 patch 对象，为每个变更页保存完整的 4 KiB 页；同一批热页被反复改写时，相同页字节在多个对象中重复存在，直到对象退役。
- `state.json` 默认用 64 个 patch / 64 MiB / 24 h 限制链长。触及任一阈值就上传一份完整的新快照（多段上传），421 MB 的库即使只改了少量页也要重传全部 421 MB。
- 恢复需要下载 base 与链上的每一个 patch；对象数和链深随写入速率增长，长链同时抬高恢复时间与 GET 成本。
- delta patch 中已失效/被覆盖的页负载会一直保留到整库续期；GC 只删除不再被引用的对象。

**参考：GlideFS 的 pack 累积与压实（“扁平化”）。** GlideFS（beyondoss/glidefs，`ARCHITECTURE.md`，2026-12-29 查阅）用按固定 chunk 聚合的 pack 与内联压实来应对 S3 对象不可变：

| GlideFS 机制 | 作用 |
|---|---|
| 按 chunk 组织 pack | 每次 flush 为每个脏 chunk 上传一个 pack（数据 chunk 128 MiB、块 128 KiB），并把 pack ID 追加进 manifest（`chunk_idx -> [pack_id, ...]`，最新在尾部） |
| 追加式累积 | 覆盖写同一块只会追加新 pack；旧 pack 仍被引用，直到压实把它移出 manifest |
| 内联压实（“扁平化”） | flush 后若某 chunk 的 pack 数超过阈值（`DEFAULT_COMPACTION_THRESHOLD` 默认 16）或失效条目比例超过 50%，就把这些 delta pack 合并成一个 base pack：按偏移取最新条目，丢弃被覆盖/空条目，用 range 读拉取存活块，再流式上传一个 pack |
| manifest CAS | 通过一次条件写把 manifest 中的旧 pack ID 替换为新 pack ID；旧 pack 变成无引用对象，超过宽限期后由 GC 删除 |
| 自描述 pack | 每个 pack 自带尾部索引，可按 range 读取存活块而无需下载整个 pack；块级使用 BLAKE3 哈希与 zstd 压缩 |

**对 sqlite-netvfs 的方向（未实现）。** 在保留现有扁平 patch 链作为兼容格式的前提下，为 S3 增加可选的 GlideFS 式扁平化存储形态：

1. 把 SQLite 页空间切成固定逻辑 chunk（候选 256 KiB–4 MiB，可配置；必须跳过 SQLite 锁页）。每个不可变 chunk pack 带一个小型尾部索引（`pgno -> offset/length/hash`）；`state.json` 沿用 manifest 语义，记录每个 chunk 对应的 pack 列表，并保留现有 `revision`/`seq`/lease_generation 等 CAS 字段。
2. 每次 flush 只对脏 chunk 各追加一个 delta pack，替代全局 patch 对象；反复覆盖写表现为 pack 追加，正常路径不再整库重写。
3. chunk 的 pack 数超过阈值（可复用 GlideFS 默认 16）或失效条目比例超过 50% 时触发扁平化/压实：按“最新优先”从该 chunk 的 pack 中合并存活页（借助尾部索引做 range/局部读取），流式上传一个 base pack 并通过 manifest CAS 切换；旧 pack 进入 `retired`，GC 在宽限期后删除。全部页面都已失效的 chunk 无需上传新 pack。
4. 恢复成本按 chunk 数与每 chunk 的存活 pack 数约束，替代全局 64 MiB 链限制；压缩（zstd）与页哈希去重可作为第二步，在扁平化路径验证后再借鉴 GlideFS 的块级去重/压缩。
5. 保持现有保证：不可变对象带 SHA-256、`.dsp`/pack 校验、条件写 `state.json` 作为唯一提交点、generation fencing、能力探测 fail closed、GC 宽限期，以及默认 PVC `durableDir` 协议不变。已有 `snapshots/` + `patches/`（schema 2）保持可读；新形态应使用独立 schema 与显式开关。

**验收与待决问题。**

- 在覆盖写密集负载与 421 MB 级数据库上，对比当前链每次写入的上传字节、对象数、恢复 GET 次数/时间与基线续期频率。
- 验证多种页大小、VACUUM 收缩（`db_size` 减小）、WAL 链重置/ReSync、撕裂/CRC 失败、条件写冲突与 GC 竞态；恢复后仍须 `PRAGMA integrity_check=ok`。
- 需决定 chunk 大小（range 读取局部性与 pack/对象数量的权衡）、扁平化是在 flush 后内联执行（如 GlideFS）还是复用现有上传 worker，以及 pack 压缩/去重与页校验的配合方式。
- 替换或补充当前 S3 schema 前需要独立设计评审与数据；在此之前，每次 flush 一个 patch 的现有链仍是 S3 默认格式。

## 3. 其他后续候选

- **S3 请求预算与恢复吞吐**（`s3-object-store.md` §12.4）：`--s3-max-requests-per-sec` 全局令牌桶/进程级并发上限、恢复时并行预取 patch、续期 base 前的可选 `quick_check`、恢复前磁盘空间预检。
- **保留策略与 PITR**（`s3-object-store.md` §12.1 P4）：不可变历史 manifest、时间点恢复、`restore --online`。
- **分块快照与按需读 VFS**：分块快照对象与按页按需读取，避免整文件冷恢复。
- **形态 B 资源校准**：用实测 RSS/CPU 曲线补全各写负载档位（见 sidecar README 的 limit 推荐值），替代当前按代码缓冲上限推导的估算。
- **嵌入形态 A / handle broker**（`extension-capabilities.md` §3）：多句柄单写者协调仍是真实 Gateway 接入的前提。

## 4. 参考资料

- GlideFS 架构（pack 累积与压实、manifest CAS、GC）：https://github.com/beyondoss/glidefs/blob/main/ARCHITECTURE.md（2026-12-29 查阅）。
- S3 后端设计与残余风险：[`s3-object-store.md`](s3-object-store.md)。
- 验证记录：[`validation-report.md`](validation-report.md) §26。
