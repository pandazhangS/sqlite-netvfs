# Sidecar 资源取值：默认声明与不同写负载下的 limit 推荐值

[English](../sidecar-resource-limits.md) | **简体中文**

> 范围（2026-12-29）：形态 B sidecar 在 PVC 与可选 S3 模式下的 Kubernetes 资源起跑值。这些数值**按代码中的缓冲上界与本次验证环境推导，不是 RSS 实测**；上线前用 `kubectl top pod` 在目标负载上校准。Kubernetes 清单本身与其他运维说明仍见 [`../../sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)。相关文档：[`s3-object-store.md`](s3-object-store.md)（S3 协议）、[`s3-k3s-lab.md`](s3-k3s-lab.md)（k3s MinIO 验证实验）、[`roadmap.md`](roadmap.md) §6（实测校准后续）。

## 1. 默认资源声明

默认策略（`max_delta_bytes=1 MiB`、`max_delta_pages=256`、20 ms tick、100 ms flush）下的起始值：

| 资源 | Request | Limit | 取值依据 |
|---|---|---|---|
| CPU | `50m` | `500m` | 大部分时间空闲；突发来自页合并、patch 编码与 flush 时的 NFS `fsync` |
| 内存 | `64Mi` | `256Mi` | 默认二进制约 1.4 MiB（S3 构建约 11 MiB），staged 帧/页按 flush 有界；上调 `--max-bytes` 时按 ≥ 4× `max_delta_bytes` + 64 MiB 估算（例如 16 MiB delta 配 512 MiB 限制） |
| 临时存储 | — | `4Mi`（socket 用内存 emptyDir） | sidecar 除控制 socket 外不写本地数据 |
| PVC 容量 | — | ≥ 实时库大小 × 2.2 | 稳态 ≈ 实时库 + 最新 patch；`seed` 复制时会在同目录写临时副本，需约 2× 瞬时空间（421 MB 库 → 约 843 MB 峰值） |

## 2. 不同写负载下的 limit 推荐值

以下为起跑值（Request / Limit），按代码中的缓冲上界与本次验证环境推导，**不是 RSS 实测**；上线前用 `kubectl top pod` 在目标负载上校准。假设 4 KiB 页、默认策略 `max_delta_bytes=1 MiB`、`max_delta_pages=256`、`--tick-interval-ms=20`；未另注时 PVC `--flush-interval-ms=100`、S3 `--flush-interval-ms=1000`。

| 写负载档位 | 典型特征与建议 sidecar 参数 | CPU Request / Limit | 内存 Request / Limit | 取值依据 |
|---|---|---|---|---|
| 空闲 / 低频 | < 1 次提交/秒；≤ 2 个活跃库；小事务；默认 `max_delta_bytes=1 MiB` | `50m` / `250m` | `64Mi` / `192Mi` | 二进制约 11 MiB（S3 构建；PVC release 约 1.4 MiB）；采集/编码瞬时约 2–3× `max_delta_bytes`/库，S3 另加 tokio（2 线程）与 HTTP 客户端余量 |
| 中频 | 1–50 次提交/秒；3–8 个活跃库；普通事务；默认 1 MiB | `100m` / `500m` | `96Mi` / `384Mi` | 每库 stage + 编码 + 在途/重试峰值约 3–4× `max_delta_bytes`；S3 整库续期时多段上传默认 8 MiB × 4 并发，额外预留约 32–64 MiB |
| 高频 / 批量写 | 50–500 次提交/秒或持续 bulk 写；≤ 8 个活跃库；建议 `--max-bytes 4MiB --max-pages 1024`（大事务可到 8–16MiB）；S3 保持 `--flush-interval-ms 1000`，`--s3-part-size-mb 8`、`--s3-concurrency 2–4` | `250m` / `1000m`（PVC 可 `128m` / `512m`） | `256Mi` / `768Mi`（单库 16MiB 时按 ≥ 4×16MiB + 64MiB 基础 + S3 续期余量，建议 512Mi–1GiB） | 上调 `--max-bytes` 后按“进程基础（S3 约 64 MiB，PVC 约 16 MiB）+ 活跃库数 × 4 × `max_delta_bytes` + S3 续期余量（约 64 MiB）”估算；CPU 突发来自 WAL 解析、页合并、SHA-256 与 PVC `fsync` |
| 多 agent（22 库 OpenClaw 形态） | `--agents-root`/`--s3-root`；通常 2–4 个库活跃、偶发 22 库同时写；默认 1 MiB | `100m` / `1000m` | PVC `192Mi` / `768Mi`；S3 `256Mi` / `1Gi` | 每库独立 upload worker 与 staged map；S3 共享一个 store / tokio runtime（2 线程）。按活跃库数 × 每库峰值 + 基础内存估算；默认 22 库同时活跃时约 22×4MiB ≈ 88MiB 缓冲，另加 S3 续期余量 |

## 3. S3 额外存储、续期与请求上限

- S3 额外资源：`--s3-cache-dir` 缓存约等于受管库大小之和；重建时同目录临时文件（`<cache>.db.rebuild-*`）会让单库瞬时 2×；ephemeral-storage 按 `2 × Σ活跃库大小 + 128Mi` 预留并放在本地 SSD/`emptyDir`。`restore` 还需在目标卷上预留约 1× 库大小的临时文件空间（由 restore 容器/卷承担，不在 sidecar 内）。
- S3 续期峰值：421 MB 级库每次续期上传整库（1 MiB 读块、8 MiB part、4 并发），单库内存 limit 建议 ≥ 512Mi；当前每个库的 worker 独立，多个库同时续期会叠加，请错开 `--snapshot-max-age-ms`/`--max-chain-patches` 或按峰值提高 limit。
- 临时存储：PVC 模式只需控制 socket 的 `4Mi` 内存 `emptyDir`；S3 模式见上条。
- S3 模式每库一个串行 upload worker，`--s3-concurrency` 只控制多段上传并发，不是全局请求限速；全局请求预算（roadmap 中的 `--s3-max-requests-per-sec`）尚未实现。

## 4. 校准

以上表格为按代码缓冲上界推导的起跑值。按写负载档位的实测 RSS/CPU 曲线，以及在 PVC 与 S3 上的 `kubectl top pod` 校准，记录在 [`roadmap.md`](roadmap.md) §6；数据落地后更新本页表格。
