# S3 持久化后端：k3s MinIO 验证实验

[English](../s3-k3s-lab.md) | **简体中文**

> 状态（2026-12-29）：实验已完成并记录实测结果。设计与协议见 [`s3-object-store.md`](s3-object-store.md)；逐步实测记录见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26，原始数据见 [`../../examples/k8s/results/s3-minio-k3s-20261229.json`](../../examples/k8s/results/s3-minio-k3s-20261229.json)；后续工作见 [`roadmap.md`](roadmap.md)。

## 1. 目标

在真实 k3s 集群上把 S3 协议全链路走一遍（能力探测、seed、WAL 捕获、`state.json` 条件 CAS、租约续期、上传停滞门禁关闭/恢复、无热库崩溃后的 restore + `integrity_check`），同时不产生云账单。

## 2. 推荐实验环境（k3s 内单副本 MinIO）

- **拓扑**：在 k3s 默认 `local-path` StorageClass 上放一个 **1 GiB PVC** 的单副本 MinIO（`minio/minio`，复现时固定 tag/digest）；只暴露 ClusterIP Service，不用 Ingress/LoadBalancer；一个实验 Pod 内运行极简 Python SQLite 写入器和带 `--features s3` 的 `netvfs-sidecar`；`/hot`（热库 + WAL）与 `/cache` 用 `emptyDir`，删除 Pod 即模拟热存储丢失。**增量成本**：约 128 MiB 内存 request / 256 MiB limit、50m CPU request、1 GiB 本地盘；无托管服务与出网费用。
- **清单与驱动脚本**：[`examples/k8s/s3-minio-k3s.yaml`](../../examples/k8s/s3-minio-k3s.yaml) 与 [`scripts/s3-k3s-check.sh`](../../scripts/s3-k3s-check.sh) 已实现该实验。先在节点构建并导入镜像：
  ```bash
  docker build -t netvfs-sidecar:s3 sidecar
  docker save netvfs-sidecar:s3 | sudo k3s ctr images import -
  scripts/s3-k3s-check.sh            # CLEANUP=1 时结束后删除 namespace
  ```
- **脚本验证内容**：sidecar 启动能力探测在端点不满足条件写时 fail closed；远端 prefix 为空时单库 `run` 从 `/hot/app.db` 自动 seed；持续 WAL 写入经 `ctl flush` 提交到 S3（`status.backend == "s3"`）；将 MinIO 缩到 0 副本后应用继续写，超过 `--sync-stall-timeout-ms` 后 `/ready` 返回 **503**；MinIO 恢复 1 副本后续期与重试上传恢复，`/ready` 回到 **200** 且 `seq` 继续推进；最后记录行数、`ctl flush`、强删 Pod（`/hot` 与 `/cache` 均丢失），启动全新 Pod 执行 `restore --integrity-check quick --takeover`，校验恢复后的行数与 `integrity_check=ok`。
- **注意事项**：实验中明文凭据与集群内 HTTP 是有意为之（一次性 namespace）；若集群无法接受 Docker Hub `latest` 漂移，固定 MinIO 镜像 tag/digest；节点 containerd 需提前有实验镜像或本地 registry；MinIO 签名需 `--s3-region us-east-1`；故障注入阶段约需 10–40 s（停滞超时 + 重试退避）。用 `kubectl -n netvfs-s3-lab logs pod/s3-lab -c sidecar` 与 `ctl status` 观察 upload/gc/lease 计数与门禁时序。多 agent 验证可复用同一 MinIO，改 `--s3-root` 并增加多库写入器，请求/对象模型相同。
- **可选的真实提供方低成本冒烟**：Cloudflare R2 免费额度（撰写时为每月 10 GB 存储、100 万次 Class A、1000 万次 Class B，出网免费——以当前官方条款为准）适合作为第二个端点。创建私有桶，传 `--s3-endpoint https://<account-id>.r2.cloudflarestorage.com --s3-region auto`，凭据通过环境变量/Secret 注入，并保持**启动探测**启用：若 R2 或任意 S3-compatible 存储不满足 `If-None-Match`/`If-Match` 能力检查，sidecar 会拒绝启动而不是降级。保持 `--flush-interval-ms` ≥1000，关注 `status.upload`/`status.lease` 计数，并按免费请求额度评估 base 续期阈值；正常 flush 路径约每次 2 个 PUT（patch + state）加每 `ttl/3` 一次租约续期。集群内 MinIO 仍是零成本默认方案；R2 用于额外验证真实托管端点的 TLS、ETag 引号、checksum 行为。

## 3. 实测结果（2026-12-29，单库，k3s）

- **环境与镜像**：在 Ubuntu k3s 控制面节点 `extvdiadmin-vmware-virtual-platform`（k8s `v1.30.5+k3s1`，Docker 29.6.1）用 `netvfs-sidecar:s3`（image `sha256:02506943…e3185c`，二进制 SHA-256 `b0eb09e0…0c4c2e`，11,213,872 B）跑通 `scripts/s3-k3s-check.sh`。
- **实验修复**：修复了两处实验设施问题：`s3-lab` 增加 `wait-bucket` init 容器（`minio/mc` 等桶可访问后才启动 sidecar，否则能力探测连接失败会按 fail closed 退出 2）；`scripts/s3-k3s-check.sh` 把 `wait_gate` 的 `local` 声明拆行以兼容 `set -u`。
- **关键结果**：初始 `ctl flush` 到 `seq=3`、`state.patch_count=3`、`upload.patches_uploaded=3`、`cache.valid=true`；MinIO 缩到 0 副本后 `/ready` **503**、门禁 `sync_stalled`、`pending_bytes=69772`、`staged_bytes=53336`、`inflight_bytes=16436`；MinIO 恢复后 `/ready` **200**、`ctl flush` 到 `seq=8`、`upload.failures=3`/`retries=3`、`lease.renewals=1`；强删 Pod 前 112 行，全新 Pod `restore --integrity-check quick --takeover` 返回 `ok=true`、`bytes=126976`、`patches_applied=11`、`state.seq=11`，`rows=115 expected_min=112 integrity=ok`。
- **范围**：验证单库、单写入器、合成 Python 负载，覆盖能力探测（端点不可达时 fail closed）、空远端自动 seed、WAL 捕获与 `state.json` CAS、租约续期、上传停滞门禁 503/恢复、无本地热库的 restore 与 `integrity_check`；未覆盖基线续期与 GC 删除（链长到 11 个 patch < 64）、真实 OpenClaw Gateway、多 agent 22 库、真实托管 S3 端点、TLS、跨区域延迟、断电或 SIGKILL 注入、并发接管竞争。
- **清理**：实验 namespace、PVC（local-path PV 随 PVC 删除）、宿主机 Docker/containerd 实验镜像和 `/tmp` 临时文件在验证后清理。

完整逐步数据见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26 与 [`../../examples/k8s/results/s3-minio-k3s-20261229.json`](../../examples/k8s/results/s3-minio-k3s-20261229.json)。
