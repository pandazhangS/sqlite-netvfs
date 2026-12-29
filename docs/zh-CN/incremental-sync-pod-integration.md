# 增量同步 Pod 部署前提与接入 Schema

[English](../incremental-sync-pod-integration.md) | **简体中文**

本页说明增量同步（`SnapshotApplySyncDatabase`、`SnapshotApplyDatabase`、`DeltaStreamDatabase`）在 Kubernetes Pod 中的部署前提与落盘协议、形态 B 原生 Rust 发布 sidecar，以及拓扑与文件 Schema（§1–§3）。接入配置 Schema、API 形态、OpenClaw 边界与参考来源（§4–§7）见 [`incremental-sync-integration-schema.md`](incremental-sync-integration-schema.md)。性能与本轮验证数据见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §19–§22。

**分篇。** 本页为 §1–§3（部署形态、前提条件、拓扑与文件 Schema）；§4–§7（接入配置 Schema、API 形态、OpenClaw 边界与参考来源）见 [`incremental-sync-integration-schema.md`](incremental-sync-integration-schema.md)。

## 1. 结论与适用范围

- 增量同步已有两种落地形态：
  - **形态 A**：嵌入属主进程的库（单写者租约、`LeaseHeartbeat`、`PublisherWorkerHost` 与属主进程同生命周期）。
  - **形态 B**：原生 Rust 发布 sidecar（`sidecar/`，`netvfs-sidecar 0.1.0`），独占租约、PVC 上的 `durableDir`、WAL tail、发布与恢复；应用继续用普通本地 SQLite 写热库。详见 §1.3 与 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)。
  形态 C（SQLite owner/broker sidecar）与形态 A 的进程级 handle broker 仍未实现。
- 形态 A 的属主进程通常就是容器主进程（**PID 1**），因此下面这条前提无法绕过：

  > **单 Pod、单属主进程（PID 1）独占 `durableDir` 与 `localPath`；Pod 内所有数据库访问（主线程、worker 线程、子进程）都必须经该属主进程内的同一个 facade 实例复用句柄；PID 1 退出或阻塞时，进程内 worker 一起退出或停摆，由租约 TTL + fencing + 探针重启兜底。**

- 形态 B 把租约/发布/恢复生命周期移到独立容器：应用写普通本地 SQLite（`emptyDir` 上的 `WAL`），sidecar 是 PVC 上 `durableDir` 的唯一写者，运行期间不改动本地库。应用不再是租约属主，可以继续由多线程/子进程打开 SQLite（真实 OpenClaw 二进制即如此）。形态 B 的端到端验证见 §1.3 与 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22。
- 形态 A 适用：单写者 Pod（例如 OpenClaw Gateway 主进程或其它服务主进程），本地热库（`WAL+NORMAL`） + PVC 物化 `snapshot.db` 的增量发布拓扑。
- 形态 A 暂不适用：多进程同时直连同一 `localPath`/`durableDir`；独立进程承担 WAL 捕获/发布；真实 OpenClaw 当前直接由多个 worker 线程/子进程各自打开 state 库的形态（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3 的 P0 多句柄缺口，见 [`extension-capabilities.md`](extension-capabilities.md) §3）。后一类场景在应用可以写本地库而不经 SnapshotApply facade 时，当前答案是形态 B。

### 1.1 三种形态定位（先选形态）

| 形态 | 数据面归属 | 稳定性收益 | 代价 / 现状 | 适用 |
|---|---|---|---|---|
| **A. 嵌入属主进程（当前实现，已验证）** | 主线程写本地热库；同进程 `LeaseHeartbeat` + `PublisherWorkerHost` 负责续租与发布 | 无 IPC，延迟最低；驱动测试与稳定性 harness 已覆盖 | 与属主进程（通常 PID 1）同生共死；Pod 内多线程/子进程各自直开 SQLite 会竞争（[`incremental-sync-integration-schema.md`](incremental-sync-integration-schema.md) §6） | 单进程，或所有 DB 访问统一经同一 facade 的单写者 Pod；首选 |
| **B. Publisher sidecar（Rust 已实现，已验证）** | 应用用普通 SQLite 写本地热库（`emptyDir`）；sidecar 独占 `durableDir`、租约、restore 与发布 | 应用容器重启/升级不换租约、不重做 restore；只有 sidecar 挂 PVC；应用可继续用多线程/多进程/多句柄；sidecar 不需要 Node 运行时；HTTP 同步门禁覆盖多库聚合 | 需多部署和观测一个进程；sidecar 必须在 SQLite checkpoint/截断 WAL 前采到提交；没有应用内写门禁（门禁只影响 readiness/Service）；sidecar 与 NFS 挂起限制共存 | 需要解耦发布/恢复生命周期，或应用由多线程/子进程直接打开 SQLite（如 OpenClaw）；见 §1.3 |
| **C. Owner/broker sidecar（未实现，重构级）** | sidecar 独占 SQLite；应用全部经同步 IPC 代理访问 | 根治多句柄并发打开；租约属主与业务进程完全隔离 | 同步 RPC 的逐语句延迟与事务语义成本；读路径要另设只读副本/页共享 | 必须由一个 broker 进程经同步 RPC 独占 SQLite |

**决策顺序**：能保证所有 DB 访问经进程内单 facade 就选 A；需要解耦生命周期，或应用必须继续用普通 SQLite 多句柄/多线程（真实 OpenClaw）就选 B（`sidecar/`，§1.3 已验证）。形态 C 与进程内 handle broker 仍是后续工作；C 的收益断言仍需实现后用同一套稳定性 harness 实测。

**形态 B 实现**：Rust（`sidecar/`，`netvfs-sidecar 0.1.0`），edition 2021，`rust-version = "1.71"`（依赖链 `serde_json` → `zmij` 要求 1.71；`Cargo.lock` 为 v3 格式），仅依赖 `serde` + `serde_json`；已在 rustc 1.71.0（MSRV）、1.94.0（本地 Windows）、1.98.0（远程 Ubuntu 24.04）验证。磁盘协议与 TS 驱动一致：`.dsp`（`DSDELTA1` + IEEE CRC-32 尾校验，布局见 `drivers/ts-sqlite/src/deltastream/wal.ts`；IEEE CRC-32 与 `netvfs.so` 页校验使用的 CRC32C 不是同一算法）、`state.json`、`owner.json`/`leases/`、`policy.json`，以及原子写 + fsync + rename 语义。`sidecar/Dockerfile` 在 `rust:1.98-slim-bookworm` 中 `--locked` 构建，运行镜像为 `debian:bookworm-slim`，`ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]`。控制面为 `tcp:127.0.0.1:<port>` 或 `unix:/path` 上的按行 JSON（`status|ping|gate|flush|pause|resume|stop|drain`）；`--gate-listen` 提供 HTTP `/ready`（200/503）与 `/live`（200），`ping`/`gate`/HTTP 读取无锁快照。多 agent 模式（`--agents-root/--durable-root`）递归发现 `agents/` 下的库（含 subagent 动态建库），自动 seed/恢复并聚合门禁。Unix 上 SIGTERM/SIGINT 会执行最终 WAL 排空/flush 与租约释放；`--drain-timeout-ms`、`--drain-quiet-ms`、`--finish-timeout-ms` 约束信号后的排空窗口与收尾/回复等待。`stop` 与 `drain` 只在最终 flush 和租约释放完成后回复；`drain` 持续发布直到超时或 WAL 静默窗口。`netvfs-sidecar ctl` 客户端用于探针与 `preStop`。形态 B 下应用写路径不经过控制面。

### 1.2 最小落地路线与验证清单（形态 A）

1. **配置**：按 [`incremental-sync-integration-schema.md`](incremental-sync-integration-schema.md) §4.1 传 `localPath`（`emptyDir`）与 `durableDir`（PVC），Pod 用 `replicas: 1` + `Recreate`，exec 形式启动使服务成为 PID 1。生产性能模式设 `runtimeOps: false`、`metrics: false`（见 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §21.2）；排障时再开 `runtimeOps`。需要与 `openOpenClawDatabaseSync` 相同的 pragma 时显式传 `busyTimeoutMs: 30000`、`cacheSizeKiB: 65536`、`foreignKeys: true`（门面自身默认见 [`incremental-sync-integration-schema.md`](incremental-sync-integration-schema.md) §4.1）。
2. **句柄收敛**：主线程、worker 线程、子进程的所有读写/只读访问都经 [`incremental-sync-integration-schema.md`](incremental-sync-integration-schema.md) §5.3 的 owner 单例，不直接打开 SQLite。
3. **生命周期**：Open → readiness 以 `db.isOpen && db.syncStatus().healthy && !db.fenced` 为准；SIGTERM → 停写 → `flush()` → `close()` → 退出。
4. **失败处理**：`ERR_SYNC_STALE` 在目标恢复后 `flush()` 清除；`ERR_FENCED` / `ERR_SYNC_WORKER_EXIT` 重启属主进程；`SQLITE_IOERR_DATA` 停止服务该库并从 durable 恢复。
5. **验证命令与证据（已在本仓库通过）**：
   - `cd drivers/ts-sqlite && npm run typecheck`：通过
   - `node --test test/*.test.ts`：72 项，68 通过、4 跳过（需原生 `.so`）、0 失败
   - `node bench/incremental-sync-stability.ts --out bench/results/incremental-stability-local.json`：14/14；k3s `/hot`、`/pvc` 记录各 14/14
   - 性能模式证据：`bench/results/metrics-overhead-{before,after}.json`（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §21.2）
   - 尚未验证：形态 C、形态 A 嵌入门面的跨进程 handle broker。形态 B 已验证，见 §1.3。

### 1.3 形态 B 落地：原生 Rust 发布 sidecar（已验证）

```text
Pod (replicas=1, strategy=Recreate)
├─ 应用容器（容器 PID 1，如 OpenClaw Gateway，普通 SQLite）
│   └─ 直接写 /hot/state/.../openclaw-agent.sqlite（+ -wal/-shm），可多句柄/多线程
├─ netvfs-sidecar 容器（容器 PID 1，Rust，PVC 唯一写者）
│   ├─ 租约属主（owner.json + leases/claim-<epoch>），每 max(200, ttl/3) ms 续期
│   ├─ 默认每 20 ms tick：WAL 捕获 → staged 页 → patch journal → snapshot.db → state.json → prune
│   ├─ 多 agent 模式（--agents-root/--durable-root）：递归发现（含 subagent 动态建库）+ 全局 state/openclaw.sqlite → 自动 seed/恢复 → 聚合门禁
│   ├─ 控制面：unix:/var/run/nv/sidecar.sock（或 tcp:127.0.0.1:<port>）— status/ping/gate/flush/pause/resume/stop/drain
│   ├─ HTTP 门禁（--gate-listen）：GET /ready（200/503）、GET /live（200）
│   └─ Unix SIGTERM/SIGINT：有界排空（`--drain-timeout-ms`、`--drain-quiet-ms`）→ 最终 WAL flush → 释放租约（收尾/回复预算 `--finish-timeout-ms`）
├─ /hot     （emptyDir，应用与 sidecar 共享）：本地热库 + -wal/-shm + 控制 socket 目录
└─ /pvc     （PVC/NFS，只挂 sidecar）        ：durableDir（snapshot.db、patches/、state.json、policy.json、owner.json、leases/；多 agent 为 <id>/、.dbs/<relative-path>/ 与 .state/openclaw.sqlite/）
```

最小落地步骤（OpenClaw 推荐用多 agent 模式；单库模式把 `--agents-root/--durable-root` 换成 `--durable-dir/--wal-path`）：

1. **多 agent 模式**：`netvfs-sidecar run --agents-root /hot/state/agents --durable-root /pvc/agent-durable --control unix:/var/run/nv/sidecar.sock --gate-listen 0.0.0.0:19090 --sync-stall-timeout-ms 30000 --discover-interval-ms 200`。启动时自动恢复 durable 中本地缺失的库；首次发现的本地库自动复制主库为 `snapshot.db`（`seq=0`）并从 WAL 头开始捕获；运行期每 `--discover-interval-ms` 扫描新库（含全局 `state/openclaw.sqlite`、`openclaw agents add` 创建的 `codex-home/*.sqlite` 与首次 `chat.send` 创建的 `openclaw-agent.sqlite`/`thread_history_1.sqlite`）。`--agents-root` 名为 `agents` 时，全局库默认取 `<agents-root>/../state/openclaw.sqlite` 并映射到 `<durable-root>/.state/openclaw.sqlite`；可用 `--state-db PATH` 覆盖或 `--no-state-db` 关闭。单库模式 `run --durable-dir ... --wal-path <db>-wal` 在 durable 为空且本地库存在时会在获取租约前自动 bootstrap（默认由 `--wal-path` 去掉 `-wal` 推导，可用 `--local-db` 覆盖），随后继续捕获 WAL；本地库必须在单库 `run` 启动时已存在，否则请用多 agent 模式或在本地库出现后重启单库 sidecar。仍可用先 checkpoint 再 `seed` 的方式预置可信快照。
2. **启动顺序**：sidecar 先恢复未完成 patch，再获取租约、启动控制面与 HTTP 门禁，stdout 打印 `control_listening <endpoint>` 与 `gate_listening <endpoint>`，stderr 输出 JSON 事件（多 agent 模式含 `seeded_new_agent_db`/`db_added`/`restored_missing_local`/`discover_failed`）。使用 K8s 1.29+ 原生 sidecar 时主容器先于 sidecar 终止，默认 `--drain-timeout-ms=0` 即可；普通容器需加 `--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` 并用 `preStop: ctl drain`（见下文）。
3. **运行应用**：应用用普通 SQLite 写本地热库，不打开 PVC 文件。
4. **运维与探针**：主容器 readiness 指向 sidecar `--gate-listen` 的 `/ready`；sidecar 自身 readiness/liveness 用 `/live`（始终 200）或 `ctl --require-gate ping`；`ping`/`gate`/HTTP 读取无锁快照，不取 publisher 锁，`status` 会取 `Shared.dbs` 锁，只用于排查。`ctl --expect-unfenced status` 检查 `fenced!=true`；`ctl --require-gate ping` 额外要求 `gate_open=true`；`... flush` 强制发布屏障；`... stop` 同步完成最终排空/flush 与租约释放；`... --drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000 drain` 在应用关闭期间持续发布。`status` 返回 `state.seq/db_size`、`fenced`/`fenced_reason`、`staged_*`、`counters`、`policy`、`wal_bytes`、`lease.epoch/expires_at_ms`；多 agent 模式另有 `db_count`、`databases[]` 与聚合 `gate`。
5. **冷恢复**：停应用 → 确认 sidecar 已停或执行 `netvfs-sidecar ctl ... stop`（同步最终排空/flush 与租约释放）→ 多 agent 模式在下次启动时自动恢复缺失本地库；单库模式执行 `netvfs-sidecar restore --durable-dir /pvc/agent-durable --target /hot/state/agents/main/agent/openclaw-agent.sqlite`（先重放未完成 patch，校验大小/文件头，原子复制 `snapshot.db`，删除残留 `-wal`/`-shm` 并释放租约）→ 启动应用。`emptyDir` 重建后也可从可信快照重新 `seed`（`seq` 归零）。
6. **同步门禁**：每库 `pending_bytes = max(实时未读 WAL 字节, 最近捕获提示) + staged 估算字节`；未读 WAL 读取游标处帧头，`pgno==0` 或帧 salt 与 WAL 头 salt 不一致的 stale 尾帧不计入（真实 OpenClaw checkpoint 后 WAL 不截断）。`pending_bytes>0` 持续超过 `--sync-stall-timeout-ms` 或 `fenced`/`stopping` 时聚合门禁关闭；零库/零写入保持 open。门禁只让主容器 NotReady、从 Service 摘流量，不阻塞应用进程内写入。

Kubernetes 示意（完整清单见 [`examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`](../../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml) 与 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)）：

```yaml
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 30          # ≥ 租约 ttl(10s) + flush 余量
      initContainers:
        - name: netvfs-sidecar                   # K8s 1.29+ 原生 sidecar：主容器结束后才终止
          image: registry.example/netvfs-sidecar:0.1.0
          restartPolicy: Always
          args:
            - run
            - --agents-root=/hot/state/agents
            - --durable-root=/pvc/agent-durable
            - --control=unix:/var/run/nv/sidecar.sock
            - --gate-listen=0.0.0.0:19090
            - --sync-stall-timeout-ms=30000
            - --ttl-ms=10000 --tick-interval-ms=20 --discover-interval-ms=200 --flush-interval-ms=100
          ports: [{ name: gate, containerPort: 19090 }]
          resources:
            requests: { cpu: 50m, memory: 64Mi }
            limits: { cpu: "500m", memory: 256Mi }
          volumeMounts:
            - { name: hot, mountPath: /hot }
            - { name: hot-ctl, mountPath: /var/run/nv }   # emptyDir medium: Memory，sizeLimit 4Mi（socket）
            - { name: durable, mountPath: /pvc }
          readinessProbe:
            httpGet: { path: /live, port: 19090 }
            periodSeconds: 2
            failureThreshold: 3
          livenessProbe:
            httpGet: { path: /live, port: 19090 }         # 不要用会取锁的 ctl status
            periodSeconds: 10
            failureThreshold: 3
      containers:
        - name: app                              # 普通 SQLite 写 /hot，不挂 PVC
          volumeMounts: [{ name: hot, mountPath: /hot }]
          readinessProbe:                        # 指向 sidecar 同步门禁
            httpGet: { path: /ready, port: 19090 }
            periodSeconds: 1
            timeoutSeconds: 2
            failureThreshold: 1
            successThreshold: 1
      volumes:
        - name: hot
          emptyDir: { sizeLimit: 2Gi }           # ≥ 本地库 + WAL 余量
        - name: hot-ctl
          emptyDir: { medium: Memory, sizeLimit: 4Mi }
        - name: durable
          persistentVolumeClaim: { claimName: openclaw-durable-pvc }
```

普通容器 fallback（所有容器并发收到 SIGTERM；没有有界排空时 `preStop: ctl stop` 可能在应用仍写优雅关闭数据时结束，[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.4）：

```yaml
      terminationGracePeriodSeconds: 30          # > drain-timeout + 收尾预算 + 余量
      containers:
        - name: app
          # ...
        - name: netvfs-sidecar
          args:
            - run
            - --agents-root=/hot/state/agents
            - --durable-root=/pvc/agent-durable
            - --control=unix:/var/run/nv/sidecar.sock
            - --gate-listen=0.0.0.0:19090
            - --sync-stall-timeout-ms=30000
            - --ttl-ms=10000 --tick-interval-ms=20 --discover-interval-ms=200 --flush-interval-ms=100
            - --drain-timeout-ms=12000           # > 实测 OpenClaw 关闭窗口（约 10.5 s）
            - --drain-quiet-ms=1000
            - --finish-timeout-ms=5000
          lifecycle:
            preStop:
              exec:
                command: ["/usr/local/bin/netvfs-sidecar", "ctl", "--control=unix:/var/run/nv/sidecar.sock", "--drain-timeout-ms=12000", "--drain-quiet-ms=1000", "--finish-timeout-ms=5000", "--timeout-ms=20000", "drain"]
```

sidecar 资源声明典型值（默认策略 `max_delta_bytes=1 MiB`、`max_delta_pages=256`）；完整的不同写负载 limit 推荐值与 S3 资源说明见 [`sidecar-resource-limits.md`](sidecar-resource-limits.md)：

| 资源 | Request | Limit | 依据 |
|---|---|---|---|
| CPU | `50m` | `500m` | 大部分时间空闲；突发来自页合并/编码与 flush 时的 NFS `fsync` |
| 内存 | `64Mi` | `256Mi` | 二进制约 1 MiB；staged 帧/页按 flush 有界。上调 `--max-bytes` 时限制按 ≥ 4× `max_delta_bytes` + 64 MiB 估算（如 16 MiB delta → 512 MiB） |
| 临时存储 | — | `4Mi`（内存 emptyDir） | sidecar 本地只写控制 socket |
| PVC 容量 | — | ≥ 实时库 × 2.2 | 稳态 ≈ 实时库 + 最新 patch；`seed` 在同目录写临时副本，需约 2× 瞬时空间（421 MB 库 → 约 843 MB） |

形态 B 要点与限制：

- 只有 sidecar 写 `durableDir`；应用不挂载也不写 PVC。`replicas: 1` + `Recreate` 仍适用于 Pod。
- 不需要 `shareProcessNamespace`，sidecar 是自身容器的 PID 1。应用不会收到 fence/stall 异常；sidecar 通过 HTTP `/ready` 门禁与 `ctl gate`/`ping`/`--require-gate` 暴露同步状态，用于主容器 readiness、Service 摘流量与告警。门禁不会阻止未修改应用继续写本地库；`local_storage_limit_bytes` 仅记录不强制，应限制应用 `emptyDir`。`status` 会取 publisher 锁，不要用于 liveness；`ping`/`gate`/HTTP 不取该锁。
- 多 agent 模式（`--agents-root/--durable-root`）递归发现 `agents/` 下所有 `.sqlite`/`.db`（深度 ≤ 8，校验 SQLite 头），legacy `agents/<id>/agent/openclaw-agent.sqlite` 映射到 `<durable>/<id>`，其它嵌套路径映射到 `<durable>/.dbs/<relative-path>`，全局 `state/openclaw.sqlite` 映射到 `<durable>/.state/openclaw.sqlite`。当 `--agents-root` 名为 `agents` 时自动管理全局库，也可用 `--state-db PATH` 覆盖或 `--no-state-db` 关闭；启动时自动恢复本地缺失的 durable 库，运行期按 `--discover-interval-ms` 自动 seed 新库并加入聚合门禁；`openclaw.json` 等配置文件不在同步范围内。单库模式在启动时本地库已存在的情况下自动 bootstrap 空 durable（`--local-db` 覆盖由 `--wal-path` 推导的路径），本地库缺失或不合法时直接失败且不遗留租约。
- sidecar 优雅关闭：Unix 上 SIGTERM/SIGINT 与 `ctl stop`/`ctl drain` 会在退出/回复前排空已提交 WAL 帧、flush 并释放租约。`--drain-timeout-ms`（`run` 默认 0，`ctl drain` 默认 15000）、`--drain-quiet-ms`（默认 1000）与 `--finish-timeout-ms`（默认 5000）约束信号后的排空窗口与收尾/回复等待；最终 flush 会执行到底，硬边界是 `terminationGracePeriodSeconds`。使用 K8s 1.29+ 原生 sidecar（最后终止），普通容器则配置这些预算并用 `preStop: ctl drain`；普通容器仅 `preStop: ctl stop` 可能在应用写完优雅关闭数据前退出（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.4）。未调用停止时租约在 `ttl`（10 s）后过期，新 sidecar 需再等 `ttl + 2000 ms`；容器重启会改变 `pid_ns`，旧租约不会被立即回收。
- WAL 捕获要求 sidecar 在 SQLite checkpoint/截断 WAL 之前处于运行状态。WAL 游标在内存中；重启会重扫当前 WAL，但 sidecar 停机期间的 WAL 重置会丢失已 checkpoint 掉的帧。Unix 上 sidecar 在 tick 之间保持 `-wal` 文件描述符打开：最后一个 SQLite 连接关闭、checkpoint 并 unlink `-wal`（Node 退出路径）时，sidecar 从已 unlink 的 inode 读完剩余已提交帧再切换新 WAL；新 WAL salt 不同按 chain reset 处理。非 Unix 平台按 tick 重开文件，两次 tick 间被删除的帧可能丢失。`PASSIVE`/`RESTART` checkpoint 后 WAL 文件不截断、尾部残留旧 salt 的 stale 帧，门禁按帧头 salt 判断并忽略这些尾帧。
- `restore` 必须在应用停止时执行，不能对存活数据库执行。
- 验证：Ubuntu 24.04（rustc 1.98.0）Rust 测试 66/66；Windows（rustc 1.94.0）55/55（跳过仅 Unix 的 shutdown/wal_unlink 测试）；本轮未重跑 MSRV 1.71.0 全量测试。`sidecar/Dockerfile` 在 Ubuntu Docker 29.6.1 构建成功并冒烟 `--version`（镜像 115 MB）；Node 24 互通（`sidecar/test/node-interop.ts`）验证 5 次提交 / `patch-00000005.dsp` / 租约释放；k3s 上真实 OpenClaw 2026.10.9（agent 库 421,224,448 B）seed 1.6 s，WS `health`/`sessions.list`/`chat.history` 正常，`chat.send` 追加消息落库，发布 8 个 patch（`seq=8`），`restore` 1.7 s 且 SHA-256 一致，Gateway 从恢复后的本地库重启后 WS 探针仍返回两条消息（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22、`examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`）。该早期 e2e 只同步 agent 库（state 库留在本地 `/hot`）；实验环境没有模型凭据（user 消息落库、无 assistant 回复）；未覆盖持续 turn 负载与掉电。使用已发布 `v0.2.5` 二进制的复跑进一步验证了 Gateway 正常关闭后 durable 快照与本地库逐字节一致，以及确定性的 Node 24 `DatabaseSync.close()` WAL unlink 排空（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.3、`examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`）。Pod 终止顺序 e2e（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.4、`examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json`）复现了普通容器 + `preStop: ctl stop` 丢失 23/24 条 shutdown 行；K8s 1.29+ 原生 sidecar 与带预算的 fallback（`--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` + `preStop: ctl drain`）均持久化 24/24 条；该验证使用合成 Node 24 应用。2026-12-25 的多 agent 门禁验证覆盖 22 个库（含运行期 `openclaw agents add sub2` 与 `chat.send` 动态创建的 subagent/codex-home 库）、五场景门禁、stale WAL 尾帧修复与 4 个恢复样本的 `integrity_check=ok`/SHA-256 校验（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.5、`examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`）。2026-12-26 的真实镜像全新 Pod 运行（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25、`examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`）在空 `/hot` 与空 durable 下启动 sidecar，首次 chat 前即动态发现并 seed 全局 `state/openclaw.sqlite`，chat 后发现 `main` 与 6 个 `codex-home` 库（共 8 个库；state `seq=29`、main `seq=7`）；换用全新 `/hot` 后 8 个库全部自动恢复（state 与 main 的 SHA-256 与 durable 快照一致），Gateway 历史保留，第二次 chat 后 main `seq` 到 20、state `seq` 到 41（50/50 断言）。

## 2. 前提限制（部署前逐项确认）

下表按形态 A（应用进程持有租约）编写；形态 B 的对应关系：

- **#1** 适用于 `durableDir`：只有 sidecar 写 PVC；Pod 仍要求 `replicas: 1` + `Recreate`。
- **#2** 适用于 sidecar 容器主进程（`owner.json` 记录 sidecar 容器内 PID 1）；应用不是租约属主。
- **#3** 仅适用于形态 A facade。形态 B 中应用在本地卷上使用普通 SQLite；sidecar 在应用运行期间不打开本地库（只有 `restore` 在应用停止时打开）。
- **#4** 同时适用于应用（优雅停止自己的本地库）与 sidecar（Unix SIGTERM/SIGINT 或 `ctl stop`/`ctl drain` 执行最终 WAL 排空/flush 与租约释放；普通容器需使用原生 sidecar 顺序或有界 drain 预算）。
- **#5**、**#6** 对 sidecar 进程与租约原样适用。
- **#7** 本地存储预算由形态 A 驱动强制；形态 B 的 sidecar 只记录 `local_storage_limit_bytes` 并上报 `staged_bytes`/`wal_bytes`，应限制应用 `emptyDir` 并监控这些计数。
- **#8**（写门禁/看门狗）适用于形态 A；形态 B 没有进程内写门禁，但 sidecar 提供 HTTP 同步门禁（`/ready`）、`ctl gate`/`ping`/`--require-gate` 作为主容器 readiness 与告警信号，不阻塞应用内写入；排查用 `ctl status`（`fenced`、counters）。

| # | 前提 | 说明与违反后的表现 |
|---|---|---|
| 1 | 单写者 Pod | `replicas: 1` + `strategy: Recreate`；禁止 CronJob、doctor、CLI、sidecar、其它容器写同一 `durableDir`/`localPath`。第二个写者会得到 `ERR_LEASE_HELD`（同进程域且旧 PID 存活），或等待旧租约到期后接管。 |
| 2 | 属主进程即容器主进程（PID 1） | 服务自身必须以主进程启动（exec 形式 entrypoint，不要让 shell wrapper 吞掉 SIGTERM）。容器内 `owner.json` 的 `pid` 为 `1`。 |
| 3 | 进程内单实例 + 句柄复用 | 每个 `(localPath, durableDir)` 只创建一个 facade 实例；读写、只读、worker 线程、子进程都经它代理（`prepare/exec` 或 IPC/RPC）。直接在子进程/其它线程 `new DatabaseSync(localPath)` 会与 restore 竞争并触发 `quick_check`/`disk I/O error`（真实 OpenClaw 的根因）。只读连接还必须允许持有非空 WAL，否则 clean-close 对齐标记会被判失效并反复全量恢复。 |
| 4 | 进程生命周期与优雅退出 | PID 1 捕获 SIGTERM/SIGINT：停止接收新写 → 等待在途事务 → `flush()` + `close()`（发布 pending patch、释放 `owner.json`、停止心跳与发布 worker）→ 退出。建议 `terminationGracePeriodSeconds ≥ 30`（默认租约 TTL 10 s + 发布余量）。形态 B sidecar 的 Unix SIGTERM/SIGINT 处理器同样执行最终 WAL 排空/flush 与租约释放；其 drain/finish 预算与 `terminationGracePeriodSeconds` 共同约束收尾时间。 |
| 5 | 阻塞边界 | NFS 系统调用在 PID 1 内进入不可中断挂起时，主线程、心跳 worker、发布 worker 都无法续期/发布；租约到期后写入口以 `ERR_FENCED` 拒绝。必须配合 liveness 探针触发 Pod 重启，并使用 `hard,timeo=600,retrans=2` 等有界 NFS 挂载选项。 |
| 6 | 租约回收语义 | `owner.json` 记录 `hostname`/`pid`/`boot_id`/`pid_ns`。同一进程域内只有 PID 1 本人持有租约，容器内 PID 1 不复活；Pod/容器重建后 `hostname` 或 `pid_ns` 变化，新进程不会立即回收旧租约，而是等待旧租约到期（`leaseWaitMs` 默认 `leaseTtlMs + 2000`），或在确认旧 Pod 已终止后显式 `takeover: true`。使用 `shareProcessNamespace: true` 时不要混布写 sidecar。 |
| 7 | 本地盘与预算 | `localPath` 放 Pod 本地卷（`emptyDir`），`durableDir` 放 PVC/NFS。默认 `local_storage_limit_bytes=64 MiB`，压力达高水位会触发 checkpoint/背压，耗尽抛 `ERR_LOCAL_STORAGE_LIMIT`；大库或大事务需调大 policy 或分批提交。 |
| 8 | 失败封闭与恢复 | 默认 `syncStallTimeoutMs=30000`：超过阈值后写入口抛 `ERR_SYNC_STALE` 并触发一次 `onSyncError`，读仍可用；目标恢复后 `flush()` 成功会清除 stall。`ERR_FENCED` 不能原地重试，必须重启属主进程/实例重新获取租约。 |
| 9 | 当前未实现的能力 | 形态 C（SQLite owner/broker sidecar）；形态 A 的跨线程/跨进程 handle broker（P0，见 [`extension-capabilities.md`](extension-capabilities.md) §3）；多写者；把 `DeltaStreamDatabase` 的上传迁出主线程（其 delta 上传仍依赖主线程 metrics/manifest）；形态 B 的应用侧 fence 反馈。 |

## 3. 拓扑与文件 Schema

下方为形态 A 拓扑；形态 B 拓扑见 §1.3。两种形态共用同一套 `durableDir` 文件 schema。

```text
Pod (replicas=1, strategy=Recreate)
├─ PID 1  owner process (服务主进程，如 OpenClaw Gateway / node service)
│   ├─ main thread      : facade 实例（sync 或 async API）
│   ├─ heartbeat thread : LeaseHeartbeat，每 max(100ms, ttl/3) 续期 owner.json
│   ├─ publisher thread : WAL 捕获 → patch journal → snapshot.db → state.json → prune
│   └─ 其它线程/子进程   : 经 MessagePort/IPC 把 DB 调用路由到 main owner，不直接打开 SQLite
├─ /hot  (emptyDir)     : localPath 热库（WAL+NORMAL）+ -wal/-shm + 对齐标记
└─ /pvc  (PVC / NFS)    : durableDir
    ├─ snapshot.db                单文件物化 SQLite 快照
    ├─ patches/patch-NNNNNNNN.dsp 页增量（DSDELTA1 + IEEE CRC-32 尾校验）
    ├─ state.json                 当前发布序列与库大小
    ├─ policy.json                策略快照（含自适应批处理）
    ├─ owner.json                 当前租约与 fencing 属主
    └─ leases/claim-<epoch>       纪元声明（防并发接管）
```

### 3.1 `state.json`（publisher 每次发布原子推进）

```json
{
  "seq": 12,
  "db_size": 7340032,
  "page_size": 4096,
  "updated_at": "2026-12-24T02:00:00.000Z"
}
```

### 3.2 `owner.json`（租约 / fencing）

```json
{
  "token": "8b0e4d2c-7a1f-4d0e-9f4b-2c1a6e8d9f00",
  "epoch": 17,
  "hostname": "openclaw-0",
  "pid": 1,
  "boot_id": "0f6c9a1e-...",
  "pid_ns": "pid:[4026539999]",
  "acquired_at_ms": 1798000000000,
  "expires_at_ms": 1798000010000,
  "ttl_ms": 10000
}
```

`boot_id`/`pid_ns` 在 Linux 上自动采集；同进程域内 PID 已退出时可立即回收，跨 Pod/容器只按过期时间（或显式 `takeover`）接管。

### 3.3 `policy.json`

```json
{
  "schema": 1,
  "updated_at": "2026-12-24T02:00:00.000Z",
  "reason": "startup",
  "policy": {
    "version": 1,
    "delta_flush_interval_ms": 100,
    "max_delta_bytes": 1048576,
    "max_delta_pages": 256,
    "local_storage_limit_bytes": 67108864,
    "local_high_water_ratio": 0.8,
    "local_low_water_ratio": 0.5
  }
}
```

`policy` 的完整字段见 `drivers/ts-sqlite/src/deltastream/types.ts` 的 `PolicyConfig` / `DEFAULT_POLICY`；启动时按 `DEFAULT_POLICY ← 持久化 policy.json ← 调用方 opts.policy` 合并，运行时可通过 `updatePolicy()` 更新并同步给发布 worker。

### 3.4 本地文件

- `localPath`：本地热库，`WAL + NORMAL`，另有 `-wal` / `-shm`。
- `.<basename>.netvfs-align.json`：干净 `close()` 后写入的对齐标记（`schema: 1`，记录 durable `state`/`snapshot` stat 与 local stat）；下次打开校验 durable 未变化、无 pending patch、本地无未 checkpoint 的 WAL/journal 时跳过整库拷贝与 `quick_check`。任何变化、fence 或崩溃都会回退完整恢复。
