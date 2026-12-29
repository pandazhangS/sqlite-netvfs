# 增量同步接入 Schema：配置、API 形态与 OpenClaw 边界（§4–§7）

[English](../incremental-sync-integration-schema.md) | **简体中文**

本页是增量同步 Pod 部署与接入指南的第二部分。§1–§3（部署形态、前提条件、拓扑与文件 Schema）见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)；章节编号沿用该页。

## 4. 接入配置 Schema

### 4.1 驱动选项（推荐封装为服务的 `incrementalSync` 配置块）

```ts
interface IncrementalSyncPodConfig {
  localPath: string;            // 必填：/hot/.../hot.db（emptyDir）
  durableDir: string;           // 必填：/pvc/.../state（PVC/NFS）
  leaseTtlMs?: number;          // 默认 10000（最小 1000）
  leaseWaitMs?: number;         // 默认 leaseTtlMs + 2000；0 表示立即失败
  takeover?: boolean;           // 默认 false；仅在确认旧 Pod 已终止的受控切换时 true
  leaseToken?: string;          // 默认随机 UUID
  autoStart?: boolean;          // 默认 true（发布 worker 自动 tick）
  tickIntervalMs?: number;      // 默认 20
  verifyRestore?: boolean;      // 默认 true（恢复后 PRAGMA quick_check）
  syncStallTimeoutMs?: number;  // 默认 30000；0 关闭看门狗
  onSyncError?: (err: SyncStaleError, status: SyncHealthSnapshot) => void;
  fastLocalPath?: boolean;      // durableDir 为本地 POSIX 时仍走 snapshot-apply 路径
  busyTimeoutMs?: number;       // 默认 30000
  cacheSizeKiB?: number;        // 门面默认 16384；对齐 openOpenClawDatabaseSync 时显式传 65536
  foreignKeys?: boolean;        // 缺省不设置（SQLite 默认 OFF）；对齐 OpenClaw 适配器时显式传 true
  runtimeOps?: false | { enabled?: boolean; dbPath?: string; dbName?: string; traceId?: string; exportPath?: string | null; flushThreshold?: number }; // 默认开启（写本地 runtime-ops.db）；性能模式建议 false
  metrics?: boolean | SqliteMetricsOptions; // 默认 false
  policy?: Partial<PolicyConfig>;
}
```

### 4.2 环境变量映射示例

```json
{
  "incrementalSync": {
    "localPath": "/hot/state/hot.db",
    "durableDir": "/pvc/incremental-state",
    "leaseTtlMs": 10000,
    "leaseWaitMs": 12000,
    "syncStallTimeoutMs": 30000,
    "verifyRestore": true,
    "runtimeOps": false,
    "metrics": false,
    "policy": {
      "delta_flush_interval_ms": 100,
      "max_delta_pages": 256,
      "max_delta_bytes": 1048576,
      "local_storage_limit_bytes": 67108864
    }
  }
}
```

### 4.3 Pod 部署约束（Kubernetes）

```yaml
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 30   # ≥ ttl + flush/close 余量
      # 不要设置 shareProcessNamespace 混布写 sidecar
      containers:
        - name: service
          # 必须 exec 形式直接启动服务，使服务成为 PID 1 并收到 SIGTERM
          command: ["node", "service.mjs"]
          env:
            - { name: LOCAL_PATH, value: /hot/state/hot.db }
            - { name: DURABLE_DIR, value: /pvc/incremental-state }
            - { name: SYNC_STALL_TIMEOUT_MS, value: "30000" }
          volumeMounts:
            - { name: hot, mountPath: /hot }
            - { name: durable, mountPath: /pvc }
          readinessProbe:
            httpGet: { path: /healthz/ready, port: 8080 }   # 只读内存状态，不打开 SQLite/durable 文件
            periodSeconds: 2
          livenessProbe:
            httpGet: { path: /healthz/live, port: 8080 }
            periodSeconds: 5
            failureThreshold: 3
      volumes:
        - { name: hot, emptyDir: {} }
        - name: durable
          persistentVolumeClaim: { claimName: durable-pvc }
```

探针约定：`/healthz/ready` 检查 `db.isOpen && db.syncStatus().healthy && !db.fenced`；`/healthz/live` 检查心跳未丢失（`db.stats()` 的 `lastError`/`fenced`/`sync.stalled`）与事件循环活性。探针**不要**自己打开 SQLite 或读取 durable 文件。形态 B 的 Pod 配置（sidecar 挂 PVC、应用只挂 `/hot`、原生 sidecar 或普通容器有界 `drain`）见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 与 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)。

## 5. 接入 API 形态

### 5.1 OpenClaw 同步适配（DatabaseSync 兼容）

```ts
import { openOpenClawSnapshotApplyDatabaseSync } from "sqlite-netvfs-driver";

const db = openOpenClawSnapshotApplyDatabaseSync(
  "/hot/state/hot.db",
  "/pvc/incremental-state",
  {
    leaseTtlMs: 10000,
    syncStallTimeoutMs: 30000,
    onSyncError(err, status) { markNotReady(err, status); },
    policy: { max_delta_pages: 256, max_delta_bytes: 1 << 20 },
  },
);
```

- 兼容同步 `prepare()/exec()` 与语句 `run()/get()/all()/iterate()`；
- 公开生命周期/观测：`flush()`、`getState()`、`stats()`、`syncStatus()`、`assertSyncHealthy()`、`updatePolicy()`、`metricsSnapshot()`、`close()`；
- 同一进程内按 `(resolve(localPath), resolve(durableDir))` 建单例注册表，其它 worker 线程/子进程经 IPC 调用该单例，**不得**各自 open。

### 5.2 服务端异步适配（事务/批量写）

```ts
import { openSnapshotApplyDatabase } from "sqlite-netvfs-driver";

const db = await openSnapshotApplyDatabase({
  localPath: "/hot/state/hot.db",
  durableDir: "/pvc/incremental-state",
  leaseTtlMs: 10000,
  syncStallTimeoutMs: 30000,
});
await db.write((tx) => tx.run("INSERT INTO messages(...) VALUES(...)", payload), {
  op_group: "turn_write",
  op_name: "insert_message",
});
await db.flush();   // 强制发布并在失败时抛 ERR_FENCED/ERR_SYNC_STALE
await db.close();   // 停止 worker、释放租约；PID 1 的 SIGTERM 处理器里调用
```

### 5.3 单写者句柄代理模式（多线程/子进程服务必须遵守）

```ts
// owner 进程（PID 1）内：每个 durable 目录只有一个实例
const owners = new Map<string, SnapshotApplySyncDatabase>();
export function ownerFor(cfg: IncrementalSyncPodConfig) {
  const key = `${path.resolve(cfg.localPath)}|${path.resolve(cfg.durableDir)}`;
  let db = owners.get(key);
  if (!db || !db.isOpen) {
    db = openSnapshotApplyDatabaseSync(cfg);
    owners.set(key, db);
  }
  return db;
}

// worker_threads / child_process：只转发请求，不直接打开 SQLite
// port.on("message", ({ sql, args, method }) => reply(ownerFor(cfg)[method](sql, ...args)));
```

### 5.4 生命周期序列

1. **Open**：`acquireLease()`（`owner.json` + `leases/claim-<epoch>`）→ 启动 `LeaseHeartbeat` → 恢复/校验本地热库（可能执行 pending patch 重放或整库拷贝）→ 启动发布 worker 与看门狗。
2. **Ready**：Open 返回且 `syncStatus().healthy === true`、`!fenced`。
3. **Steady**：业务经 facade 读写；发布 worker 持续捕获 WAL 并发布；`flush()` 用于显式屏障；监控 `stats()` / `syncStatus()` / `getState().seq`。
4. **降级/失败**：`onSyncError` 触发时置 NotReady；写请求按错误码拒绝；恢复目标后 `flush()` 清除 stall；`ERR_FENCED` 必须重启属主进程。
5. **Shutdown**：停止接新写 → 等待在途事务 → `close()`（发布 + 停 worker + 释放租约）→ 退出；在 `terminationGracePeriodSeconds` 内完成。

### 5.5 错误与健康语义

| 错误码 / 字段 | 触发位置 | 含义 | 处理 |
|---|---|---|---|
| `ERR_LEASE_HELD` | open / acquire | 另一个活写者持有租约 | 等待旧 Pod 终止；确认无写者后才可用 `takeover: true` |
| `ERR_FENCED`（`reason`: `owner_changed` / `lease_expired` / `owner_missing` / `renew_failed` / `fenced`） | 写入口 / flush | 租约丢失或被抢占 | 停止写入并重启属主进程；不要绕过重试 |
| `ERR_SYNC_STALE` | 写入口（看门狗阈值） | 增量发布停滞超过 `syncStallTimeoutMs` | 修复 durable 目标后 `flush()` 恢复；探针置 NotReady |
| `ERR_LOCAL_STORAGE_LIMIT` | 写入口 | 本地热库+WAL+staged 超过预算 | 触发 checkpoint/flush，或调大 `local_storage_limit_bytes` / 分批提交 |
| `ERR_SYNC_WORKER_EXIT` / `ERR_PUBLISHER_COMMAND` | `flush()` / 命令 | 发布 worker 异常退出 | 重启属主进程 |
| `SQLITE_IOERR_DATA` | 读（netvfs `page_checksum=1`） | 页校验 CRC32C 不匹配 | 隔离/从 durable 恢复，勿继续服务该库 |
| `stats().fenced` / `sync.stalled` / `sync.pendingMs` | 观测 | fencing / 停滞 / 未同步时长 | 映射到 readiness 与告警 |

## 6. 与 OpenClaw 的当前边界

- **已验证**：单进程属主形态的 OpenClaw 形态负载（同步/异步 facade、崩溃恢复、租约、watchdog、发布 worker）通过驱动测试与稳定性 harness；真实 OpenClaw 二进制在原生 SQLite（本地 XFS / NFSv4.2 PVC）下通过 WS `health`、`sessions.list`、`chat.history` 与冷重启（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18）。形态 B 下未修改的真实 OpenClaw `2026.10.9` Gateway 在本地 `/hot` agent 库上运行、Rust sidecar 发布到 NFS PVC：`chat.send` 追加前后 WS 探针均通过（`chat.history` 两条 user 消息），sidecar 达到 `seq=8`、写入 8 个 patch（清理 7 个），`restore` + Gateway 重启后 WS 探针仍返回两条消息（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22、`examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`）。范围：同步的是 agent 库，较小的 state 库留在本地 `/hot`；实验环境无模型凭据（user 消息落库、无 assistant 回复）；未测持续 turn 负载与掉电。`v0.2.5` 发布二进制复跑补充了正常关闭后的逐页一致快照对比与 Node 24 WAL unlink 排空验证（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.3、`examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`）。2026-12-25 的多 agent 模式验证覆盖 `agents/` 下 22 个库（含 `openclaw agents add sub2` 与 `chat.send` 动态创建的 subagent/codex-home 库）、五场景同步门禁（库未创建/无写入/发布停滞/捕获停摆/正常写入）、stale WAL 尾帧修复与 legacy/嵌套 4 个恢复样本的 `integrity_check=ok`（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.5、`examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`）。2026-12-26 的真实镜像全新 Pod 运行覆盖了全局 `state/openclaw.sqlite`（自动发现、首次 chat 前 seed、全新 `/hot` 自动恢复）以及动态创建的 `agents/` 库；Gateway 配置文件（如 `openclaw.json`）、持续模型 turn 负载、SIGKILL/掉电、多副本写入与单库模式等待本地库出现的场景仍未验证（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25、`examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`）。
- **未通过**：真实 OpenClaw 通过 preload 直接嵌入 SnapshotApply 仍失败（[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3），原因是它同时从多个 worker 线程/子进程各自打开 state 库、并保持只读 `DatabaseSync` 连接。形态 B 通过让应用继续用普通 SQLite 绕开了这一点；形态 A 的嵌入接入仍需先满足 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §2 第 3 条：实现进程级 handle broker / 只读代理（[`extension-capabilities.md`](extension-capabilities.md) §3 P0），或把 OpenClaw 的所有 DB 访问统一改经属主进程 IPC。形态 B 的同步门禁只作用于 readiness/Service 与告警，不替代形态 A 的进程内写门禁与 handle broker 工作。

## 7. 参考

- [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)：Rust 发布 sidecar（形态 B）协议、CLI、控制面、Kubernetes 清单与限制
- [`sidecar-resource-limits.md`](sidecar-resource-limits.md)：sidecar 资源起跑值与不同写负载下的 limit 推荐值
- [`sidecar/README.md`](../../sidecar/README.md)：英文说明
- [`drivers/ts-sqlite/README.zh-CN.md`](../../drivers/ts-sqlite/README.zh-CN.md)：facade API、测试矩阵与限制
- [`extension-capabilities.md`](extension-capabilities.md) §3：多句柄单写者 P0 缺口与后续能力
- [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18–§22：真实 OpenClaw、稳定性、worker、性能与 sidecar 端到端验证
- `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`：sidecar + OpenClaw k3s e2e 证据（WS 探针、发布计数、恢复哈希）
- `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`：`v0.2.5` 发布二进制复跑、正常关闭逐页对比与 Node 24 WAL unlink 证据
- `examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`：多 agent 动态建库、五场景同步门禁、stale WAL 尾帧修复与恢复校验证据
- `examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`：多 agent sidecar + HTTP 门禁探针清单

