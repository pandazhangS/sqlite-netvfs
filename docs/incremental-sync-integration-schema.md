# Incremental sync integration schema: config, API shapes, and OpenClaw boundary (§4–§7)

[简体中文](zh-CN/incremental-sync-integration-schema.md) | **English**

Part 2 of the incremental sync pod integration guide. §1–§3 (deployment shapes, preconditions, topology, and file schema) are in [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md); section numbers follow that page.

## 4. Integration config schema

### 4.1 Driver options (recommended service `incrementalSync` block)

```ts
interface IncrementalSyncPodConfig {
  localPath: string;            // required: /hot/.../hot.db (emptyDir)
  durableDir: string;           // required: /pvc/.../state (PVC/NFS)
  leaseTtlMs?: number;          // default 10000 (min 1000)
  leaseWaitMs?: number;         // default leaseTtlMs + 2000; 0 fails immediately
  takeover?: boolean;           // default false; use true only for an orchestrated cutover
  leaseToken?: string;          // default random UUID
  autoStart?: boolean;          // default true (publisher worker auto tick)
  tickIntervalMs?: number;      // default 20
  verifyRestore?: boolean;      // default true (PRAGMA quick_check after restore)
  syncStallTimeoutMs?: number;  // default 30000; 0 disables the watchdog
  onSyncError?: (err: SyncStaleError, status: SyncHealthSnapshot) => void;
  fastLocalPath?: boolean;      // keep snapshot-apply even when durableDir is local POSIX
  busyTimeoutMs?: number;       // default 30000
  cacheSizeKiB?: number;        // facade default 16384; pass 65536 explicitly to match openOpenClawDatabaseSync
  foreignKeys?: boolean;        // unset by default (SQLite default OFF); pass true explicitly to match the OpenClaw adapter
  runtimeOps?: false | { enabled?: boolean; dbPath?: string; dbName?: string; traceId?: string; exportPath?: string | null; flushThreshold?: number }; // enabled by default (writes local runtime-ops.db); set false for the performance path
  metrics?: boolean | SqliteMetricsOptions; // default false
  policy?: Partial<PolicyConfig>;
}
```

### 4.2 Example config / env mapping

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

### 4.3 Pod deployment constraints (Kubernetes)

```yaml
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 30   # >= ttl + flush/close margin
      # do not co-locate a writer sidecar under shareProcessNamespace
      containers:
        - name: service
          # exec-form so the service becomes PID 1 and receives SIGTERM
          command: ["node", "service.mjs"]
          env:
            - { name: LOCAL_PATH, value: /hot/state/hot.db }
            - { name: DURABLE_DIR, value: /pvc/incremental-state }
            - { name: SYNC_STALL_TIMEOUT_MS, value: "30000" }
          volumeMounts:
            - { name: hot, mountPath: /hot }
            - { name: durable, mountPath: /pvc }
          readinessProbe:
            httpGet: { path: /healthz/ready, port: 8080 }   # reads in-memory state only; never opens SQLite/durable files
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

Probe contract: `/healthz/ready` checks `db.isOpen && db.syncStatus().healthy && !db.fenced`; `/healthz/live` checks that the heartbeat is alive (`lastError`/`fenced`/`sync.stalled` from `db.stats()`) and the event loop is responsive. Probes must **not** open SQLite or read durable files themselves.

## 5. Integration API shapes

### 5.1 OpenClaw synchronous adapter (DatabaseSync-compatible)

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

- Compatible with synchronous `prepare()/exec()` and statement `run()/get()/all()/iterate()`;
- Lifecycle/observability surface: `flush()`, `getState()`, `stats()`, `syncStatus()`, `assertSyncHealthy()`, `updatePolicy()`, `metricsSnapshot()`, `close()`;
- Keep a singleton registry keyed by `(resolve(localPath), resolve(durableDir))` inside the process; worker threads/child processes call that singleton over IPC and must **not** open their own instance.

### 5.2 Generic async adapter (transactions/batched writes)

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
await db.flush();   // force publication; throws ERR_FENCED/ERR_SYNC_STALE on failure
await db.close();   // stop workers and release the lease; call from the PID 1 SIGTERM handler
```

### 5.3 Single-writer handle broker pattern (required for multi-thread/child-process services)

```ts
// Inside the owner process (PID 1): one instance per durable directory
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

// worker_threads / child_process: forward requests only; never open SQLite directly
// port.on("message", ({ sql, args, method }) => reply(ownerFor(cfg)[method](sql, ...args)));
```

### 5.4 Lifecycle sequence

1. **Open**: `acquireLease()` (`owner.json` + `leases/claim-<epoch>`) → start `LeaseHeartbeat` → restore/verify the local hot DB (pending patch replay or full copy) → start publisher worker and watchdog.
2. **Ready**: Open returned, `syncStatus().healthy === true`, `!fenced`.
3. **Steady**: traffic reads/writes through the facade; the publisher worker captures WAL and publishes; use `flush()` for explicit barriers; monitor `stats()` / `syncStatus()` / `getState().seq`.
4. **Degrade/fail**: on `onSyncError` mark NotReady; reject writes by error code; after the target recovers `flush()` clears the stall; `ERR_FENCED` requires restarting the owner process.
5. **Shutdown**: stop accepting writes → drain in-flight transactions → `close()` (publish + stop workers + release lease) → exit within `terminationGracePeriodSeconds`.

### 5.5 Error and health semantics

| Error code / field | Where | Meaning | Action |
|---|---|---|---|
| `ERR_LEASE_HELD` | open / acquire | another live writer holds the lease | wait for the old pod; use `takeover: true` only after confirming no writer exists |
| `ERR_FENCED` (`reason`: `owner_changed` / `lease_expired` / `owner_missing` / `renew_failed` / `fenced`) | write entry / flush | lease lost or stolen | stop writes and restart the owner process; do not retry around it |
| `ERR_SYNC_STALE` | write entry (watchdog) | incremental publication stalled past `syncStallTimeoutMs` | fix the durable target and recover with `flush()`; mark NotReady from the probe |
| `ERR_LOCAL_STORAGE_LIMIT` | write entry | hot + WAL + staged exceeds the local budget | trigger checkpoint/flush or raise `local_storage_limit_bytes` / batch commits |
| `ERR_SYNC_WORKER_EXIT` / `ERR_PUBLISHER_COMMAND` | `flush()` / command | publisher worker exited unexpectedly | restart the owner process |
| `SQLITE_IOERR_DATA` | read (netvfs `page_checksum=1`) | page CRC32C mismatch | quarantine/restore from durable; stop serving that DB |
| `stats().fenced` / `sync.stalled` / `sync.pendingMs` | observability | fencing / stall / unsynced duration | map to readiness and alerts |

## 6. Current boundary with OpenClaw

- **Verified**: OpenClaw-shaped workloads in single-owner-process form (sync/async facades, crash recovery, lease, watchdog, publisher worker) pass driver tests and the stability harness; the real OpenClaw binary passes WebSocket `health`, `sessions.list`, `chat.history`, and cold restart on native SQLite over local XFS and an NFSv4.2 PVC ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18). In shape B, the unmodified real OpenClaw `2026.10.9` Gateway ran on the local `/hot` agent DB while the Rust sidecar published to the NFS PVC: WS probes passed before and after a `chat.send` follow-up (two user messages in `chat.history`), the sidecar reached `seq=8` with 8 patches written (7 pruned), and after `restore` + Gateway restart the WS probe still returned both messages ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22, `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`). Scope: the agent DB was synced; the small state DB stayed on local `/hot`; no model-provider credentials existed in the lab (the user message persisted, no assistant reply); sustained turn load and power loss were not tested. The `v0.2.5` release-binary rerun added a page-identical snapshot comparison after clean shutdown and an explicit Node 24 WAL-unlink drain ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.3, `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`). The 2026-12-25 multi-agent mode validation covered 22 DBs under `agents/` (including subagent/codex-home DBs dynamically created by `openclaw agents add sub2` and `chat.send`), the five sync gate scenarios (no DB yet/no writes/publish stall/capture stall/normal writes), the stale-WAL-tail fix, and `integrity_check=ok` on 4 legacy/nested restored samples ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.5, `examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`). The 2026-12-26 fresh-Pod real-image run covered the global `state/openclaw.sqlite` (auto-detected, seeded before the first chat, restored into a fresh `/hot`) together with the dynamically created `agents/` DBs; it left Gateway config files (for example `openclaw.json`), sustained model-turn load, SIGKILL/power loss, multi-replica writers and single-DB sidecar-before-local-DB waiting unverified ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25, `examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`).
- **Not yet passing**: routing real OpenClaw into embedded SnapshotApply through a preload still fails ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3) because it opens the state DB from several worker threads/child processes at once and keeps read-only `DatabaseSync` connections. Shape B avoids that by leaving the app on stock SQLite; embedded shape A integration still requires precondition #3 first: either implement the process-wide handle broker / read-only proxy (P0 in [`extension-capabilities.md`](extension-capabilities.md) §3), or route every OpenClaw DB access through the owner process over IPC. Shape B's sync gate only affects readiness/Service and alerts; it does not replace shape A's in-process write gate or the handle-broker work.

## 7. References

- [`sidecar/README.md`](../sidecar/README.md): Rust publisher sidecar (shape B) protocol, CLI, control plane, Kubernetes manifest, and limits
- [`sidecar-resource-limits.md`](sidecar-resource-limits.md): sidecar resource starting values and write-load limit recommendations
- [`sidecar/README.zh-CN.md`](../sidecar/README.zh-CN.md): 中文说明
- [`drivers/ts-sqlite/README.md`](../drivers/ts-sqlite/README.md): facade API, test matrix, and limits
- [`extension-capabilities.md`](extension-capabilities.md) §3: multi-handle single-writer P0 gap and follow-up capabilities
- [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18–§22: real OpenClaw, stability, worker, performance, and sidecar end-to-end validation
- `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`: sidecar OpenClaw k3s e2e evidence (WS probes, publish counters, restore hashes)
- `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`: v0.2.5 release-binary rerun, clean-close page comparison, and Node 24 WAL-unlink evidence
- `examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`: multi-agent dynamic DB creation, five-scenario sync gate, stale-WAL-tail fix, and restore verification evidence
- `examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`: multi-agent sidecar + HTTP gate probe manifest

