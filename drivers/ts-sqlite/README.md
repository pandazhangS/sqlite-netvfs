# sqlite-netvfs-driver (TypeScript)

**English** | [简体中文](README.zh-CN.md)

An optional TypeScript SQLite driver layer for OpenClaw-style `node:sqlite` (`DatabaseSync`) workloads on network-backed PVCs. It combines five independent capabilities:

1. **OpenClaw-compatible synchronous facade** — `openOpenClawDatabaseSync()` applies the same filesystem policy as OpenClaw (local → `WAL+NORMAL`, shared filesystem → `DELETE` or `PERSIST` + `FULL`, SSHFS refused) and returns a `DatabaseSync`-shaped object.
2. **Inline `netvfs.so` integration** — with the `netvfs` option it opens `file:<path>?vfs=netvfs`, loads the C extension in the same connection, and exposes its counters and optional `group=1` configuration via SQL.
3. **Driver-level group commit** — `openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` folds concurrent `write()`/`transaction()` callbacks into one SQLite transaction and one `COMMIT` (one fsync group under `synchronous=FULL`).
4. **DeltaStream incremental sync (`src/deltastream/`)** — local hot SQLite + page-level WAL deltas + timed manifest publish on the shared dir, replacing periodic full snapshots; includes incremental group commit, stats-table-driven hot/cold virtual sharding, startup prefetch planning and incremental compaction. Measured **63.96× fewer durable bytes** than periodic full snapshots on the benchmark workload (write amplification 154.26× → 2.41×). See [`../../docs/deltastream.md`](../../docs/deltastream.md).
5. **Snapshot-apply strategy (`SnapshotApplyDatabase`, plus synchronous `SnapshotApplySyncDatabase` for OpenClaw's `DatabaseSync` call sites)** — local hot WAL DB + patch-ahead journal + in-place page writes to a materialized `snapshot.db` on the shared directory, with idempotent crash replay and single-writer lease fencing; no shard rebuild and no compaction. When `durableDir` is detected as a local POSIX filesystem, the factories skip that optimization by default and open SQLite directly at `durableDir/snapshot.db` (`mode: "direct"`, `restoreInfo.mode: "direct"`); pass `fastLocalPath: true` to keep the local-hot path even on a local durable directory. The same instance records driver-internal `runtime_ops`, `runtime_op_spans`, `cold_start_phases` and `query_plan_stats` tables and attributes slow cold start / history queries to a bottleneck (`nfs_read`, `nfs_write`, `metadata_rpc`, `local_fsync`, `sql_scan`, `sql_table_lookup`, `sql_index_lookup`, `temp_sort`, ...). The sync facade wraps `SqliteDriver` directly and mirrors `DatabaseSync`'s `prepare/exec` surface, classifying proxied statements automatically.

No external runtime dependencies: it uses Node's built-in `node:sqlite` (Node 24+; tested on Node 24.14.0, SQLite 3.51.2). Source is erasable TypeScript and runs directly with Node 24's type stripping (older Node 22.6+ can run it with `--experimental-strip-types`).

## Install

The compiled package (`dist/*.js` + `*.d.ts`, no runtime dependencies) is distributed as a GitHub Release asset:

```bash
npm install https://github.com/pandazhangS/sqlite-netvfs/releases/download/v0.2.2/sqlite-netvfs-driver-0.2.2.tgz
```

The native `netvfs.so` (Linux x86_64) and `SHA256SUMS` are attached to the same release.

## Quick start

```ts
import {
  GroupCommitDatabase,
  openOpenClawDatabaseSync,
  openOpenClawGroupCommitDatabase,
  openOpenClawSnapshotApplyDatabaseSync,
  openSnapshotApplyDatabase,
} from "sqlite-netvfs-driver";

// 1) Synchronous drop-in for OpenClaw's new DatabaseSync(path) call sites:
const db = openOpenClawDatabaseSync("/data/openclaw/state.db");
db.prepare("INSERT INTO kv(id, v) VALUES(?, ?)").run(1, "x");
db.close();

// 2) Same facade with the bundled C extension loaded through vfs=netvfs:
const nv = openOpenClawDatabaseSync("/mnt/nfs/state.db", {
  storageKind: "shared_network",
  networkJournalMode: "PERSIST",      // measured +52% vs DELETE on NFSv4.2
  netvfs: { soPath: "/opt/sqlite-netvfs/netvfs.so", group: 0 },
});
console.log(nv.netvfsStats().cnt);    // VFS counters: syncs, writes, bytes, ...
nv.close();

// 3) Driver-level group commit (async call sites):
const gc = openOpenClawGroupCommitDatabase("/mnt/nfs/state.db", {
  storageKind: "shared_network",
  networkJournalMode: "PERSIST",
  windowMs: 2,
  maxBatch: 64,
  netvfs: { soPath: "/opt/sqlite-netvfs/netvfs.so", group: 0 },
});
await Promise.all([
  gc.write((tx) => tx.run("INSERT INTO kv(id, v) VALUES(?, ?)", 1, "a")),
  gc.write((tx) => tx.run("INSERT INTO kv(id, v) VALUES(?, ?)", 2, "b")),
]);
await gc.flush();
console.log(gc.stats());              // { batches, commits, ops, avgBatchSize, ... }
await gc.close();

// 4) Snapshot-apply strategy: local hot DB + durable snapshot.db + patch-ahead journal:
const sdb = await openSnapshotApplyDatabase({
  localPath: "/hot/openclaw/state.db",
  durableDir: "/pvc/openclaw/dsvfs",
  policy: {
    group_commit_window_ms: 5,
    delta_flush_interval_ms: 100,
    local_storage_limit_bytes: 10 * 1024 * 1024,
  },
  runtimeOps: {
    dbPath: "/hot/openclaw/runtime-ops.db",
    exportPath: "/pvc/openclaw/runtime-ops-summary.json",
  },
});
await sdb.write((tx: any) =>
  tx.run("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)", 1, Date.now(), "user", "hi"),
);
await sdb.flush();
await sdb.read(
  (tx: any) => tx.all("SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50", 1),
  {
    phase: "warm",
    op_group: "history_read",
    op_name: "query_session_last50",
    sql_text: "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50",
  },
);
console.log(sdb.runtimeOpsRootCause("query_session_last50")); // { dominant, breakdown: [...] }
console.log(sdb.runtimeOpsSummary());                         // { ops, bottlenecks, cold_start, query_plans, root_causes }
await sdb.close();

// 5) Synchronous SnapshotApply facade for OpenClaw's DatabaseSync call sites:
const sdbSync = openOpenClawSnapshotApplyDatabaseSync(
  "/hot/openclaw/state.db",
  "/pvc/openclaw/state",
  {
    storageKind: "shared_network",
    tickIntervalMs: 20,
    runtimeOps: { dbPath: "/hot/openclaw/runtime-ops.db" },
  },
);
sdbSync.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(
  1,
  Date.now(),
  "user",
  "hi",
);
sdbSync.flush(); // force WAL capture + patch apply; close() also flushes
console.log(sdbSync.prepare("SELECT COUNT(*) AS n FROM messages").get());
console.log(sdbSync.runtimeOpsRootCause("query_recent_sessions"));
sdbSync.close();
```

Durable layout for `SnapshotApplyDatabase` / `SnapshotApplySyncDatabase`: `snapshot.db` (single materialized SQLite file), `patches/patch-NNNNNNNN.dsp` (page delta + CRC), `state.json` (`{ seq, db_size, page_size, updated_at, snapshot }`, where `snapshot` records the durable file's `dev/ino/size/mtime_ns/ctime_ns/change_counter/header_sha256` identity), `policy.json`, and `owner.json`/`leases/` for the single-writer lease. `durableDbPath` can point the materialized snapshot at a native database file (for example `state.db`; relative paths resolve against `durableDir`). When that file exists while `state.json` is missing or invalid, the first open adopts the SQLite file (validates the SQLite header/page size, recovers or cleans native `-wal`/`-shm`/`-journal` sidecars, writes a `seq: 0` `state.json`) and runs the normal cold restore instead of letting `localPath` overwrite it; orphan patches without valid state are rejected (`ERR_DURABLE_ORPHAN_PATCHES`). When patches with `seq > state.seq` are pending, a durable snapshot whose content identity differs from `state.json` (native writes, or SQLite sidecars that needed recovery) makes startup refuse the replay with `ERR_DURABLE_SNAPSHOT_MODIFIED`; a legacy `state.json` without `snapshot` identity throws `ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING`. With no pending patches, opening refreshes the identity and allows re-adoption after native writes. On a local POSIX `durableDir` the default direct mode creates none of the side files: SQLite writes `durableDir/snapshot.db` (WAL) itself and `localPath` is unused. On cold start the pending patches with `seq > state.seq` are replayed idempotently, then `snapshot.db` is copied to `localPath` and verified with `PRAGMA quick_check`. When `localPath` already exists as a regular file, the restore overwrites it in place to keep `dev/ino` stable (`restoreInfo.local_identity_preserved`); missing or failed in-place restores fall back to atomic replacement. A clean `close()` writes a local alignment marker beside `localPath` (`.<basename>.netvfs-align.json`, see `localAlignMarkerPath`); the next open validates the marker against durable `state.json`, the snapshot stat, the snapshot header `change_counter`/`header_sha256`, and the local file stat/header content before consuming it and skipping both the snapshot copy and `PRAGMA quick_check` (`restoreInfo.restore_skipped: true`, `bytes: 0`); a same-size native update is rejected by the header content identity even when timestamps collide. Any local change, durable publish, pending patch, non-empty WAL/journal, fence or crash falls back to a full durable restore. Leases record `boot_id`/`pid_ns`: a dead process in the same host/boot/PID namespace is reclaimed immediately, while a lease from another pod is waited out up to `leaseWaitMs` before `ERR_LEASE_HELD`; a malformed `owner.json` is treated as missing and the old writer is fenced on its next flush (`ERR_FENCED`). `write()`/`read()` accept an optional `SnapshotApplyOpMeta` (`phase`, `op_group`, `op_name`, `sql_text`) so runtime ops and query plans are labelled with the caller's semantic operation. On the snapshot-apply path both facades run WAL capture and patch publication in a dedicated worker thread through the shared `PublisherWorkerHost` (`snapshot-publisher-host.ts` + `snapshot-publisher-worker.ts`): the main thread synchronizes state at write entry, `flush()`, `checkpointLocal()`, `getState()`, `stats()` and related accessors via a `SharedArrayBuffer` + `Atomics` control block; `flush()` sends a `FLUSH` command and waits for its ACK, and `checkpointLocal()` flushes, `PAUSE`s the worker, runs `PRAGMA wal_checkpoint(TRUNCATE)`, then `RESUME`s it. Committed WAL frames keep publishing while the main thread is blocked in synchronous code. `DeltaStreamDatabase` delta uploads still depend on main-thread metrics/manifest. `SnapshotApplySyncDatabase` and the OpenClaw adapter accept `shutdownSignals` (default `true` in the adapter): on `SIGTERM`/`SIGINT` they synchronously `close()`, flush remaining patches, release the lease, and then hand the signal back for default termination. Before switching back to native SQLite, call `inspectSnapshotApplyHandoff()` / `assertCleanSnapshotApplyHandoff()`: it requires no pending patches, no active lease, no SQLite sidecar files, and a durable snapshot content identity matching `state.json`; failures throw `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`.

### Native bare DB <-> SnapshotApply deployment switch

The handoff requires a **single writer at a time**: use Kubernetes `replicas: 1` and `strategy.type: Recreate` (change the existing Deployment in place or scale the old Deployment to 0 and wait for the Pod to terminate before starting the other form). Exit through a clean `close()` (the adapter's default `shutdownSignals` covers this). Before switching back to native, run `assertCleanSnapshotApplyHandoff({ durableDir, durableDbPath })`; pending patches or externally modified snapshots fail explicitly so native never opens a stale snapshot. Do not use `RollingUpdate` for Deployments sharing the same `state.db`.

## Options and OpenClaw policy

`OpenClawAdapterOptions`:

| Option | Default | Meaning |
|---|---|---|
| `storageKind` | auto-detect from `/proc/self/mountinfo` / `statfs` | `local` → `WAL`, `shared_network` → `DELETE`/`PERSIST`, `unsupported` (SSHFS) → throw |
| `networkJournalMode` | `"DELETE"` (stock OpenClaw) | use `"PERSIST"` for single-writer NFS; measured 145.8 vs 95.8 txn/s on NFSv4.2 |
| `synchronous` | `NORMAL` for WAL, `FULL` otherwise | SQLite synchronous mode |
| `lockingMode` | `"NORMAL"` | `"EXCLUSIVE"` keeps the database lock across transactions; single connection per DB only (blocks other connections/processes and snapshot sidecars) |
| `busyTimeoutMs` | `30000` | `PRAGMA busy_timeout` |
| `cacheSizeKiB` | `65536` | negative `PRAGMA cache_size` |
| `tempStore` | `"MEMORY"` | `PRAGMA temp_store` |
| `foreignKeys` | `true` | `PRAGMA foreign_keys` |
| `netvfs` | none | `{ soPath, syncUs?, metaUs?, writeUs?, lockUs?, windowUs?, group?, serialize?, journalCache? }`; values are applied via `netvfs_config()` SQL (the extension reads no env vars) |
| `windowMs` / `maxBatch` | `2` / `64` | group-commit coalescing window and batch cap |
| `driverOptions` | `{}` | extra node:sqlite `DatabaseSync` options (`readOnly`, `timeout`, ...) |
| `fastLocalPath` | `false` | SnapshotApply factories only: keep the local-hot snapshot-apply path when `durableDir` is a local POSIX filesystem; default writes directly to `durableDir/snapshot.db` |
| `durableDbPath` | `<durableDir>/snapshot.db` | SnapshotApply factories only: durable SQLite file path (relative to `durableDir` or absolute); set to `state.db` to adopt a native bare DB directly, creating a `seq: 0` state when `state.json` is missing |
| `shutdownSignals` | `false` on the sync facade; `true` on the OpenClaw adapter | Sync SnapshotApply only: call `close()` to flush patches and release the lease on process signals (`SIGTERM`+`SIGINT` by default, or an explicit signal array); `false` disables |
| `leaseTtlMs` | `10000` | SnapshotApply factories only: single-writer lease TTL in milliseconds |
| `leaseWaitMs` | `leaseTtlMs + 2000` | SnapshotApply factories only: max time to wait for another pod's lease to expire before failing with `ERR_LEASE_HELD`; `0` fails fast |

`detectStorageKind()` recognizes NFS/NFSv4, CIFS/SMB, 9p, virtiofs, Ceph/Gluster, WebDAV and SSHFS. SSHFS/FUSE SSH is refused, matching OpenClaw. `SqliteDriver` mirrors the `DatabaseSync` methods OpenClaw uses (`prepare`, `exec`, `function`, `aggregate`, `location`, `isOpen`, `isTransaction`, `enableLoadExtension`, `loadExtension`, session/changeset helpers).

## Group-commit semantics

- `write(fn)` and `transaction(fn)` are aliases; `read(fn)` is queued in the same order so it observes previous writes. Callbacks are **synchronous** and receive a `TransactionContext` (`run/get/all/exec/prepare` with a prepared-statement cache).
- The first queued operation starts a `windowMs` timer (or flushes immediately at `maxBatch`). All operations collected before the timer fires run in one `BEGIN IMMEDIATE ... COMMIT` on a single writer connection.
- Every callback runs inside its own `SAVEPOINT`. If a callback throws, its savepoint is rolled back and only that caller's promise rejects; other callbacks still commit together. If `COMMIT` itself fails, every successful caller in that batch receives the error.
- Operations in the same batch share one transaction and can see each other's writes (read-your-own-batch); use separate `GroupCommitDatabase` instances if batches need isolation.
- `netvfs group=1` and driver-level group commit are different layers: `group=1` only coalesces VFS `xSync` calls with `syncfs(2)` across database files in one process; the TS driver merges multiple SQL callbacks into one SQLite transaction/commit. Use `group=0` with the driver's group commit.
- `netvfs.journalCache=1` is a single-writer optimisation for `PERSIST` journals: the extension remembers when the retained `-journal` header is zeroed and answers `xAccess`-based hot-journal probes locally, avoiding NFS metadata reads on the read path. A fresh process performs one real probe per database before the cache is populated; do not use it with multiple writers or external journal manipulation.

## Benchmarks

Run:

```bash
node bench/bench.ts --rounds 100 --writers 8 --window-ms 2 --max-batch 64 \
  --netvfs-so /path/to/netvfs.so --json bench/results/nfs-v42.json
```

Method: each mode uses a fresh database; operations are single-row `INSERT`s (`totalOps = rounds × writers`); `native_autocommit` is one synchronous connection doing autocommit; `native_batch_writers` is one synchronous connection with 8 inserts per explicit transaction; `driver_group_commit` is 8 concurrent async writers calling `db.write(tx => tx.run(...))` with `windowMs=2`; `driver_group_commit_netvfs` repeats that with `vfs=netvfs` and `netvfs group=0`; every scenario ends with `PRAGMA integrity_check` and a row-count check.

### Real NFSv4.2 loopback (Node 24.14.0, SQLite 3.51.2, 800 ops)

Source: `bench/results/nfs-v42.json`.

| Mode | native autocommit | manual batch of 8 | driver group commit | netvfs inline + driver group | fsync/op (group) |
|---|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | 714.5 ops/s | **567.2 ops/s** (p50 13.8 ms) | 584.8 ops/s | 0.375 (300 fsync / 800 ops) |
| PERSIST+FULL | 126.9 ops/s | 1,054.2 ops/s | **718.4 ops/s** (p50 9.3 ms) | 656.1 ops/s | 0.50 (400 fsync / 800 ops) |
| WAL+NORMAL | 271.0 ops/s | 2,185.6 ops/s | **1,448.1 ops/s** (p50 4.75 ms) | 1,384.5 ops/s | 0 (page cache) |

### Local ext4 (Node 24.14.0, SQLite 3.51.2, 1,600 ops)

Source: `bench/results/linux-ext4.json`.

| Mode | native autocommit | manual batch of 8 | driver group commit | fsync/op (group) |
|---|---|---|---|---|
| DELETE+FULL | 156.6 ops/s | 1,183.5 ops/s | 963.1 ops/s | 0.375 |
| PERSIST+FULL | 117.6 ops/s | 842.9 ops/s | 739.8 ops/s | 0.50 |
| WAL+NORMAL | 16,698.5 ops/s | 375,606.2 ops/s | 3,663.8 ops/s | 0 |

Interpretation:

- Across 8 concurrent async writers, group commit removes 94–100% of per-operation fsyncs and improves NFS throughput **5.3–6.2×** over autocommit.
- Manual batching of 8 writes is still faster than the driver in this microbenchmark because the driver pays a `SAVEPOINT`/`RELEASE` per callback and a 2 ms timer wait; under WAL the 2 ms window caps throughput near `batchSize / windowMs`. On fsync-heavy paths (DELETE/PERSIST) the gap is small, and the driver batches automatically without changing application batching logic.
- On fast local WAL, keep `windowMs` low (for example 0–1 ms) or batch larger logical transactions; on NFS PERSIST/DELETE, 2 ms is small relative to a 6–10 ms commit.
- `driver_group_commit_netvfs` matches the plain driver within noise; the extension counters confirm `fsync` calls scale with batches (3/batch for DELETE, 4/batch for PERSIST), not with operations.

## OpenClaw-like end-to-end workload

`bench/openclaw-e2e.ts` models the OpenClaw SQLite mode on a cross-node k3s NFSv4.2 PVC: a shared `state.db` (`sessions`, `messages`, `meta`) plus 4 per-agent DBs (`memory`, `agent_state`), seeded with 800 sessions × 20 messages. Timed phases: startup (open 5 DBs + `quick_check`), history read (100× recent-session list + last 50 messages), 120 agent turns (each turn = 4 state statements + 2 agent statements), and 15 history-delete operations (5 sessions + their messages per transaction). The local-hot scenarios run a separate snapshot sidecar that snapshots all 5 DBs to NFS with `VACUUM INTO` every 250 ms. The `ported_snapshot_apply_sync` scenario runs the same sync `DatabaseSync` calls through `openOpenClawSnapshotApplyDatabaseSync`: `/hot` local WAL hot DBs, durable `snapshot.db` + patches on `/pvc`, `/hot` deleted after seeding so startup is a true cold restore, and timing plus runtime ops collected from the facade. All scenarios finish with `integrity_check=ok` and exact row-count checks.

Primary results: cross-node k3s NFSv4.2 static PV (NFS server on Ubuntu `10.254.254.105`, pod pinned to CentOS worker `10.254.254.103`), Node 24.14.0, SQLite 3.51.2, **8 sequential runs** (`bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`, 9 scenarios each). Ranges show min–max; medians and multipliers use the same 8-run set (baseline median 80.3 turns/s). The stock baseline spread is wide (34.3–114.6), so read multipliers as approximate and alongside the ranges.

`1+1+1` is the cumulative all-layer stack: adapter local policy + TS driver group commit (`windowMs=0`) + `netvfs.so` + local-hot `WAL+NORMAL` + 250 ms snapshot sidecar. `EXCLUSIVE` is omitted because it blocks the snapshot sidecar reader; `journal_cache` is loaded but has no cold `-journal` to cache under WAL.

“Stock OpenClaw NFS baseline” means OpenClaw's default network-filesystem policy: `journal_mode=DELETE`, `synchronous=FULL`, synchronous `DatabaseSync`, with no driver group commit and no `netvfs.so` loaded. It is the control for this same E2E workload; the single-connection NFS benchmark (`benchmarks/results/nfs_single.json`) separately reports native sqlite3 single-connection autocommit `txn/s`.

| Scenario | Startup (ms) | History read p50 (ms) | Turns/s (min–max; median) | vs baseline (median) | Delete 5-session txn mean (ms) |
|---|---|---|---|---|---|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` (no group commit/extension) | 5.8–8.8 | 0.091–0.164 | 34.3–114.6; 80.3 | 1× | 2.2–7.3 |
| Ported NFS: PERSIST+FULL, sync | 7.3–20.7 | 0.161–0.270 | 42.5–77.2; 51.1 | ~0.64× | 2.1–3.3 |
| Ported NFS: PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache` (sync) | 6.3–10.2 | 0.061–0.097 | 87.7–130.2; 102.2 | ~1.3× | 1.4–5.9 |
| Ported NFS: PERSIST+FULL + driver group commit | 7.4–15.1 | 0.160–0.230 | 161.9–688.5; 465.2 | ~5.8× | 4.3–14.3 |
| Ported NFS: PERSIST+FULL + driver group commit + EXCLUSIVE | 6.4–10.1 | 0.061–0.116 | 425.7–1090.6; 687.1 | ~8.6× | 3.7–6.7 |
| Ported direct-NFS full stack: PERSIST+FULL + group commit + EXCLUSIVE + netvfs `journal_cache` | 6.5–10.7 | 0.059–0.110 | 425.3–1000.5; 603.5 | ~7.5× | 3.8–6.4 |
| Local hot WAL+NORMAL + 250 ms snapshot sidecar to NFS (sync driver) | 6.1–8.9 | 0.067–0.078 | 1,706.8–2,357.6; 2,102.2 | ~26× | 0.2–0.4 |
| **Ported 1+1+1 all-layer: local hot WAL+NORMAL + group commit (`windowMs=0`) + netvfs extension + 250 ms snapshot sidecar** | **6.8–7.2** | **0.067–0.071** | **2,332.2–2,765.9; 2,518.2** | **~31×** | **1.4–1.6** |
| Local WAL reference (no snapshot, RWO shape) | 6.3–7.8 | 0.069–0.083 | 1,496.3–3,525.9; 3,418.6 | ~43× | 0.2–0.3 |

Observations:

- The PERSIST read/startup penalty appears on this path (read p50 0.161–0.270 ms vs stock 0.091–0.164 ms; startup 7.3–20.7 ms). Root cause (loopback probe): PERSIST keeps a zeroed `-journal`, so SQLite opens and reads its header to check for a hot journal at each read transaction/open; read p50 was 0.010 ms (DELETE) vs 1.037 ms (PERSIST). `locking_mode=EXCLUSIVE` removes repeated per-transaction probes with one connection per DB, and `netvfs journal_cache=1` removes repeated probes after the header state is observed in-process; together the sync path restores read p50 to 0.061–0.097 ms and reaches a 102.2 median (~1.3×). `PERSIST+FULL` alone measured 51.1 median (~0.64×).
- Driver group commit is the main direct-NFS gain: median 465.2 turns/s (~5.8×), and group commit + `EXCLUSIVE` reaches 687.1 (~8.6×) with read p50 0.061–0.116 ms. The direct-NFS full stack with `journal_cache` measured 603.5 (~7.5×), so the extension shows no stable incremental gain once group commit is enabled. `EXCLUSIVE` requires one connection per DB; group commit requires routing writes through `write()` in one process per DB.
- The local-hot sync scenario reached a 2,102.2 median (~26×), and the cumulative `1+1+1` stack reached a 2,518.2 median (~31×, about 1.2× over local-hot alone). In the 1+1+1 stack the 5-DB snapshot cycle measured **34.6–76.6 ms mean / 36.7–120.2 ms max** (medians 50.8 / 54.7 ms), giving a pod-loss RPO of roughly 250 ms + one cycle (median bound ~305 ms, worst observed bound ~370 ms). The local WAL reference without snapshot reached a 3,418.6 median (~43×), but it has no PVC snapshot.
- Local storage needs `windowMs=0` for group commit: with the default NFS-oriented 2 ms window the same local stack was slower than local-hot alone (median ~1,585 vs ~2,105 turns/s in a separate 8-run set). The 1+1+1 scenario sets `windowMs=0` internally.
- Run-to-run variance is large on this path (host/network jitter); report medians and ranges. The container-loopback run below gave different multipliers and is not a universal baseline.
- A fresh process still performs one real hot-journal probe per DB; the cache is populated by VFS-observed journal writes/reads in that process. `EXCLUSIVE` and `journal_cache` assume one writer; do not use them with multiple connections per DB, snapshot sidecars, or multiple hosts.
- Container-loopback reference (same-host Docker NFSv4.2, `bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`, 3 runs): stock 13.6–14.8 turns/s, PERSIST 18.5–20.4, direct-NFS full stack 245.0–261.6 (~17–19×), local-hot 1,817.8–1,975.5 (snapshot 88.9–113.1 ms mean / 90.7–133.9 ms max). The PERSIST read penalty was much larger there, so `journal_cache` helped more; those multipliers are environment-specific.
- **Sync SnapshotApply on the same cross-node PVC** (`bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`, one sequential run of 7 scenarios, Node 24.24.0 / SQLite 3.54.1): 948.1 turns/s (p50 0.133 ms / p95 0.314 ms; 13.9× the same-run stock 68.4), history read p50 0.099 ms, delete p50 0.304 ms. State DB cold restore is 23.25 ms internal for a 2.01 MB snapshot (`local_copy` 15.72 ms, `quick_check` 4.88 ms, lease 3.59 ms); total 5-DB startup 253.69 ms includes five runtime-ops recorder schema inits. Durable writes: 4 patches per DB (state 205 KB journal + 205 KB apply; agents 94 KB + 94 KB each), zero compaction; all 5 `snapshot.db` files pass `integrity_check` with exact counts (725 sessions / 14,590 messages). Runtime-ops root cause: cold start `nfs_read` 60.5% + `metadata_rpc` 18.9% + `verify_cpu` 18.8%; `patch_apply` `nfs_write` 50.7% + `local_io` 34.1%; warm history reads `sql_table_lookup` 86–100% (0.024–0.038 ms p50 on the local hot DB, next lever is a covering index for the recent-session list). The sync timer applies patches on the main thread (~6 ms per apply here); yields between turns drive it.
- **NFSv3 PVC** (`bench/results/openclaw-e2e-k3s-nfsv3-pvc.json`, `openclaw-deltastream-k3s-nfsv3-pvc.json`, same cross-node setup with `vers=3,hard,timeo=600,retrans=2,local_lock=none`): `ported_snapshot_apply_sync` reaches 597.7 turns/s (20.8× the same-run v3 stock 28.8, 5.3× v3 group commit 113.0), history p50 0.105 ms, state cold restore 28.50 ms (2.01 MB), all 5 snapshots `integrity_check=ok` with zero compaction. On the 48-round DeltaStream harness, inline Snapshot-apply writes 12.61 MB total vs 315.41 MB for full snapshots (~25× less), restores in 40.34 ms vs 509.39 ms for delta golden (12.6×), driver restore 48.41 ms, crash replay 59.97–78.60 ms (1 patch / 10–22 pages). `local_lock=none` forwards SQLite locks to the server NLM; same-node two-process `BEGIN IMMEDIATE` contention returned `database is locked` while `ss -tn` showed the nlockmgr connection (cross-node NLM still to verify on a production NAS). v3 is 63% of v4.2 throughput here; prefer v4.2 when selectable.
- This is workload emulation, not the OpenClaw binary; the real `openclaw doctor`/Gateway end-to-end path remains H12. See `../../docs/adoption-guide.md` for layer-by-layer adoption and `../../docs/validation-report.md` §12, `../../docs/validation-snapshot-apply.md` §15.3 and §16 for the cross-node run details.

## DeltaStream incremental sync

```ts
import { openDeltaStreamDatabase } from "../src/index.ts";

// Local hot DB + delta stream to the shared durable directory (NFS/PVC).
const ds = await openDeltaStreamDatabase({
  localPath: "/local/hot/state.db",
  durableDir: "/mnt/pvc/state-replica",
  autoStart: true,                       // background tick: capture + timed delta flush
  policy: { delta_flush_interval_ms: 100, adaptive_batching: 1 },
});
await ds.write((tx) => tx.run("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)", 1, Date.now(), "user", "hi"));
await ds.flush();                        // or wait for the timer
console.log(ds.stats().counters);        // uploads, deltaBytesUploaded, walFramesCaptured, deltaPagesUploaded
console.log(ds.stats().policy);          // adaptive group-commit/delta/prefetch policy

// Restore a fresh instance from durable shards + delta chain:
const restored = await openDeltaStreamDatabase({
  localPath: "/local/hot/restored.db",
  durableDir: "/mnt/pvc/state-replica",
  autoStart: false,
});
```

- Write path: SQLite runs locally (`WAL+NORMAL`, `wal_autocheckpoint=0`); committed WAL frames are parsed and coalesced into `DSDELTA1` page-delta segments published through immutable manifests + atomic `LATEST`. SQLite never runs on NFS.
- Local budget coupling: `recommendPolicy` grows group-commit/delta coalescing under low pressure (and only with workload activity), shrinks and checkpoints/trims under high local pressure, and backpressures `write()` with `ERR_LOCAL_STORAGE_LIMIT` when the budget cannot be drained.
- Sharded/on-demand mode: `mode: "sharded"` + `shardvfsSo` writes `<local>.dscatalog` with hot/prefetch shard lists for the planned C `shardvfs` extension; the TS reference for planning, bounded page cache and remote page resolution lives in `src/deltastream/{prefetch,shard-store}.ts`. The C VFS pushdown (so stock SQLite drivers need no wrapper) is specified in `../../docs/deltastream.md` §6 and is not built yet.
- Benchmarks: `node bench/deltastream-bench.ts --out bench/results/deltastream-bench.json` (old full snapshot vs DeltaStream, per-commit vs group-commit deltas, cold-cache reference, compression). Results: `bench/results/deltastream-bench.json`; analysis: `../../docs/deltastream.md`.

## Optional SQLite metrics

`openSnapshotApplyDatabase`, `openSnapshotApplyDatabaseSync` and `openOpenClawSnapshotApplyDatabaseSync` accept `metrics?: boolean | SqliteMetrics | SqliteMetricsOptions`. It is off by default and creates no SQLite file: fixed counters, log-bucket histograms, `byOp` totals and an optional bounded `recent` ring are kept per category (`cold_start`, `query`, `write`, `commit`, `maintenance`). Read with `db.metricsSnapshot()` (returns `null` when off) and reset with `db.resetMetrics()`.

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  runtimeOps: false,                          // isolate the lightweight metrics
  metrics: { recentLimit: 64, sqlLength: 80, onEvent: (e) => { /* OTel/Prom/stderr */ } },
});
db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(1, Date.now(), "user", "hi");
const snap = db.metricsSnapshot();             // cold_start / query / write / commit / maintenance + byOp + recent
db.resetMetrics();
```

Overhead on the k3s worker (`bench/metrics-overhead.ts --ops 20000 --rounds 5`, medians, runtime-ops off; `bench/results/metrics-overhead-k3s-nfsv4.json` / `-nfsv3.json`): about **0.2–1.1 us per statement** with `metrics: true` (aggregates + 64 recent). In-transaction inserts show the largest relative delta (13.9–17.3%, +0.24–0.45 us) because the local hot baseline is only ~2.6 us; autocommit writes (12.8–13.0 us, WAL fsync dominated) grow 1.5–7.8%. `recentLimit: 0` (aggregates only) lowers the cost to roughly +0.2–0.4 us for writes. `metricsSnapshot()` costs 6–14 us per call, so sample it rather than calling per statement; event callbacks are the caller's cost. With `runtimeOps: false` and metrics off, the statement hot path skips `performance.now()`/`recordStatement` and reuses a bounded SQL-classification cache (see Hot-path performance below). The overhead runs on the local hot connection and is independent of the NFS protocol.

## Incremental sync stall watchdog

`SnapshotApplyDatabase`, `SnapshotApplySyncDatabase` and `DeltaStreamDatabase` (including `openOpenClawSnapshotApplyDatabaseSync`) carry an incremental sync watchdog. A successful local write marks pending data; if no fully successful durable sync (patch/delta publish plus state/manifest advance) happens within `syncStallTimeoutMs` (default `30000`, `0` disables), the watchdog stops the bleeding:

- `onSyncError(error, status)` fires once (callback exceptions are swallowed and never break the sync loop); `error.code === "ERR_SYNC_STALE"` with `stalledMs`, `thresholdMs`, `lastError`, `pendingSinceMs`.
- Every subsequent write statement/transaction (including `COMMIT`) throws `SyncStaleError` (`ERR_SYNC_STALE`) before touching the local DB; reads stay available. Failed sync attempts (`tick`, publish, lease errors) record `lastError`/failure count and start the pending clock from the failure when nothing was pending.
- `flush()` (or a later fully successful background `tick`) clears pending and the stall, re-enabling writes. `syncStatus()`/`stats().sync` report `enabled/healthy/stalled/pendingMs/lastSuccessAtMs/lastFailureAtMs/lastError/consecutiveFailures/stalls`; `assertSyncHealthy()` is a manual probe. `direct` mode has no incremental stream, so the watchdog is disabled.

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  syncStallTimeoutMs: 30_000,
  onSyncError: (err, status) => {
    // Report to OTel/Prom/alerting and stop business writes while the loss window grows
    console.error(err.code, err.message, status.pendingMs);
  },
});
```

Limitation: threshold checks depend on the main-thread event loop or the synchronous `assertSyncHealthy()` call at write entry. Both SnapshotApply facades already capture WAL and publish patches in a worker thread, but `DeltaStreamDatabase` delta uploads still depend on main-thread metrics/manifest; if an NFS `fsync`/`write` hangs the main thread or worker, pair this with a process-level health check and lease-fenced restart.

## Lease heartbeat worker

The durable single-writer lease is renewed by a dedicated `worker_threads` worker (`src/deltastream/lease-heartbeat.ts` + `lease-heartbeat-worker.ts`), started right after `acquireLease()` for `SnapshotApplyDatabase`, `SnapshotApplySyncDatabase` and `DeltaStreamDatabase` (both async and sync paths). It renews every `max(100, ttl/3)` ms by default, independent of the main-thread timer/event loop.

Why: under a busy synchronous Gateway workload, the old main-thread renewal tick could be starved past the lease TTL, fencing a healthy writer out of its own store. The worker keeps renewing while the main thread is blocked in JavaScript, synchronous SQLite, or a synchronous filesystem call.

- A shared `SharedArrayBuffer` (`STOP`, `DONE`, `LOST`, `LOST_REASON`) carries control and status. Write entry points (`write()`, synchronous SQL/`COMMIT` paths, `ensureCapacityForWrite()`) call `assertLeaseForWrite()` before touching the local DB: it checks `fenced`, reads `LOST` directly with `Atomics.load` (no event-loop dependency), then renews inline if the interval elapsed.
- When the lease is genuinely lost (`owner_missing`, `owner_changed`, `lease_expired`, reported by the worker), the next write fails with `ERR_FENCED` and the `reason`, without modifying the local DB. The `onLost` callback also sets `fenced`, records `lastError`, and marks the watchdog failed.
- `close()` stops the timer first, keeps the heartbeat alive through the final flush/publish, then in `finally` asks the worker to stop and waits up to 2 s (`Atomics.wait` on `DONE`). `owner.json` is released only after the worker confirms it stopped; otherwise the lease is left to expire so release cannot be followed by a heartbeat that resurrects `owner.json`.
- If the worker cannot start synchronously, the classes fall back to the existing main-thread renewal checks in `tick`/`flush`/write paths.

Limitation: if the NFS syscall itself hangs in an uninterruptible state, neither the main thread nor the worker can complete a renewal; the lease expires and fencing rejects writes. Pair this with a process-level health check and pod restart policy. While open, the heartbeat adds one small `owner.json` atomic write + fsync every `ttl/3` (default TTL is 10 s).

## Publisher worker (SnapshotApply WAL capture and patch publication)

On the snapshot-apply path, `SnapshotApplyDatabase` and `SnapshotApplySyncDatabase` share `PublisherWorkerHost` (`src/deltastream/snapshot-publisher-host.ts`). Its `snapshot-publisher-worker.ts` runs on a dedicated `worker_threads` thread and performs WAL frame capture, page coalescing, atomic patch-journal writes, page application to `snapshot.db`, `state.json` advancement, patch pruning and usage accounting. The control block and counters live in a `SharedArrayBuffer`; `Atomics` carries commands/ACKs (`FLUSH`/`PAUSE`/`RESUME`/`STOP`), write generations (`SP_WRITE_GEN`/`SP_SYNCED_GEN`), fenced/error state and backpressure flags without depending on the event loop; telemetry is merged into metrics/runtime-ops over a `MessageChannel`.

- Write entry points sync worker state before lease, watchdog and backpressure checks; after a commit `write()` increments the write generation, and the worker only reports success once its synced generation covers all committed writes.
- The worker runs `verifyFence()` before publishing; if the lease was stolen it returns `ERR_FENCED` (with `reason`) through the error buffer and ACK status, and the main thread records `lastError`, sets `fenced`, and rejects later writes.
- `checkpointLocal()` flushes and pauses the worker, runs `PRAGMA wal_checkpoint(TRUNCATE)`, then resumes it; `close()` stops the worker before `db.close()`.
- If the worker cannot start, the class falls back to the existing main-thread `tick` timer. `DeltaStreamDatabase` delta uploads still run on the main thread.

`test/snapshot-publisher-worker.test.ts` (6/6) covers sync and async facades: durable `seq` advances while the main thread is blocked in `Atomics.wait`, counters merge and rows match after reopen; the watchdog stays healthy during the block; and after `owner.json` is stolen, `flush()` throws `ERR_FENCED`, later writes are rejected, and `state.json` does not advance.

Pod deployment preconditions (one owner process, normally container PID 1, all access through one facade instance), the file/config schema, the A/B/C shape selection and the minimal landing checklist are in [`../../docs/incremental-sync-pod-integration.md`](../../docs/incremental-sync-pod-integration.md). For apps that can keep stock SQLite on a local hot DB (real OpenClaw opens the state DB from multiple threads/child processes), shape B is implemented as a native Rust publisher sidecar in [`../../sidecar/`](../../sidecar/README.md); it owns the lease, WAL tailing, publication and restore without Node.js.

## Hot-path performance (extension and driver)

- `src/netvfs.c`: page-checksum CRC32C dispatches at runtime to x86_64 SSE4.2 with a slice-by-8 fallback; `NetFile.is_journal` is cached at open; `nf->writes` is an atomic release-add (no `g_mu` on the hot path); histogram bucket selection uses `clz`.
- Driver (`snapshot-apply-sync.ts`, `snapshot-publisher-host.ts`, `sync-watchdog.ts`): cached statement classification (bounded Map), cached Proxy hot-method closures, a metrics/runtime-ops-off fast path that skips `performance.now()`/`recordStatement`, a `workerNeedCheckpoint` gate over the read-only control block, and a zero-BigInt publisher `gate()` reading 4 control atomics plus `nums32`.
- Measured: `checksum_t0` scan 52.0 → 9.3 ms (checksum overhead vs plain scan +614% → +38%), insert 69.1 → 55.1 ms, update 28.2 → 13.3 ms (`../../benchmarks/results/ext-perf-{before,after}.json`); with metrics and runtime-ops off, in-transaction write 9.057 → 2.408 µs/op, query 10.761 → 6.054 µs/op, autocommit write 72.55 → 57.01 µs/op (`bench/results/metrics-overhead-{before,after}.json`; local Windows 3-round medians, ±30% noise).
- `runtimeOps` is enabled by default and writes a local `runtime-ops.db`; pass `runtimeOps: false` and `metrics: false` for the lower-overhead production path. Details and limits: [`../../docs/validation-openclaw-sidecar.md`](../../docs/validation-openclaw-sidecar.md) §21.

## Tests

```bash
node --test test/*.test.ts                       # Node 24 (includes deltastream.test.ts)
NETVFS_SO=/path/to/netvfs.so node --test test/*.test.ts   # also runs netvfs tests (Linux)
SHARDVFS_SO=/path/to/shardvfs.so node --test test/*.test.ts  # also runs sharded VFS test when built
```

Covers: `DatabaseSync` surface compatibility, OpenClaw policy/pragma application and SSHFS rejection, group-commit batching and row integrity, savepoint error isolation, async-callback rejection, clean close/reopen integrity, WAL checkpoint, `lockingMode=EXCLUSIVE`, adapter behavior, inline netvfs counters, `journal_cache`, inline `netvfs group=1` syncfs path, async + synchronous SnapshotApply (cold restore, crash replay, lease, runtime-ops attribution, query plans), the OpenClaw sync SnapshotApply factory, optional lightweight metrics (aggregation, histograms, callback/recent ring, sync/async rollup), the incremental sync stall watchdog (threshold callback, `ERR_SYNC_STALE` fail-closed writes, flush recovery), the lease heartbeat worker (main thread blocked with `Atomics.wait` past the TTL for all three DB classes, synchronous `ERR_FENCED` takeover detection without an event-loop turn, no `owner.json` resurrection after close), and the SnapshotApply publisher worker (publication and counter merge during a blocked main thread for both facades, watchdog health, `ERR_FENCED` after lease theft without advancing durable state).

Stability harness: `node bench/incremental-sync-stability.ts --out bench/results/incremental-stability-local.json` runs seven business scenarios (session/chat lifecycle, burst turns, large payloads, long import transaction, burst-idle-resume, read-heavy dashboard, and a durable write fault) against both incremental implementations, closing and reopening from the durable copy to compare counts, content digest and `integrity_check`. All 14 runs pass locally and on k3s `/hot` and `/pvc` (`bench/results/incremental-stability-{local,k3s-hot,k3s-pvc}.json`): non-fault scenarios report 0 stalls, the fault scenario fires one `onSyncError` at the threshold, rejects the blocked write with `ERR_SYNC_STALE`, and recovers via `flush()` with matching digests and `integrity ok`.

## Files

```
drivers/ts-sqlite/
├─ src/sqlite-driver.ts      # DatabaseSync-compatible wrapper + netvfs VFS/extension loading
├─ src/group-commit.ts       # single-writer group-commit queue with per-callback savepoints
├─ src/openclaw-adapter.ts   # storage detection, OpenClaw policy, sync/group-commit/snapshot-apply factories
├─ src/sqlite-metrics.ts     # optional lightweight in-memory metrics collector
├─ src/deltastream/          # delta-stream + snapshot-apply runtime, WAL parser, durable lease + heartbeat/publisher workers, runtime-ops stats, prefetch, shard store, sync stall watchdog
├─ src/index.ts              # exports
├─ test/driver.test.ts       # node:test suite
├─ test/deltastream.test.ts  # delta-stream codec/restore/coalescing/compaction/policy/cache tests
├─ test/snapshot-apply.test.ts / snapshot-apply-sync.test.ts / runtime-ops.test.ts / sqlite-metrics.test.ts / sync-watchdog.test.ts / lease-heartbeat.test.ts
├─ bench/bench.ts            # reproducible microbenchmark script
├─ bench/openclaw-e2e.ts     # OpenClaw-like end-to-end workload (startup/read/turns/delete/snapshot/snapshot-apply)
├─ bench/deltastream-bench.ts # full-snapshot vs delta-stream + cold-cache/compression benchmark
├─ bench/metrics-overhead.ts # off/on/on_min/on_callback statement and open/close overhead benchmark
├─ bench/incremental-sync-stability.ts # 7 business scenarios × 2 incremental classes stability harness
└─ bench/results/            # raw JSON (linux-ext4, nfs-v42, openclaw-e2e-nfs*, openclaw-*-k3s-nfsv3-pvc, metrics-overhead-k3s-*, incremental-stability-*)
```

## Limits

- OpenClaw's `sqlite-wal.ts` uses a synchronous `DatabaseSync` API; the group-commit driver requires changing write call sites to `await db.write(tx => ...)`. `openOpenClawSnapshotApplyDatabaseSync` is a drop-in synchronous facade without call-site changes; both lease renewal and SnapshotApply WAL capture/patch publication run in worker threads, so publication continues while the main thread is blocked. `DeltaStreamDatabase` delta uploads still depend on main-thread metrics/manifest (not migrated); if an NFS syscall hangs inside the worker, the lease still expires and fences, so pair it with a process-level health check and pod restart.
- `node:sqlite` is still marked experimental by Node; validate against your Node/OpenClaw version.
- Group commit is single-process and single-writer. It does not make multi-writer network filesystems safe; keep `replicas: 1`, `Recreate`, and the single-writer constraints from `../../docs/pvc-guide.md`. In a pod, incremental-sync owners must follow the single-owner precondition (normally container PID 1) in [`../../docs/incremental-sync-pod-integration.md`](../../docs/incremental-sync-pod-integration.md) until a handle broker exists.
- `lockingMode: "EXCLUSIVE"` holds the database lock across transactions and prevents other connections/processes (including snapshot sidecars) from opening the DB; use it only when each database has exactly one connection.
- `netvfs.journalCache` relies on the single-writer invariant and caches journal-header state in process memory; a fresh process performs one real hot-journal probe per DB. It skips only journals observed cold through this VFS and never masks a hot/uncommitted journal.
- Payloads here are small single-row inserts. Multi-statement callbacks work but each batch is still bounded by `maxBatch` and one commit; measure your workload before choosing `windowMs`.
- DeltaStream asynchronous delta uploads bound loss to one unflushed delta window (default 100 ms) on process crash; the C `shardvfs` extension/extension-side WAL capture is designed but not built or verified. Benchmark latency numbers are from local disk, not NFS.
