# sqlite-netvfs

**English** | [简体中文](README.zh-CN.md)

SQLite loadable VFS extension and validation toolkit for **SQLite on network-backed Kubernetes PVCs** (NFS/CephFS RWX, Ceph RBD/Longhorn RWO, and local-hot + snapshot patterns).

`netvfs.so` wraps the stock `unix` VFS and adds:

- **Storage latency modeling** (`sync_us`, `meta_us`, `write_us`, `lock_us`, optional serialized server model) to test pragma/transaction strategies before touching production storage.
- **VFS operation and byte counters** (`opens`, `deletes`, `reads`, `writes`, `write_bytes`, `syncs`, `fsync`, `syncfs`, `locks`…) exposed via SQL, so per-transaction RPC amplification and write amplification are measurable.
- **Optional `syncfs(2)` group commit** across multiple databases in one process (disabled by default; evaluate on the target storage first).
- **Optional cold-journal cache for `PERSIST`** (`journal_cache=1`, disabled by default): under the single-writer assumption, skips repeated NFS hot-journal probes once the VFS has observed the retained `-journal` header is zeroed.
- **Page checksums, fault injection and per-op latency histograms** (implemented P0): with `page_checksum=1` and an 8-byte database reserve set by `netvfs_reserve_bytes()`, full-page writes store a CRC32C + `NFCK` tail and full-page reads return `SQLITE_IOERR_DATA` on mismatch; `netvfs_fault(op, after, kind[, count[, path_suffix]])` injects `eio`/`enospc`/`short_read`/`short_write`/`torn_write`; `timing=1` records 32-bucket histograms for nine op classes via `netvfs_hist()`. Verified by `tests/test_vfs_features.py` (9/9) and part of `make test`.
- **DeltaStream incremental replication layer** (`drivers/ts-sqlite/src/deltastream/`): page-level WAL deltas, incremental group commit + timed manifest sync to replace periodic full snapshots, plus statistics-table-driven hot/cold virtual sharding, bounded page-cache reference and incremental compaction. On the 2026-12-22 benchmark workload it writes **63.96× fewer durable bytes** than periodic full snapshots (write amplification 154.26× → 2.41×); see [`docs/deltastream.md`](docs/deltastream.md).
- **Snapshot-apply strategy + runtime-ops root-cause tables** (`SnapshotApplyDatabase` async and `SnapshotApplySyncDatabase` for OpenClaw's synchronous `DatabaseSync` call sites): local hot WAL DB + patch-ahead journal + in-place page writes to a materialized `snapshot.db` on the PVC, idempotent crash replay, single-writer lease fencing, zero compaction; an OpenClaw-shaped k3s cross-node NFS run measured 948.1 turns/s (13.9× the same-run stock 68.4), 23.25 ms state cold restore for a 2.01 MB snapshot, exact 725 sessions / 14,590 messages with `integrity_check=ok`. `runtime_ops` / `runtime_op_spans` / `cold_start_phases` / `query_plan_stats` attribute cold start, history reads and patch apply to concrete bottlenecks; see [`docs/validation-snapshot-apply.md`](docs/validation-snapshot-apply.md) §15 and [`docs/zh-CN/sqlite-netvfs-adoption-validation-v2.md`](docs/zh-CN/sqlite-netvfs-adoption-validation-v2.md). On the snapshot-apply path both facades capture WAL and publish patches in a dedicated worker thread (`snapshot-publisher-host.ts` / `snapshot-publisher-worker.ts`), so committed frames keep publishing while the main thread is blocked; `DeltaStreamDatabase` delta uploads remain main-thread.
- **Native Rust publisher sidecar** (`sidecar/`, `netvfs-sidecar 0.1.0`): deployment shape B for apps that keep stock SQLite on a local hot DB; the sidecar exclusively owns the PVC lease, tails `<db>-wal`, applies patch-ahead page deltas to `snapshot.db` and advances `state.json`, with `seed`/`run`/`restore`/`ctl`, a TCP or Unix control plane, an HTTP sync gate (`--gate-listen` `/ready` and `/live`, `ctl gate`/`--require-gate`), multi-agent mode (`--agents-root`/`--durable-root`) that discovers, auto-seeds and restores per-agent and dynamically created subagent DBs, configurable graceful-shutdown drain/finish budgets (SIGTERM/SIGINT and synchronous `ctl stop`/`ctl drain`), a [`sidecar/Dockerfile`](sidecar/Dockerfile), and no Node.js runtime. Verified on real OpenClaw 2026.10.9 on k3s (421 MB agent DB, WS health/history/`chat.send`, 8 patches published, restore with matching SHA-256, cold restart), plus a five-scenario sync-gate k3s run covering 22 DBs, runtime subagent DB creation, a stale-WAL-tail fix and 4 restores with `integrity_check=ok`. See [`sidecar/README.md`](sidecar/README.md) and [`docs/incremental-sync-pod-integration.md`](docs/incremental-sync-pod-integration.md) §1.3.

The repository also ships **measured validation results**, crash/integrity tests, a Kubernetes PVC usage guide, a migration runbook, and an **OpenClaw 2.x SQLite migration example**.

---

## Repository layout

```
sqlite-netvfs/
├─ README.zh-CN.md                 # Chinese README
├─ netvfs.so                       # prebuilt x86_64 Linux .so (sha256 6dda4664…d30ac991)
├─ src/netvfs.c                    # extension source (C)
├─ Makefile                        # build / test / bench targets
├─ python/sqlite_netvfs.py         # Python loader + pragma presets
├─ tests/
│  ├─ test_smoke.py                # extension load, counters, latency, group commit
│  ├─ test_classic.py              # classic SQLite ACID/locking/backup/recovery suite
│  └─ test_vfs_features.py         # page checksums, fault injection, timing histograms
├─ drivers/ts-sqlite/              # optional TS driver: OpenClaw adapter, group commit, inline netvfs
├─ sidecar/                        # native Rust publisher sidecar (shape B; MSRV 1.71) + Dockerfile
├─ scripts/                        # benchmark + crash + snapshot + real-NFS harness
├─ benchmarks/results/             # raw JSON results (simulated + real NFSv4.2)
├─ docs/
│  ├─ adoption-guide.md            # layer-by-layer gains and combination choices
│  ├─ pvc-guide.md                 # how to choose and configure a PVC pattern
│  ├─ migration-runbook.md         # safe switch / migration / rollback checklist
│  ├─ validation-report.md         # measured results and H1-H14 coverage (§1–§14)
│  ├─ validation-snapshot-apply.md # validation report part 2: SnapshotApply, NFSv3 PVC, and metrics (§15–§17)
│  ├─ validation-openclaw-sidecar.md # validation report part 3: real OpenClaw, publisher workers, and sidecar e2e (§18–§26)
│  ├─ deltastream.md               # incremental delta stream, cold-load research, extension pushdown plan
│  ├─ runtime-ops-and-index-layer.md # runtime-ops tables, slow root-cause tracing, index-layer plan
│  ├─ extension-capabilities.md    # community extension capability survey; C-layer vs driver-layer split
│  ├─ incremental-sync-pod-integration.md # Pod preconditions (PID 1 single owner), topology, and file schema (§1–§3)
│  ├─ incremental-sync-integration-schema.md # integration config, API shapes, OpenClaw boundary (§4–§7)
│  ├─ data-guarantees.md           # what is verified, what is not
│  ├─ nfs-lab.md                   # reproduce the NFSv4.2 test endpoint with Docker
│  ├─ s3-object-store.md           # optional S3 object-store durable backend (design and protocol, §1–§10)
│  ├─ s3-implementation-notes.md   # S3 OpenDAL evaluation, implementation status, residual risks (§11–§14)
│  ├─ s3-k3s-lab.md                # S3 k3s MinIO verification lab and measured run
│  ├─ sidecar-resource-limits.md   # sidecar Kubernetes resource starting points and write-load limit recommendations
│  ├─ roadmap.md                   # follow-up roadmap (S3 fragmentation/flattening, request budget, retention, calibration)
│  └─ zh-CN/                       # Chinese translations of these docs (plus sqlite-netvfs-adoption-validation-v2.md)
└─ examples/
   ├─ python_open.py
   ├─ k8s/                         # generic PVC manifests (RWO, RWX NFS, local-hot)
   └─ openclaw-migration/           # OpenClaw 2.x migration guide, tools, manifests
```

---

## Release artifacts

- [`v0.2.8`](https://github.com/daidaiJ/sqlite-netvfs/releases/tag/v0.2.8): `netvfs-sidecar-0.1.0-linux-x86_64` (adds page-level ReSync so frames checkpointed/truncated/reused out of the WAL before capture are recovered from the local main DB against `snapshot.db`, with real-file-size `db_size` for VACUUM shrinks and `resync_pending` gate accounting; adds the bundled-SQLite `netvfs-sidecar downgrade` subcommand for converting WAL DBs back to rollback `DELETE` mode; manages OpenClaw's global `state/openclaw.sqlite` and bootstraps fresh Pods), `sqlite-netvfs-driver-0.2.8.tgz` (ReSync in SnapshotApply sync/async/worker paths, snapshot-identity hardening for native handoff, and the downgrade script fallback), `netvfs.so` (same build as v0.2.5), and `SHA256SUMS`.
- [`v0.2.7`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.7): `netvfs-sidecar-0.1.0-linux-x86_64` (adds multi-agent mode `--agents-root`/`--durable-root` that discovers and auto-seeds/restores per-agent and dynamically created subagent DBs, an HTTP sync gate `--gate-listen` with `/ready` and `/live`, `ctl gate`/`--require-gate`, and the stale-WAL-tail fix that stops false `sync_stalled`/NotReady after checkpoints leave old-salt frames at the WAL tail), `sqlite-netvfs-driver-0.2.7.tgz` (same driver code as v0.2.6, repackaged), `netvfs.so` (same build as v0.2.5), and `SHA256SUMS`.
- [`v0.2.6`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.6): `netvfs-sidecar-0.1.0-linux-x86_64` (adds graceful-shutdown WAL drain, flush and lease release on SIGTERM/SIGINT and synchronous `ctl stop`/`ctl drain`, with configurable `--drain-timeout-ms`/`--drain-quiet-ms`/`--finish-timeout-ms` budgets; fixes Pod termination ordering that lost WAL frames written by a main container after the sidecar exited), `sqlite-netvfs-driver-0.2.6.tgz` (same driver code as v0.2.5, repackaged), `netvfs.so` (same build as v0.2.5), and `SHA256SUMS`.
- [`v0.2.5`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.5): `netvfs.so` (rebuilt with page checksums, fault injection, per-op histograms and CRC32C/SSE4.2 hot-path optimizations), `sqlite-netvfs-driver-0.2.5.tgz` (SnapshotApply publisher worker, lease heartbeat worker, sync watchdog, hot-path optimizations, stability harness), `netvfs-sidecar-0.1.0-linux-x86_64` (native Rust publisher sidecar binary; source and `sidecar/Dockerfile` in the repo), and `SHA256SUMS`.
- [`v0.2.4`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.4): `sqlite-netvfs-driver-0.2.4.tgz` (SnapshotApply clean-reopen fast path skips the redundant snapshot copy and full `quick_check` while keeping durable restore on local/durable changes and crashes, plus all v0.2.3 self-heal fixes), `netvfs.so` (same build as v0.2.2), and `SHA256SUMS`.
- [`v0.2.3`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.3): `sqlite-netvfs-driver-0.2.3.tgz` (SnapshotApply cold restore preserves local hot-file identity; leases reclaim same-host dead processes immediately, wait up to `leaseWaitMs` for cross-pod leases, and fence force-deleted/corrupt owners), `netvfs.so` (same build as v0.2.2), and `SHA256SUMS`.
- [`v0.2.2`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.2.2): `netvfs.so` (Linux x86_64, sha256 `5908c528…d7fa3bca`), `sqlite-netvfs-driver-0.2.2.tgz` (compiled JS + `.d.ts`, SnapshotApply defaults to direct writes on local POSIX durable paths with `fastLocalPath` opt-in), and `SHA256SUMS`.
- [`v0.1.0`](https://github.com/pandazhangS/sqlite-netvfs/releases/tag/v0.1.0): initial `netvfs.so` and `sqlite-netvfs-driver-0.1.0.tgz` (group commit / inline netvfs baseline).

## Quick start

```bash
# 1) Use the prebuilt library (Ubuntu 24.04 / glibc; verify checksum)
sha256sum netvfs.so
# 6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991  netvfs.so

# 2) Or rebuild from source (downloads SQLite 3.45.1 amalgamation headers)
make

# 3) Run smoke + classic SQLite tests
make test

# 4) Demo
python3 examples/python_open.py /tmp/demo.db
```

Load from Python:

```python
import sys; sys.path.insert(0, "python")
import sqlite_netvfs as nv

conn = nv.connect("/mnt/pvc/state.db", preset="rwx_nfs_single_writer")
conn.execute("INSERT INTO kv(id, v) VALUES(1, x'00')")
print(nv.stats(conn)["cnt"])   # per-connection view of process-wide counters
```

SQL functions available on connections that load the extension:

```sql
SELECT netvfs_config('sync_us', 5000);   -- staging latency injection
SELECT netvfs_config('group', 0);        -- keep 0 unless target storage proves a win
SELECT netvfs_stats();                   -- JSON cfg + counters
SELECT netvfs_reset();
```

Requirements: Linux x86_64/glibc (prebuilt library was linked on Ubuntu 24.04 / glibc 2.39, requires GLIBC ≥2.33; rebuild with `make` for older distros), SQLite with `ENABLE_LOAD_EXTENSION` (tested with 3.45.1). The library is linked with `-Wl,-z,nodelete`: without it, `dlclose` on the first connection would unregister the process-wide VFS and the next connection crashes.

---

## What we measured (SQLite 3.45.1, Ubuntu 24.04, 16 vCPU, ext4)

Two environments: (a) VFS latency injection with the fixed profile `sync=5ms, meta=1ms, lock=0.2ms, write=10µs`; (b) a **real NFSv4.2 endpoint** built with Docker on the same host (`nfs-server` + two independent-netns clients, `vers=4.2,hard,timeo=600,retrans=2`). Results are relative indicators; re-test on the production endpoint before rollout.

| Workload | Result | Source |
|---|---|---|
| Simulated network baseline: DELETE+FULL autocommit | 39.4 txn/s, p50 24.56ms, 3 fsync + journal create/delete + locks per txn | `benchmarks/results/bench.json` |
| Batch 100 rows/txn (simulated) | 3,633–3,752 rows/s (≈92× single-row) | `bench.json` |
| Real NFS baseline: DELETE+FULL autocommit | 95.8 txn/s, p50 10.18ms (3-rep median 90.0) | `nfs_single.json`, `nfs_quick_v42.json` |
| Real NFS: PERSIST+FULL autocommit | **145.8 txn/s (+52% vs DELETE)**; create+fsync+unlink p50 5.61ms is expensive on NFS | `nfs_single.json`, `nfs_raw.json` |
| Real NFS: PERSIST+FULL+EXCLUSIVE | **315.1 txn/s (2.2×), p50 2.63ms** | `nfs_single.json` |
| Real NFS: PERSIST+EXCLUSIVE batch100 | **12,918 rows/s** | `nfs_single.json` |
| Local hot DB (WAL+NORMAL) + online snapshot loop (250 ms wait + copy) | 26k–32k txn/s local; snapshot mean 43.5 ms / max 56.6 ms, `integrity_check=ok`, RPO ≤307 ms worst observed (last lag 8,049 rows ≈250 ms of writes) | `snapshot.json` |
| `group=1` (syncfs) on simulated serialized RPC | 3.00→0.49 syncs/txn; 65.2→150.4 txn/s | `bench.json` |
| `group=1` on real NFSv4.2 (8 threads × 8 DBs) | PERSIST +24% (p50 60.8→55.4 ms, p99 160.7→81.8 ms), DELETE −10%, WAL −23%; `syncfs` p50 1.38 ms vs `fsync` 0.33 ms → **keep off** | `nfs_multi.json`, `nfs_raw.json` |

Note on group commit: `group=1` in `netvfs.so` is a VFS-level `xSync` coalescer (one `syncfs(2)` per batch across database files in one process). It does not merge SQLite transactions, journal writes, locks, or statements. Application- or driver-level group commit (for example liustack/sqlite, which folds many goroutines' statements into one transaction) reduces all of those costs, so its gains do not transfer to a loadable VFS extension. On real NFSv4.2, only the PERSIST path improved (fewer syncs outweigh the 4.2× more expensive `syncfs`); DELETE and WAL regressed, so the default stays `group=0`.

Safety findings:

- **Single writer is mandatory.** Two independent NFS clients writing the same DELETE-mode DB produced `disk I/O error` (B wrote 198/200); a second client on a WAL DB failed at `PRAGMA journal_mode=WAL`. EXCLUSIVE holding blocks a second writer with `database is locked`.
- **WAL is forbidden on shared/RWX mounts.** It is fast only because NFS client page cache buffers writes (0 fsync/txn under `WAL+NORMAL`); `-shm` is process/host local.
- **No `noac` or `nolock`.** `noac` cut throughput to 0.4–0.7×; `vers=4.1` ≈ `4.2`; `nolock` is rejected by SQLite's network-storage rules.
- **PERSIST read cost and fixes.** A retained zeroed `-journal` makes SQLite probe the journal header on each read/open; the extension's `journal_cache` removes repeated probes under one writer, and `locking_mode=EXCLUSIVE` removes repeated per-transaction probes with one connection per DB. A fresh process still performs one real probe per DB.
- **Crash recovery:** 7 single-DB modes × 5 rounds + 4 multi-DB group modes × 3 rounds + 7 real-NFS modes × 4 rounds `kill -9` all passed (`integrity_check=ok`). Power-loss (cut power) is **not** covered.

Full tables and limitations: [`docs/validation-report.md`](docs/validation-report.md) (§1–§14), [`docs/validation-snapshot-apply.md`](docs/validation-snapshot-apply.md) (§15–§17), and [`docs/validation-openclaw-sidecar.md`](docs/validation-openclaw-sidecar.md) (§18–§26).

---

## TypeScript driver (optional: group commit / inline netvfs)

OpenClaw uses Node's `node:sqlite` `DatabaseSync`. [`drivers/ts-sqlite/`](drivers/ts-sqlite/README.md) provides:

- `openOpenClawDatabaseSync(path, opts)` — `DatabaseSync`-shaped facade with OpenClaw filesystem policy, optional inline `netvfs.so` (`file:...?vfs=netvfs`, counters, extension `group=1`, `journalCache`), `lockingMode: "EXCLUSIVE"` option, no env vars.
- `openOpenClawGroupCommitDatabase(path, opts)` — `write(tx => ...)` batches concurrent callbacks into one transaction / one COMMIT, with per-callback `SAVEPOINT` error isolation.
- `openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, opts)` / `openSnapshotApplyDatabase(opts)` — local hot WAL + page deltas applied to a materialized `snapshot.db` on the PVC (zero compaction), optional runtime-ops attribution and lightweight in-memory `metrics`.
- `LeaseHeartbeat` + `SyncWatchdog` + `PublisherWorkerHost` — lease renewal and SnapshotApply WAL capture/patch publication run in `worker_threads` workers (`SharedArrayBuffer`/`Atomics` check synchronously before writes; fenced writes fail with `ERR_FENCED`), and a stall watchdog rejects writes with `ERR_SYNC_STALE` after `syncStallTimeoutMs`. Validated across seven stability scenarios on local, k3s XFS, and k3s NFSv4.2 PVC (14/14 each) and by worker tests for both SnapshotApply facades (6/6, publishing while the main thread is blocked); full TS suite 72 tests, 68 pass, 4 skipped (native `.so`), 0 fail. See [`docs/validation-openclaw-sidecar.md`](docs/validation-openclaw-sidecar.md) §19–§20. Pod deployment preconditions (one owner process, normally container PID 1), the file/config schema, the A/B/C shape selection and the minimal landing checklist are in [`docs/incremental-sync-pod-integration.md`](docs/incremental-sync-pod-integration.md); hot-path optimizations (SSE4.2/slice-by-8 CRC32C, lock-free write counter, publisher gate and cached SQL classification) are measured in §21.

Measured on real NFSv4.2 loopback (Node 24.14.0, SQLite 3.51.2, 8 async writers, `windowMs=2`, `bench/results/nfs-v42.json`):

| Mode | autocommit | driver group commit | fsync/op | inline netvfs + group commit |
|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | 567.2 ops/s (6.2×, p50 13.8 ms) | 0.375 | 584.8 ops/s |
| PERSIST+FULL | 126.9 ops/s | 718.4 ops/s (5.7×, p50 9.3 ms) | 0.50 | 656.1 ops/s |
| WAL+NORMAL | 271.0 ops/s | 1,448.1 ops/s (5.3×) | 0 | 1,384.5 ops/s |

Container-loopback reference only (`bench/results/openclaw-e2e-nfs-opt{1,2,3}.json`): the stock OpenClaw NFS baseline does 13.6–14.8 turns/s; the direct-NFS full stack reaches 245.0–261.6 turns/s; local-hot reaches 1,817.8–1,975.5 turns/s. Those multipliers are environment-specific; use the cross-node baseline below.

These turns/s figures are driver-layer E2E metrics; the 95.8/145.8/315.1 txn/s values in the results table above are the separate native sqlite3 single-connection autocommit benchmark.

The cross-node k3s validation is the deployment baseline (`bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`): NFSv4.2 served from the Ubuntu node `10.254.254.105` to the CentOS worker `10.254.254.103` with the pod pinned there, 8 sequential runs, all `integrity_check=ok`. Stock OpenClaw NFS baseline (DELETE+FULL, sync `DatabaseSync`) did 34.3–114.6 turns/s (median 80.3, wide jitter); `PERSIST+FULL` 42.5–77.2 (51.1, ~0.64×); `PERSIST+FULL+EXCLUSIVE+journal_cache` 87.7–130.2 (102.2, ~1.3×); driver group commit 161.9–688.5 (465.2, ~5.8×); group commit + `EXCLUSIVE` 425.7–1090.6 (687.1, ~8.6×); direct-NFS full stack 425.3–1000.5 (603.5, ~7.5×); local-hot WAL+NORMAL + 250 ms snapshot 1,706.8–2,357.6 (2,102.2, ~26×); **1+1+1 all-layer stack (local-hot + group commit `windowMs=0` + `netvfs.so` + 250 ms snapshot) 2,332.2–2,765.9 (2,518.2, ~31×)**. Run-to-run variance is large; use medians and ranges. Full matrices and layer guidance: [`docs/adoption-guide.md`](docs/adoption-guide.md) and §12 of [`docs/validation-report.md`](docs/validation-report.md).

**NFSv3 PVC and SnapshotApply:** On a cross-node NFSv3 PVC (`vers=3,hard,timeo=600,retrans=2,local_lock=none`), the synchronous SnapshotApply facade reached 597.7 turns/s (20.8× the same-run v3 stock 28.8), state cold restore 28.50 ms, and zero compaction; 48-round Snapshot-apply wrote 12.61 MB total vs 315.41 MB for full snapshots and restored in 40.34 ms vs 509.39 ms for the delta golden path. NFSv3 is 63% of NFSv4.2 throughput in this lab; prefer v4.2 when the storage supports it. On a production NAS with NFSv3, verify `rpcinfo` exposes `nlockmgr` and run a cross-node `BEGIN IMMEDIATE` contention check (`database is locked` required); see [`docs/validation-snapshot-apply.md`](docs/validation-snapshot-apply.md) §16.

**End-to-end comparison vs local SQLite:** In the same cross-node experiment, the pod-local `WAL+NORMAL` reference without snapshots reached a 3,418.6 turns/s median (~43× the stock NFS baseline); the `1+1+1` all-layer stack reached 2,518.2 turns/s (~31×), about 74% of that local reference (~26% lower), while providing PVC durability and snapshot restore (pod-loss RPO ≈ 250 ms + one snapshot cycle; median bound ~305 ms, worst observed ~370 ms). This is an end-to-end scenario comparison, not a snapshot-only A/B: the local reference uses the synchronous driver with no group commit, extension, or snapshot, and its run-to-run spread is wide (1,496.3–3,525.9), so the gap cannot be attributed to snapshots alone. An isolated local snapshot A/B (`benchmarks/results/snapshot.json`) measured 32,380.7 tps with 250 ms periodic snapshots vs 26,369.1 tps without, showing no measurable periodic-snapshot regression; the cross-node E2E write phase lasts only ~43–51 ms, so the 250 ms periodic timer never fires inside the timed window, and snapshot duration shows no clear correlation with write throughput.

**Fully asynchronous / on-demand snapshot mode:** The snapshot sidecar is already a separate process and does not block write transactions. To remove the periodic timer entirely, set `SNAPSHOT_INTERVAL=0` (supported by the K8s examples and by `--snapshot-interval-ms 0` in the E2E harness). The sidecar then publishes snapshots only on `SIGUSR1` (IPC `snapshot` in the E2E harness) or graceful exit (`SIGTERM`/`SIGINT`); RPO becomes the time since the last snapshot, and a hard kill can lose all writes after the last published snapshot.

Sync policies map loosely to MySQL WAL/binlog flush settings; the exact durability boundary follows SQLite semantics:

| Mode | Configuration | Rough analogy | Actual durability boundary |
|---|---|---|---|
| Commit-sync + periodic snapshot | hot DB `synchronous=FULL`; `SNAPSHOT_INTERVAL=250ms` | like `innodb_flush_log_at_trx_commit=1` + periodic full backup | process crash loses no committed local transaction; PVC RPO ≈ interval + copy; power loss depends on local disk and snapshot `fsync` |
| Current default (group commit + periodic snapshot) | hot DB `WAL+NORMAL`; `SNAPSHOT_INTERVAL=250ms` | like `innodb_flush_log_at_trx_commit=2` + periodic backup | `kill -9` loses no committed data; sudden power loss can lose recent local commits; PVC RPO ≈ 250 ms + one cycle |
| Fully async / on-demand snapshot | `SNAPSHOT_INTERVAL=0`; triggered by `SIGUSR1` or graceful exit | like `=0` / on-demand flush | hard kill loses all writes after the last snapshot; graceful exit publishes a final snapshot |
| Async WAL segment shipping (**not implemented**) | continuously upload local WAL segments + periodic base snapshot | like async binlog replication / tuning `sync_binlog` | design goal is RPO bounded by upload interval; still needs backpressure, tail replay, and restore drills |

Details, semantics and limits: [`drivers/ts-sqlite/README.md`](drivers/ts-sqlite/README.md) · [中文](drivers/ts-sqlite/README.zh-CN.md).

---

## Optimization layers and adoption guide (summary)

[`docs/adoption-guide.md`](docs/adoption-guide.md) describes four independently adoptable layers and the gains measured on the cross-node k3s NFSv4.2 PVC (8 runs, median turns/s vs stock 80.3; stock baseline range 34.3–114.6):

| Layer / combination | What it adds | Cross-node median result |
|---|---|---|
| **L1 Adapter** | OpenClaw storage policy, `PERSIST+FULL`, optional `lockingMode=EXCLUSIVE`, inline `netvfs` | 51.1 (~0.64×) for `PERSIST+FULL`; 102.2 (~1.3×) with `EXCLUSIVE` + `journal_cache` |
| **L2 Driver** | group commit via `write(tx => ...)` | 465.2 (~5.8×); 687.1 (~8.6×) with `EXCLUSIVE` |
| **L3 Extension** | `netvfs.so`, `journal_cache=1` | environment-dependent; no stable incremental gain once group commit is enabled |
| **L4 Local-hot** | local `WAL+NORMAL` + 250 ms snapshot sidecar to the PVC | 2,102.2 (~26×); RPO ≈ 250 ms + one snapshot cycle |
| **1+1+1 all-layer** | L1 + L2 (`windowMs=0`) + L3 + L4 | **2,518.2 (~31×)**; RPO ≈ 250 ms + one snapshot cycle |

The layers remove different bottlenecks, so gains are not additive. Choose by durability target, connection model, and whether write call sites can be refactored; the guide includes a per-deployment selection table and constraints.

---

## PVC usage guide (summary)

| Storage | Pattern | Starting config |
|---|---|---|
| **RWX (NFS/CephFS)** | **Preferred:** local hot DB (`emptyDir`/local PV) + online snapshots or Litestream/LTX to the PVC | hot: `WAL`, `synchronous=NORMAL`, `busy_timeout=30000`, `temp_store=MEMORY`; snapshot: backup API → fsync → atomic rename → fsync dir |
| **RWX, live SQLite required** | Single writer only (`replicas:1`, `strategy: Recreate`); prefer `PERSIST`; batch writes | `journal_mode=PERSIST`, `synchronous=FULL`, `busy_timeout=30000`, `temp_store=MEMORY`, `cache_size=-65536`; `EXCLUSIVE` only with one connection per DB |
| **RWO block PVC** (Ceph RBD / Longhorn / iSCSI) | Single pod writer | `journal_mode=WAL`, `synchronous=NORMAL` (or `FULL`), `busy_timeout=30000`, `Recreate`, node fencing |

Details, manifests and FAQ: [`docs/pvc-guide.md`](docs/pvc-guide.md) · manifests in [`examples/k8s/`](examples/k8s/).

Migration/switch/rollback checklist: [`docs/migration-runbook.md`](docs/migration-runbook.md).

---

## Data guarantees & classic SQLite tests

- `tests/test_classic.py` (`make test-classic`) verifies through `netvfs`: ACID commit/rollback, savepoints, constraint atomicity, foreign keys, DELETE/TRUNCATE/PERSIST/WAL modes, WAL checkpoint, `integrity_check`/`quick_check`, corrupted-page detection, online backup/restore, concurrent backup snapshots, `VACUUM`/`VACUUM INTO`/8K pages, lock contention + `busy_timeout`, EXCLUSIVE guard, multi-thread group commit, and `kill -9` recovery for DELETE/PERSIST/WAL/group modes.
- `tests/test_vfs_features.py` (`make test-vfs-features`) verifies the P0 extension features: 32-bucket timing histograms, config keys, all fault-injection kinds (including `after`/`count`/path-suffix filtering), and page checksums in rollback and WAL modes including mismatch detection (`SQLITE_IOERR_DATA`).
- Crash harnesses: `scripts/crash.py`, `scripts/crash_multi.py`, `scripts/nfs_crash.py`; snapshot consistency prototype: `scripts/snapshot.py`.
- What is and isn't guaranteed (process crash vs power loss, single writer, RPO in milliseconds): [`docs/data-guarantees.md`](docs/data-guarantees.md).

Data-loss summary (millisecond view):

| Scenario | Process crash (`kill -9`) | Power loss / storage failure | Bad / dirty pages |
|---|---|---|---|
| Local hot WAL+NORMAL + 250 ms snapshot loop | 0 ms | Single-DB prototype RPO ≤307 ms worst observed (copy mean 43.5 / max 56.6 ms); cross-node 5-DB OpenClaw-style E2E cycle 34.6–76.6 ms mean / 36.7–120.2 ms max in the 1+1+1 stack (33.6–119.2 / 36.0–120.4 in sync local-hot), bound ≈250 ms + one cycle (median ~305 ms, worst observed ~370 ms); power loss not tested | 0 pages |
| NFS single writer PERSIST/DELETE + FULL / EXCLUSIVE / group commit | 0 ms | not tested | 0 pages |
| RWO block WAL+FULL or WAL+NORMAL | 0 ms | not tested; WAL+NORMAL loss window on power loss has no ms bound | 0 pages |
| NFS WAL+NORMAL (single client only, not for RWX) | 0 ms | not quantifiable: 0 fsync/txn, page-cache writeback window can reach seconds | 0 pages (single client) |

---

## OpenClaw 2.x SQLite migration example

OpenClaw's new SQLite mode (shared state DB + per-agent DBs) has its own filesystem policy: local → WAL, NFS/SMB → rollback (`DELETE`), SSHFS → refused. On the cross-node k3s NFSv4.2 PVC, the stock DELETE+FULL baseline median is 80.3 turns/s (range 34.3–114.6); `PERSIST+FULL` is ~0.64×, `PERSIST+FULL+EXCLUSIVE+journal_cache` ~1.3×, driver group commit ~5.8×, group commit + `EXCLUSIVE` ~8.6×, the direct-NFS full stack ~7.5×, local-hot + snapshot ~26× (median 2,102.2 turns/s), and the cumulative 1+1+1 all-layer stack (local-hot + group commit `windowMs=0` + `netvfs.so` + snapshot) ~31× (median 2,518.2 turns/s). Local-hot remains the architecture for RWX at the cost of a snapshot-based RPO.

The example project includes a migration guide, preflight and offline migration tools, and Kubernetes manifests:

- [`examples/openclaw-migration/README.md`](examples/openclaw-migration/README.md)
- `examples/openclaw-migration/tools/openclaw_preflight.py` — filesystem/policy check + per-DB integrity/journal inspection
- `examples/openclaw-migration/tools/openclaw_migrate.py` — offline backup-API migration with fsync/atomic rename/manifest/row-count verification
- `examples/openclaw-migration/k8s/` — RWO block, RWX NFS single-writer, local-hot + snapshot manifests
- [`examples/openclaw-migration/results/openclaw-pvc-validation.md`](examples/openclaw-migration/results/openclaw-pvc-validation.md) — includes the OpenClaw-style end-to-end workload comparison (startup, history reads, turns, deletes, snapshot sidecar)
- [`examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`](examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json) — real OpenClaw 2026.10.9 binary evidence: Gateway WS `health`/`sessions.list`/`chat.history`, `doctor`, session SQLite inspect, and cold-restart persistence on local XFS and NFSv4.2 PVC (the reusable probe is `examples/openclaw-migration/tools/openclaw_gateway_ws_probe.mjs`)

---

## Limits and disclaimers

- Prebuilt `netvfs.so` was compiled against SQLite 3.45.1 headers on Ubuntu 24.04 x86_64; validate ABI with `make test` against your SQLite version/runtime before rollout.
- Validation used a **same-host Docker loopback NFSv4.2** endpoint, not a cross-machine network; latency/throughput and failure modes will differ with real network RTT, server restarts and network partitions.
- Real OpenClaw 2026.10.9 binary validation covers Gateway WebSocket `health`/`sessions.list`/`chat.history`, cold-restart persistence, `openclaw doctor`, and `--session-sqlite inspect` on local XFS and an NFSv4.2 PVC (`docs/validation-openclaw-sidecar.md` §18). Not verified: power-loss durability, RWO block devices (Ceph RBD/Longhorn), cross-host failover/fencing, sustained concurrent turn load on the real binary, real-Gateway netvfs SnapshotApply shim integration (multi-handle opens fail; pod deployment requires one owner process, normally container PID 1, see [`docs/incremental-sync-pod-integration.md`](docs/incremental-sync-pod-integration.md)), `nolock`.
- `group=1` is experimental and depends on backend sync cost; default `group=0`. `journal_cache` and `lockingMode=EXCLUSIVE` assume a single writer (`EXCLUSIVE` also one connection per DB); a fresh process performs one real hot-journal probe per DB before the cache takes effect. `netvfs_config` is process-global; avoid enabling latency injection in production. `page_checksum` only applies to databases that explicitly set an 8-byte reserve via `netvfs_reserve_bytes()` (via `sqlite3_file_control`; SQLite 3.45.1 has no `PRAGMA reserve_bytes`), and fault injection/config are process-global and meant for validation.

## License

MIT — see [LICENSE](LICENSE).
