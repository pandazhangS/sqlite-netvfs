# Migrating OpenClaw's SQLite mode to network-backed Kubernetes PVCs (optimization example)

**English** | [简体中文](README.md)

This example shows how to move **OpenClaw 2.x (SQLite mode: shared state DB + one DB per agent)** from local disk to Kubernetes PVCs, and maps the `sqlite-netvfs` validation results onto optional configuration.

> Baseline (OpenClaw docs/source as of 2026-12-21):
> - SQLite is the default engine; the control plane lives in a shared state DB and each agent has its own DB; the Gateway is the single writer — CLI/Doctor/cron/plugins must write through the Gateway or run offline with the Gateway stopped.
> - Filesystem detection: local disk → `wal`; NFS/SMB/CIFS/9p/virtiofs and similar network/shared filesystems → fall back to `rollback` (`journal_mode=DELETE`); SSHFS is refused; Btrfs tries `chattr +C` before opening.
> - Operations: `openclaw doctor --fix` (offline migration, backs up first), `openclaw doctor --full-integrity-check`, `openclaw doctor --session-sqlite`; `busy_timeout` can be controlled with `OPENCLAW_SQLITE_BUSY_TIMEOUT_MS`.
> - `OPENCLAW_SQLITE_JOURNAL_MODE` is only a proposal in issue #177287 (not implemented on main as of that date).
>
> Baseline SQLite/NFS numbers come from a real NFSv4.2 loopback endpoint, a k3s NFS PVC run, and delay-injection benchmarks; OpenClaw-shaped throughput figures are driver-layer workload emulation. Real OpenClaw binary end-to-end (OpenClaw `2026.10.9 (8b18b55)`, local XFS and k3s NFSv4.2 PVC): Gateway WebSocket `health`/`sessions.list`/`chat.history`, cold-restart persistence, `openclaw doctor` (3 advisory warnings / 0 errors) and `--session-sqlite inspect` (421 MB agent DB `integrityCheck=ok`) all passed; see `results/openclaw-real-gateway-k3s-20261224.json` and `../../docs/validation-openclaw-sidecar.md` §18. Real Gateway integration through the netvfs SnapshotApply shim still fails under concurrent multi-handle opens (§18.3).

---

## 1. Summary

| Storage | Recommended approach | Key settings |
|---|---|---|
| RWX (NFS/CephFS, etc.) | **Preferred:** local hot DB (`emptyDir`/local PV) + periodic online snapshots to PVC (or a Litestream/LTX sidecar) | hot DB `WAL + synchronous=NORMAL`; snapshot via SQLite backup API → `fsync` → atomic rename → directory `fsync` |
| RWX when SQLite must run directly on the share | Single Gateway, single Pod, `Recreate`; change network-FS policy from `DELETE` to `PERSIST`; batch transactions | `journal_mode=PERSIST` + `synchronous=FULL` + `busy_timeout=30000`; `locking_mode=EXCLUSIVE` only for a single connection per DB; no WAL/`noac`/`nolock` |
| RWO block device (Ceph RBD/Longhorn/iSCSI) | Single Pod, single writer; normal WAL | `WAL + synchronous=NORMAL` (or `FULL`); `Recreate`; never mount on two nodes |

Real NFSv4.2 measurements (same-host loopback, SQLite 3.45.1; see validation report):

| Metric (single connection, autocommit) | DELETE+FULL (OpenClaw's current NFS default) | PERSIST+FULL | PERSIST+FULL+EXCLUSIVE | Note |
|---|---|---|---|---|
| txn/s | 95.8 (median of 3: 90.0) | 145.8 | **315.1** | metadata `create+fsync+unlink` p50 5.61 ms is why DELETE is slow |
| p50 ms | 10.18 | 6.77 | **2.63** | |
| batch100 row throughput | 8,494 rows/s | — | **12,918 rows/s** | ~41× single-row autocommit |
| Local hot DB + snapshot loop (250 ms wait + copy) | — | — | local writes 26k–32k txn/s; snapshot mean 43.5 ms / max 56.6 ms; RPO worst observed ≈307 ms | recommended shape |

Unsafe or no-gain items (measured):

- Two independent NFS clients writing the same `DELETE` DB: `disk I/O error` (B wrote 198/200); for a WAL DB the second client fails at `journal_mode=WAL`. **Single writer is mandatory.**
- `noac` mount: throughput drops to 0.4–0.7× of default; `4.1` and `4.2` are roughly equal.
- `netvfs group=1` (`syncfs` coalescing): mixed results on NFS (PERSIST +24%, DELETE −10%, WAL −23%); keep `group=0`.
- `page_size=64K`: slower for small transactions and amplifies written bytes; keep 4K.
- WAL works and is fast with one NFS client (`WAL+NORMAL` 324.9 txn/s, 0 fsync/txn), but relies on the NFS client page cache, fails with multiple clients, and is only for local hot DBs or RWO block devices.

NFSv3 / NAS notes (2026-12-23):

- NFSv3 PVCs (`vers=3,local_lock=none`) are validated with SnapshotApply: 597.7 turns/s for the OpenClaw shape (20.8× the same-run v3 stock 28.8), state cold restore 28.50 ms, 48-round zero compaction, 12.61 MB total writes (~25× less than the 315.41 MB full-snapshot baseline), and 40 ms-class cold restore (delta golden 509 ms). Use it when only v3 is available; throughput is 63% of v4.2 in this lab, so prefer v4.2 when the production NAS supports it.
- On a production NAS with v3, set `local_lock=none` explicitly and confirm the gateway exposes `nlockmgr`; verify `BEGIN IMMEDIATE` contention between pods on two different nodes returns `database is locked`, otherwise disallow multi-client direct SQLite. Never use `nolock` / `local_lock=all`. Details: `../../docs/validation-snapshot-apply.md` §16.3.
- The driver's optional `metrics` switch observes cold start/query/write/commit (off by default, ~0.2–1.1 us/statement); pass `metrics: true` or `{ recentLimit: 64 }` to SnapshotApply factories and sample `db.metricsSnapshot()`. See `../../docs/validation-snapshot-apply.md` §17.

---

## 2. Three deployment shapes (K8s examples)

> See also §7 for the Rust publisher sidecar (shape B, `sidecar/`): OpenClaw keeps writing plain SQLite on `/hot`, the sidecar exclusively owns the PVC and publishes WAL deltas, with dynamic multi-agent/subagent database discovery and an HTTP sync gate. Manifest: `k8s/openclaw-sidecar-gate.yaml`.

### A. Local hot DB + online snapshots to PVC (preferred for RWX)

- Manifest: `k8s/openclaw-local-hot-snapshot.yaml`
- Hot DB lives in `emptyDir` (or a local PV); OpenClaw detects a local filesystem → `WAL + NORMAL`.
- After each publish, the sidecar waits 250 ms, then uses the SQLite backup API to produce a single-file snapshot, `fsync`s it, atomically renames it onto the PVC, and `fsync`s the directory; retains the newest N. On restart it continues after the highest existing sequence instead of overwriting old snapshots.
- At startup the initContainer removes stale `-wal/-shm/-journal` files, then restores the newest snapshot into `emptyDir`. RPO = 250 ms wait + snapshot copy (mean 43.5 ms / max 56.6 ms), **worst observed ≈307 ms**; the last snapshot lagged 8,049 rows ≈250 ms of writes.
- Multiple agent DBs: extend the sidecar loop to enumerate every `*.db`, taking an independent snapshot/manifest per DB, or switch to a Litestream/LTX sidecar.
- Note: `emptyDir` is tied to Pod placement; cross-node recovery needs `Recreate` or scheduling onto the node with the local PV. Even when the snapshot directory is on NFS, publishing is just sequential writes of a large file + rename, avoiding SQLite's network transaction path.

### B. Single-writer RWX NFS running live SQLite

- Manifest: `k8s/openclaw-rwx-nfs-single-writer.yaml`
- Required: `replicas: 1`, `strategy: Recreate`, only one Gateway writer per database at any time; no rolling updates.
- Make OpenClaw use `PERSIST` (choose one, see §3):
  1. If your version implements `OPENCLAW_SQLITE_JOURNAL_MODE` (issue #177287 design; verify in your build), set `persist`;
  2. Or patch the NFS policy table in `src/infra/sqlite-wal-filesystem.ts` / `sqlite-wal.ts` to allow `persist` for single-writer PVCs (§3.2).
- If you cannot change OpenClaw's journal policy yet, it keeps running in `DELETE` mode: use the same manifest without the journal override; gains then come only from app-side batching/single-writer, performance stays at the DELETE baseline. Prefer shape A.
- `EXCLUSIVE` only works when each database is reduced to one connection/write thread; OpenClaw's default uses multiple connections/worker threads, so do not enable it without proving connection consolidation.

### C. RWO block-device PVC

- Manifest: `k8s/openclaw-rwo-block.yaml`
- Single Pod, single writer; OpenClaw sees a local filesystem and uses `WAL`.
- Keep `Recreate`; before node failover confirm the old Pod is fully terminated (K8s volume attachment/lease plus application fencing); never let two Pods mount the same RWO volume.

---

## 3. Wiring the optimizations

### 3.1 Environment variables (`env.example`)

```env
OPENCLAW_SQLITE_BUSY_TIMEOUT_MS=30000
# Proposal/patch switch (verify your version supports it; main as of 2026-12-21 does not):
OPENCLAW_SQLITE_JOURNAL_MODE=persist
# Note: netvfs.so reads NO environment variables. Configure it with SQL:
#   SELECT netvfs_config('sync_us', 0);
#   SELECT netvfs_config('group', 0);
#   SELECT netvfs_config('window_us', 500);
```

### 3.2 Policy patch sketch (OpenClaw source guidance)

OpenClaw maps NFS/SMB to `rollback` in `src/infra/sqlite-wal-filesystem.ts`, and `src/infra/sqlite-wal.ts` executes `PRAGMA journal_mode=DELETE` and validates it. To get PERSIST's +52% on real NFS:

```diff
- // network / shared filesystems -> rollback
- if (isNetworkFs) return "rollback";
+ // network / shared filesystems -> persist for single-writer PVCs
+ // (still never WAL on shared mounts)
+ if (isNetworkFs) return "persist";
```

Also change the open path that forces `PRAGMA journal_mode = DELETE` to follow the resolved policy (run `PRAGMA journal_mode = PERSIST` and validate the returned value). This repo does not include OpenClaw source; check function names and call sites in your version and validate in staging with `openclaw doctor --full-integrity-check` and `tools/openclaw_preflight.py`. Do not enable `locking_mode=EXCLUSIVE` with multiple connections unless every DB is proven single-connection first.

### 3.3 Where netvfs fits

`netvfs.so` is a process-wide SQLite VFS extension; the process must call `sqlite3_load_extension` before opening the DB and register the VFS. If your OpenClaw version's SQLite binding cannot load extensions or select a custom VFS:

- validate storage and settings in staging with standalone scripts (`../../scripts/nfs_bench.py` and others);
- use shape A (hot DB + snapshots) in production or the PRAGMA policies of shapes B/C;
- for custom integration, load `netvfs.so` (built with `-Wl,-z,nodelete`), open connections with `vfs=netvfs`, set all latency knobs to 0 and `group=0` (no stable NFS gain), and monitor per-transaction sync count/write bytes with `netvfs_stats()`.

### 3.4 Dedicated TypeScript driver (optional: group commit / inline netvfs)

OpenClaw uses Node's built-in `node:sqlite` (`DatabaseSync` synchronous API). This repo's `drivers/ts-sqlite/` offers three modes that share the same PRAGMA/storage policy:

1. **Synchronous drop-in facade:** `openOpenClawDatabaseSync(path, opts)` returns an object with the `DatabaseSync` surface (`prepare/exec/function/aggregate/location/isOpen/...`) and applies OpenClaw's policy automatically (`local → WAL+NORMAL`, `network → DELETE/PERSIST + FULL`). With the `netvfs` option it opens `file:...?vfs=netvfs`, loads `netvfs.so` inline, and exposes counters plus the extension's optional `group=1`.
2. **Driver-level group commit:** `openOpenClawGroupCommitDatabase(path, opts)` exposes `write(tx => ...)` / `transaction(tx => ...)` / `read(tx => ...)`. Concurrent operations in one process are folded into **one SQLite transaction and one COMMIT** within a `windowMs` window (default 2 ms). Each callback has its own `SAVEPOINT`, so a failing callback rolls back only itself while the rest still commit together. Callbacks must be synchronous.
3. **Synchronous SnapshotApply facade (for bounded local storage + slow cold start):** `openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, opts)` drops into `new DatabaseSync(hotPath)` call sites without changing them. The local hot DB runs `WAL+NORMAL`; a background timer encodes committed WAL frames into patches on the durable directory (fsync patch → page `pwrite` into the materialized `snapshot.db` → atomic `state.json` advance). Cold start restores from the single `snapshot.db` file and replays pending patches idempotently, with no shard rebuild or compaction. Same cross-node k3s NFSv4.2 workload (800 sessions × 20 messages, 120 turns, 100 history reads, 15 deletes): 948.1 turns/s (p50 0.133 ms, 13.9× the stock sync 68.4), 23.25 ms cold restore for the 2.01 MB state snapshot, all 5 `snapshot.db` files `integrity_check=ok` with 725 sessions / 14,590 messages exact, zero compaction; the facade's `runtime_ops` tables attribute cold-start, history-read and patch-apply bottlenecks directly. The main-thread timer blocks ~6 ms per patch apply, so it fits OpenClaw's turn loop with yields; zero blocking needs a worker thread/sidecar. See `../docs/zh-CN/validation-snapshot-apply.md` §15.3.

Measured against the real NFSv4.2 loopback endpoint (Node 24.14.0, SQLite 3.51.2, 8 concurrent async writers, 8 ops per batch, `windowMs=2`; `bench/results/nfs-v42.json`):

| Mode | Plain autocommit | Driver group commit | fsync per op (group commit) | Note |
|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | **567.2 ops/s (6.2×)** | 0.375 | 100 batches / 800 ops; p50 13.8 ms |
| PERSIST+FULL | 126.9 ops/s | **718.4 ops/s (5.7×)** | 0.50 | p50 9.3 ms; p99 13.9 ms |
| WAL+NORMAL | 271.0 ops/s | **1,448.1 ops/s (5.3×)** | 0 | page cache only; not for RWX |
| Inline `netvfs.so` + driver group commit (`group=0`) | — | 584.8 / 656.1 / 1,384.5 ops/s | extension counters confirm 300/400 fsync for 100 batches | same throughput as without the extension; p99 includes NFS jitter |

The gain comes from sharing one COMMIT across multiple concurrent writers, not from speeding up one synchronous call. A serial single-writer `DatabaseSync` path should still use the PRAGMA policy of shapes A/B/C. For the difference between driver-level group commit and `netvfs group=1`, failure semantics, and tests, see `drivers/ts-sqlite/README.md`.

### 3.5 End-to-end workload comparison (OpenClaw SQLite-mode emulation)

`drivers/ts-sqlite/bench/openclaw-e2e.ts` builds a representative OpenClaw SQLite-mode workload: shared `state.db` (sessions/messages/meta) + 4 per-agent DBs, seeded with 800 sessions × 20 messages. Timed phases: startup (open 5 DBs + `quick_check`), history reads (recent-session list + last 50 messages of one session, 100 times), 120 turns (4 state statements + 2 agent statements each, 8 concurrent async), and 15 history-delete operations (5 sessions + their messages per transaction). Primary data comes from the cross-node k3s NFSv4.2 PVC (NFS server on Ubuntu `10.254.254.105`, pod pinned to CentOS worker `10.254.254.103`), 8 sequential runs (`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`, 9 scenarios each):

“Stock OpenClaw NFS baseline” means OpenClaw's default network-filesystem policy: `journal_mode=DELETE`, `synchronous=FULL`, synchronous `DatabaseSync`, with no driver group commit and no `netvfs.so` loaded. It is the control for this same E2E workload; the single-connection NFS benchmark (`benchmarks/results/nfs_single.json`) separately reports native sqlite3 single-connection autocommit `txn/s`. `1+1+1` is the cumulative all-layer stack: local-hot `WAL+NORMAL` + driver group commit (`windowMs=0`) + `netvfs.so` + 250 ms snapshot sidecar.

| Scenario | Startup ms | History read p50 ms | Turns/s (min–max; median) | vs baseline (median) | Delete txn mean ms |
|---|---|---|---|---|---|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` (no group commit/extension) | 5.8–8.8 | 0.091–0.164 | 34.3–114.6; 80.3 | 1× | 2.2–7.3 |
| Ported NFS: PERSIST+FULL, sync | 7.3–20.7 | 0.161–0.270 | 42.5–77.2; 51.1 | ~0.64× | 2.1–3.3 |
| Ported NFS: PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache`, sync | 6.3–10.2 | 0.061–0.097 | 87.7–130.2; 102.2 | ~1.3× | 1.4–5.9 |
| Ported NFS: PERSIST+FULL + TS driver group commit | 7.4–15.1 | 0.160–0.230 | 161.9–688.5; 465.2 | ~5.8× | 4.3–14.3 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 6.4–10.1 | 0.061–0.116 | 425.7–1090.6; 687.1 | ~8.6× | 3.7–6.7 |
| Ported direct-NFS full stack: PERSIST+FULL + group commit + EXCLUSIVE + netvfs `journal_cache` | 6.5–10.7 | 0.059–0.110 | 425.3–1000.5; 603.5 | ~7.5× | 3.8–6.4 |
| Ported local hot WAL+NORMAL + 250 ms snapshot sidecar to NFS (sync) | 6.1–8.9 | 0.067–0.078 | 1,706.8–2,357.6; 2,102.2 | ~26× | 0.2–0.4 |
| **Ported 1+1+1 all-layer: local hot WAL+NORMAL + group commit (`windowMs=0`) + netvfs extension + 250 ms snapshot sidecar** | **6.8–7.2** | **0.067–0.071** | **2,332.2–2,765.9; 2,518.2** | **~31×** | **1.4–1.6** |
| Local WAL reference (RWO shape) | 6.3–7.8 | 0.069–0.083 | 1,496.3–3,525.9; 3,418.6 | ~43× | 0.2–0.3 |

Takeaways:

- The PERSIST read/startup regression is still present on the cross-node path (read p50 0.161–0.270 ms vs stock 0.091–0.164 ms; startup 7.3–20.7 ms). Root cause (loopback probe): the retained `-journal` triggers an NFS hot-journal probe on every read transaction (DELETE read p50 0.010 ms vs PERSIST 1.037 ms). Adapter `locking_mode=EXCLUSIVE` + extension `netvfs journal_cache=1` restore sync read p50 to 0.061–0.097 ms and reach a 102.2 median (~1.3×); `PERSIST+FULL` alone was 51.1 (~0.64×).
- Driver group commit is the main direct-NFS gain: median 465.2 (~5.8×); with `EXCLUSIVE` median 687.1 (~8.6×) and read p50 0.061–0.116 ms. The direct-NFS full stack reaches 603.5 (~7.5×); once group commit is enabled, `journal_cache` shows no stable incremental gain. Group commit requires routing writes through `write()`; `EXCLUSIVE` requires one connection per DB.
- Local hot (WAL+NORMAL) + 250 ms snapshot reaches a 2,102.2 median (~26×). The cumulative `1+1+1` stack (local-hot + group commit `windowMs=0` + `netvfs.so` + snapshot) reaches a 2,518.2 median (~31×, ~1.2× over local-hot alone). Its 5-DB snapshot cycle is 34.6–76.6 ms mean / 36.7–120.2 ms max (medians 50.8 / 54.7 ms), giving pod-loss RPO ≈ 250 ms + one cycle (median bound ~305 ms, worst observed bound ~370 ms). The local WAL reference without snapshot reaches 3,418.6 median (~43×) but has no PVC snapshot. `EXCLUSIVE` is incompatible with the snapshot sidecar reader, and `journal_cache` is inert under WAL.
- Local storage uses `windowMs=0` for group commit; the default NFS-oriented 2 ms window made the same local stack slower than local-hot alone in a separate 8-run set (~1,585 vs ~2,105 median).
- Run-to-run variance is large; use medians and ranges (stock baseline range 34.3–114.6). Container-loopback reference (same-host Docker NFSv4.2, 3 runs): stock 13.6–14.8 turns/s, direct-NFS full stack 245.0–261.6 (~17–19×), local-hot 1,817.8–1,975.5; the PERSIST read penalty was larger there, so those multipliers are environment-specific.
- These throughput figures are driver-layer emulation of the OpenClaw SQLite workload; real binary validation is in §6 (Gateway WS, session history, doctor, cold restart). See `../../docs/adoption-guide.md` for layer-by-layer adoption and `../../docs/validation-report.md` §12 for the complete cross-node data.

---

## 4. Migration steps (new OpenClaw version → PVC)

### Phase 0: preflight

1. Confirm single-writer: only one Gateway writes the target data directory; CLI/Doctor/cron/plugins do not write concurrently.
2. Upgrade to the target OpenClaw version on the original disk first (schema migration and baseline):
   ```bash
   # Stop the Gateway and all writers (scale down / stop the process)
   openclaw doctor --fix                    # offline migration; backs up first
   openclaw doctor --full-integrity-check   # confirm post-migration integrity
   ```
3. Inspect the target directory's databases and filesystem:
   ```bash
   # Point at the actual OpenClaw state/data directory (paths vary by install/version)
   python3 tools/openclaw_preflight.py /path/to/openclaw-data
   # Use --full for full integrity checks; prints journal_mode/page_size/sidecar sizes/advice per DB
   ```
4. Choose shape A/B/C; record rollback backup path and checksums; ensure PVC capacity ≥ 2× DB size + snapshot retention.

### Phase 1: offline snapshot migration to the target PVC

1. Stop all writers (scale to 0 / stop the Gateway; confirm no active `*.db-wal`/`*.db-journal` connections).
2. Run where both source and target are accessible (example mounts the target PVC at `/mnt/new-pvc`):
   ```bash
   python3 tools/openclaw_migrate.py \
     --src /old/openclaw-data \
     --dst /mnt/new-pvc/openclaw-data \
     --full-integrity
   ```
   - For each `*.db`: WAL checkpoint(TRUNCATE) → integrity check → SQLite backup API to a temp file on the target → clean single-file `journal_mode=DELETE` (no leftover `-wal/-shm`) → `fsync` + atomic rename + directory `fsync` → re-check and compare per-table row counts;
   - Writes `openclaw-migration-manifest.json` (sha256, page count, rows, per-table rows, target filesystem advice).
   - Important: never `cp` a DB with an unchecked WAL, and never copy `-wal/-shm` sidecars.
   - **Real Gateway pitfall:** raw-copying a live local state/agent DB (`journal_mode=wal`, with `-wal/-shm`) onto an NFSv4.2 PVC made OpenClaw 2026.10.9 fail startup with `Startup failed: required secrets are unavailable. Error: database is locked`. After stopping writers, `PRAGMA journal_mode=DELETE` on the target DBs plus removing stale `-shm`/`-wal` let the Gateway start and persist across restarts on NFS. Before migrating, stop writers and produce the target file with the SQLite Online Backup API, `VACUUM INTO`, or `sqlite3_rsync`, or switch to `DELETE` offline and clean sidecars.
3. Preflight the target again:
   ```bash
   python3 tools/openclaw_preflight.py /mnt/new-pvc/openclaw-data --full
   ```

### Phase 2: deploy and switch

1. Deploy the chosen manifest (single replica first):
   - Shape A: `k8s/openclaw-local-hot-snapshot.yaml` (fresh if no snapshot yet, or seed `/snapshots/full-00000000.db` from the migration first);
   - Shape B: `k8s/openclaw-rwx-nfs-single-writer.yaml` (ensure PERSIST takes effect; check startup logs show no WAL-on-network error);
   - Shape C: `k8s/openclaw-rwo-block.yaml`.
2. Keep default mount options: NFSv4.1/4.2, `hard,timeo=600,retrans=2`; no `noac`, no `nolock`.
3. Post-start checks:
   - `PRAGMA journal_mode` matches expectations (shape B on NFS: `persist`; shapes A/C: `wal`);
   - run `python3 tools/openclaw_preflight.py <mounted-data>` or `openclaw doctor --full-integrity-check` (off-peak);
   - perform a small write + read + clean restart + read; for shape A confirm snapshots appear on schedule and `integrity_check=ok`;
   - watch metrics: commit p50/p95/p99, syncs/txn, `-wal`/`-journal` peaks, NFS RPC latency and bytes.

### Phase 3: rollback

1. Stop the new deployment (prevent double writers), sidecar first and then Gateway.
2. Restore from the pre-Phase-1 backup/original PVC (SQLite snapshots are single files: replace the file and delete stale `-wal/-shm` in the directory; use atomic rename + fsync).
3. When rolling back to the latest post-migration state instead of the pre-migration backup: copy each durable `snapshot.db` back to its OpenClaw state/agent path. Those files persist a `journal_mode=wal` header, and the older OpenClaw deployment on NFS (rollback/DELETE default for network filesystems) cannot open a bare WAL-mode DB directly. Convert them back first:
   ```bash
   # Prefer the Rust sidecar's built-in downgrade subcommand (bundled SQLite, no Python needed):
   netvfs-sidecar downgrade <openclaw-data-dir>
   # checkpoints the WAL, switches to PRAGMA journal_mode=DELETE, runs quick_check/integrity_check,
   # removes empty -wal/-shm/-journal leftovers and verifies header format versions (1, 1);
   # use --dry-run to inspect journal_mode, header versions and sidecars first,
   # and --full-integrity for integrity_check.
   # For Python-only environments, the standalone script performs the same conversion:
   python3 scripts/sqlite_to_delete_mode.py <openclaw-data-dir>
   ```
4. Run `python3 examples/openclaw-migration/tools/openclaw_preflight.py <openclaw-data-dir>` to confirm `journal=delete` and no `-wal/-shm` leftovers, then start the old deployment and run `openclaw doctor --full-integrity-check` plus a business smoke test.
5. State the RPO explicitly: writes that reached the new DB during the switch window but are not in the pre-migration backup will be lost; for zero loss keep the service read-only/stopped during the cutover window until acceptance passes.

---

## 5. Data guarantees and acceptance checklist

| Check | Tool/command | Pass criterion |
|---|---|---|
| Before/after consistency | `tools/openclaw_migrate.py` (per-table row comparison + integrity/quick check + sha256 manifest) | no FAIL, manifest `ok: true` |
| Target filesystem policy | `tools/openclaw_preflight.py` | no SSHFS; network share uses single-writer plan; all `check_ok` |
| Classic SQLite behavior | `make test-classic` (ACID/constraints/backup/locking/VACUUM/corruption/crash recovery) | all PASS (see `benchmarks/results/test_classic.json`) |
| Crash recovery | `scripts/crash.py`, `scripts/crash_multi.py` (local); `scripts/nfs_crash.py` (real NFS) | `integrity_check=ok`, all acknowledged rows present, no gaps |
| Data integrity | `openclaw doctor --full-integrity-check`, `PRAGMA integrity_check` | `ok` |
| Snapshot restore drill (shape A) | restore newest `full-*.db` to a temp dir and run preflight | opens, `integrity_check=ok`, plausible row counts |
| Rollback drill | restore the pre-migration backup in staging | `integrity_check=ok`, business smoke passes |

**Scope:** validation covers process-level `kill -9` recovery, lock/crash tests on the real NFSv4.2 loopback, backup/snapshot consistency, and real OpenClaw 2026.10.9 Gateway WebSocket `health`/`sessions.list`/`chat.history`, cold-restart persistence, `doctor`, and `--session-sqlite inspect` on local XFS and an NFSv4.2 PVC (§6). **Power loss, NFS server restart/network partitions, sustained concurrent turn load on the real binary, and real-Gateway integration through the netvfs SnapshotApply shim (concurrent multi-handle opens fail with `disk I/O error`) are not covered**; validate in your target environment before production. See `../../docs/data-guarantees.md` and `../../docs/validation-report.md`.

---

## 6. Real OpenClaw binary end-to-end validation (2026-12-24)

OpenClaw `2026.10.9 (8b18b55)` ran directly in k3s pod `openclaw-quarantine-lab` (Node `v24.22.2`, SQLite `3.53.4`), with the same state on pod-local XFS (`/hot/oc-stock-state`) and an NFSv4.2 PVC (`/pvc/oc-stock-nfs-state`). The reusable WS probe `tools/openclaw_gateway_ws_probe.mjs` (or `openclaw gateway call <method> --url ws://127.0.0.1:<port> --token <token> --json`) verified the Gateway:

| Run (state / cold restart) | `health` | Plugins | `sessions.list` | `chat.history` |
|---|---|---|---|---|
| Local XFS initial | `ok=true`, 97 ms | 18 / 0 errors | `key=agent:main:main`, `displayName=Hi`, `sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d` | `role=user`, `content="hi"`, matching `sessionId` |
| Local XFS cold restart | `ok=true`, 1,690 ms | 18 / 0 errors | identical to initial | identical to initial |
| NFSv4.2 PVC initial | `ok=true`, 96 ms | 18 / 0 errors | identical to initial | identical to initial |
| NFSv4.2 PVC cold restart | `ok=true`, 110 ms | 18 / 0 errors | identical to initial | identical to initial |

- `openclaw doctor --json` on both local and NFS returned `checksRun=36`, three advisory warnings (loopback-only bind, plaintext fields in `openclaw.json`, stale Control UI assets) and zero errors.
- `openclaw doctor --session-sqlite inspect --session-sqlite-all-agents --json`: `integrityCheck=ok`, `dbSizeBytes=421224448`, `sqliteEntries=1`, `issues=[]`, matching `sessionId` (events=2).
- Redacted evidence: `results/openclaw-real-gateway-k3s-20261224.json`; full lab record: `../../docs/validation-openclaw-sidecar.md` §18. Real Gateway integration through the netvfs SnapshotApply shim still fails under concurrent multi-handle opens (`disk I/O error`) and is not counted as validated.

---

## 7. Shape B: Rust publisher sidecar, dynamic multi-agent databases, and the sync gate (2026-12-25)

- **Manifest**: `k8s/openclaw-sidecar-gate.yaml`. OpenClaw only mounts `/hot` (`emptyDir`) and writes plain SQLite; the sidecar exclusively owns the PVC and runs with `--agents-root=/hot/state/agents --durable-root=/pvc/agent-durable`, recursively discovering every `*.sqlite`/`*.db` (depth ≤ 8, including subagent/codex-home databases created at runtime by `openclaw agents add <id>` and `chat.send`) and managing the global `state/openclaw.sqlite`. Missing local databases are restored from durable at startup and new databases are seeded automatically.
- **Durable mapping**: `agents/<id>/agent/openclaw-agent.sqlite` → `<durable>/<id>`; other nested databases (for example `agents/helper/agent/codex-home/state_5.sqlite`) → `<durable>/.dbs/<relative-path>`; the global `state/openclaw.sqlite` → `<durable>/.state/openclaw.sqlite`. When `--agents-root` is named `agents`, `DIR/../state/openclaw.sqlite` is auto-managed; `--state-db PATH` overrides it and `--no-state-db` disables it. Config files such as `openclaw.json` are not synchronized.
- **Sync gate**: `--gate-listen=0.0.0.0:19090` serves `/ready` (200 while open, 503 while closed) and `/live` (always 200). Per database, `pending = max(unread WAL bytes, last capture hint) + staged estimate`; the aggregate gate closes when pending stays non-zero longer than `--sync-stall-timeout-ms` (default 30000) or when `fenced`/`stopping`. Stale WAL tail frames left by real OpenClaw `PASSIVE`/`RESTART` checkpoints are ignored via frame-salt checks and are not counted as pending. Point the main container's readiness probe at `/ready`; use `/live` for the sidecar's own readiness/liveness (avoid the lock-taking `status`).
- **Validation result (k3s, 2026-12-25)**: all five scenarios passed — no database yet and idle databases kept `/ready` 200, gate open, pending 0; `openclaw agents add sub2` created 5 sub2 databases within 3 s (15 total), and three `chat.send` calls added 3 legacy agent databases plus 3 `thread_history_1.sqlite` within 2 s (21 total, 22 with the sample); publication stall and `ctl pause` capture stall both made `/ready` 503 and the main container NotReady within 2 s while the sidecar stayed ready with `restarts=0`, `/live` 200 and `ping` responsive (`staged=4136` / `wal_unread=4120` respectively), recovering within 1 s after fixing the directory or `ctl resume`; `ctl stop` released all 22 databases; four restore samples (legacy and `.dbs` nested) matched snapshot SHA-256 and passed `PRAGMA integrity_check=ok`.
- **Evidence and scope**: `results/openclaw-sidecar-gate-k3s-20261225.json`; full record in `../../docs/zh-CN/validation-openclaw-sidecar.md` §22.5 and `../../sidecar/README.md`. The gate only affects probes/Service traffic and does not block writes inside OpenClaw; sustained model-turn load, SIGKILL/grace-period overrun, power loss, and multi-replica writers were not exercised.
- **Fresh-Pod empty-durable run (real OpenClaw image, 2026-12-26)**: `tools/openclaw_fresh_pod_sidecar_e2e.mjs` ran on Ubuntu Docker 29.6.1 with the real `agentteams-harness-openclaw:v1.2.8` image. The sidecar started before the Gateway with empty `/hot` and empty durable; before the first chat it dynamically discovered and seeded the global `state/openclaw.sqlite` (`seq=12`, `db_size=1,458,176`; durable snapshot matched size with `integrity_check=ok`). After the baseline chat it managed 8 DBs (global state, `main`, and 6 nested `codex-home` DBs; state `seq=29`, main `seq=7`). With a fresh `/hot` and the same durable root, all 8 DBs were restored automatically (state/main SHA-256 matched the snapshots); Gateway history survived and a second chat advanced main `seq` 7→20 and state `seq` 41, with both markers in the final snapshot and `integrity_check=ok`. All 50 assertions passed; see `results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json` and `../../docs/validation-openclaw-sidecar.md` §25. Single-database `run` also auto-bootstraps an empty durable root when the local DB already exists (`--local-db` overrides the path); when the sidecar starts before the local DB exists, use multi-agent mode or restart the single-database sidecar. Scope: Ubuntu Docker + ext4 bind mounts, not k3s/NFS; sustained model turns, SIGKILL/power loss, multi-replica writers and `openclaw.json` config synchronization were not covered.
