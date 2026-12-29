# Migration / switch / rollback runbook

**English** | [简体中文](zh-CN/migration-runbook.md)

Use this checklist when changing how SQLite talks to a network-backed PVC, or when moving an existing database between local disk, PVCs, or page sizes. Two cases:

- **Configuration switch**: same database files; change journal/synchronous/locking/extension/batching.
- **Storage migration**: move database files to a new PVC/filesystem (possibly rebuild with a new `page_size`).

An incremental publisher (TS `SnapshotApply` facades or the shape B Rust `netvfs-sidecar`) adds a third case: keep the live DB on pod-local hot storage and publish a `snapshot.db` + page patches to the PVC. Its seed/run/restore/rollback steps are integrated into Stages 2–4 below; deployment schema and Pod preconditions are in [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 and §4.

Keep a verified backup and a rollback point for both.

## Stage 0 — Preflight

```bash
# Where does the database actually live?
findmnt -T /data/app.db -o TARGET,SOURCE,FSTYPE,OPTIONS
stat -f -c 'f_type=0x%t f_bsize=%S' /data/app.db
mount | grep -Ei 'nfs|cifs|smb|fuse|ceph'

# SQLite version/runtime and extension support (must have ENABLE_LOAD_EXTENSION for netvfs)
python3 - <<'EOF'
import sqlite3
c = sqlite3.connect(":memory:")
print("sqlite", sqlite3.sqlite_version, "load_ext", hasattr(c, "enable_load_extension"))
EOF

# Existing databases: size, journal mode, quick/integrity check, sidecars
python3 examples/openclaw-migration/tools/openclaw_preflight.py /data/app.db --full

# Free space: >= 2x DB size + snapshot retention; shape B seed also needs ~2x transient
# (421 MB DB -> ~843 MB) because it writes a temp copy in durableDir
df -h /data /backup
```

Record:

- Storage kind and mount options (`vers`, `hard/soft`, `timeo/retrans`, caching, `noac`, `nolock`).
- Single-writer proof: K8s `replicas: 1` + `strategy: Recreate`; no CronJob/doctor/CLI writes at runtime; drain old pod before new one starts.
- Baseline metrics: commit p50/p95/p99, TPS, busy/IO errors, sidecar/journals peak, disk bytes; `netvfs_stats()` per-transaction `syncs`/`opens`/`deletes`/`write_bytes` if instrumented.
- Incremental sync plan: shape A embedded facade (single owner facade) or shape B Rust sidecar + stock SQLite app; `localPath` on `emptyDir`, `durableDir` on the PVC, lease TTL / tick / flush interval, sidecar termination mode (K8s 1.29+ native sidecar, or ordinary container with `--drain-timeout-ms` / `--drain-quiet-ms` / `--finish-timeout-ms` + `preStop: ctl drain`), restore order (stop app → confirm sidecar stopped or `ctl stop` → `restore` → start app), RPO target.
- Rollback plan: backup path, sha256, restore commands, allowed maintenance window, acceptance thresholds.

Note: for the 250 ms full-snapshot local-hot pattern, size RPO as snapshot interval + snapshot copy time (measured 250 ms + 43.5 ms mean / 56.6 ms max, ≤307 ms worst observed). For incremental publishing (SnapshotApply / Rust sidecar), RPO = last published patch + at most one flush window (default 100 ms) + tick, plus pending-patch replay; frames checkpointed/unlinked from the WAL while the sidecar is down are not recoverable.

## Stage 1 — Staging validation

1. Copy a production snapshot to the target filesystem/configuration (see Stage 2 for creating a consistent copy).
2. Verify the extension on the target runtime:
   ```bash
   sha256sum netvfs.so
   # repo build:           6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991
   # v0.2.5 release asset: c0df435acf2c890f93e01e8c2741a3a0cb05632fc5e569c2cc5c2cf6d71bea5e
   # release CI rebuild differs by build-id; use the release SHA256SUMS for release installs
   sha256sum sidecar/netvfs-sidecar
   # shape B v0.2.5 release asset netvfs-sidecar-0.1.0-linux-x86_64:
   # c0f629876841562516d3a5b721992acf4d287a007f177ad07e30d83e86379781
   # v0.2.6 and later: use the SHA256SUMS attached to each release
   make test && make test-vfs-features
   ```
3. Measure on the target storage, not just with injected latency:
   - `scripts/bench.py` — simulated matrix when no real endpoint is available;
   - `scripts/nfs_bench.py` / `scripts/nfs_quick.py` — run inside an NFS client container with `/mnt/nfs` mounted (see `nfs-lab.md`);
   - `scripts/crash.py`, `scripts/crash_multi.py`, `scripts/nfs_crash.py` — process crash recovery;
   - `scripts/snapshot.py` — local-hot + online snapshot prototype;
   - `node bench/incremental-sync-stability.ts --out bench/results/incremental-stability-local.json` — 7 scenarios × 2 incremental implementations;
   - `cd sidecar && cargo test` and `node sidecar/test/node-interop.ts` — Rust sidecar protocol, restore, WAL unlink, Node interop.
4. Pick pragmas/batching from `pvc-guide.md` based on data; record the chosen configuration and expected numbers.
5. For OpenClaw, also run the version-specific checks in `examples/openclaw-migration/README.md` (`openclaw doctor --full-integrity-check`, `--session-sqlite inspect --session-sqlite-all-agents`, and `examples/openclaw-migration/tools/openclaw_gateway_ws_probe.mjs` for `health`/`sessions.list`/`chat.history` plus cold restart).

## Stage 2 — Data migration (when moving files/storage)

1. **Quiesce**: stop the application/Gateway and all writers (scale to 0 / stop service; stop CLI/doctor/cron). Confirm no open handles:
   ```bash
   fuser -v /data/app.db /data/app.db-wal /data/app.db-shm 2>/dev/null || true
   ```
2. **Clean shutdown state**:
   ```sql
   PRAGMA wal_checkpoint(TRUNCATE);   -- if WAL
   PRAGMA integrity_check;            -- must return ok before copying
   ```
3. **Consistent backup / target copy**:
   - Single-file backup:
     ```sql
     VACUUM INTO '/backup/app-YYYYMMDD.db';
     ```
     `VACUUM INTO` requires SQLite ≥3.27, works from a live connection, and writes a single file without sidecars. Check the target with `PRAGMA integrity_check`.
   - Offline backup-API copy (recommended for batch migration):
     ```bash
     python3 examples/openclaw-migration/tools/openclaw_migrate.py \
       --src /data --dst /mnt/new-pvc/data --full-integrity
     ```
     This checkpoints, verifies, copies via the online backup API into a temp file on the target, sets a clean single-file journal mode, `fsync`s, atomically renames, fsyncs the directory, re-verifies integrity and per-table row counts, and writes a sha256 manifest.
   - **Do not** manually copy `-wal`/`-shm` files or copy a live database without a checkpoint/backup step.
4. **Page size change** (only if benchmarks justify it): create a fresh empty target DB, set `PRAGMA page_size=...` *before* creating schema, migrate with `VACUUM INTO` or the backup API. Do not change page size in place on an existing WAL DB.
5. **Publish atomically on the target filesystem**:
   - write to a temp path in the same directory,
   - `fsync` the temp file,
   - `rename` to the final name,
   - `fsync` the containing directory,
   - ensure no stale target `-wal`/`-shm`/`-journal` sidecars remain.
6. **Incremental publisher onboarding (shape A / shape B)**:
   - **Shape B (recommended for stock SQLite apps such as real OpenClaw)**: stop the app and checkpoint; on the PVC create `durableDir` and seed from a consistent snapshot:
     `netvfs-sidecar seed --snapshot /hot/.../db --durable-dir /pvc/.../durable --page-size 4096`
     (`seed` needs ~2× DB size transient space and warns if the source `-wal` is non-empty, so checkpoint first). Deploy the app (mounts `/hot` only, never the PVC) and the sidecar (mounts `/pvc`, runs `netvfs-sidecar run --durable-dir /pvc/.../durable --wal-path /hot/.../db-wal --control unix:/var/run/nv/sidecar.sock --ttl-ms 10000 --tick-interval-ms 20 --flush-interval-ms 100`). Wait for `netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock --expect-unfenced status` to succeed before starting the app; the sidecar must be running before SQLite checkpoints or unlinks the WAL. Prefer a K8s 1.29+ native sidecar (terminates after the app); for ordinary containers configure `run --drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` and `preStop: ctl ... drain` with matching budgets, with `terminationGracePeriodSeconds` above drain + finish + margin. `ctl stop` synchronously performs the final drain/flush and lease release; restore order is app stopped → confirm sidecar stopped or `ctl stop` → `restore` → start app. For multi-DB apps such as OpenClaw use multi-agent mode (`run --agents-root /hot/state/agents --durable-root /pvc/agent-durable`; it also manages the global `state/openclaw.sqlite` by default, maps it to `<durable-root>/.state/openclaw.sqlite`, and can be adjusted with `--state-db`/`--no-state-db`): it restores durable DBs missing locally at startup and seeds each newly discovered local DB automatically, so a fresh Pod with an empty `/hot` and empty durable needs no prior `seed`. Single-DB `run` also auto-bootstraps an empty durable root when the local DB exists at startup (`--local-db` overrides the path); if the local DB appears only later, restart the sidecar or use multi-agent mode.
   - **Shape A (embedded TS facade)**: open the local hot DB with `openOpenClawSnapshotApplyDatabaseSync` / `SnapshotApplyDatabase` against an empty `durableDir` (bootstrap writes `snapshot.db` and `state.json{seq:0}`), or seed durable via the driver then reopen. All DB access must go through the single owner facade; real OpenClaw opens from multiple worker threads/child processes, so use shape B there (embedded shape A fails [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3).
   - Deploy `replicas: 1` + `strategy: Recreate`, single lease owner per `durableDir`. After the first publish, verify `state.json.seq` advances, `patches/` keeps the latest patch, and `PRAGMA integrity_check` on `snapshot.db` returns `ok`.
7. **Validate target**:
   ```sql
   PRAGMA integrity_check;  -- ok
   PRAGMA quick_check;      -- ok
   PRAGMA journal_mode;     -- matches plan
   PRAGMA page_size;
   -- compare table row counts / key aggregates against source
   ```
   Then start the app once against the target and perform a write/read/delete smoke test.

## Stage 3 — Cutover

1. Stop old instance; start new instance (single writer only).
2. First 10–30 minutes, watch:
   - App: commit p50/p95/p99, TPS, retries/errors (`SQLITE_BUSY`, `SQLITE_IOERR`);
   - netvfs (if enabled): `netvfs_stats()` deltas per transaction (`syncs`, `sync_fsync`, `sync_syncfs`, `opens`, `deletes`, `write_bytes`) — compare with Stage 0/1 expectations;
   - Incremental sync (if enabled): publisher status (`ctl status` / `stats()`): `fenced` false, `state.seq` advancing, `staged_*` clearing, lease renewal, `patches/` keeps only the latest patch, `state.json` age, sidecar/worker logs (`publish_failed`, `renew_failed`), periodic `PRAGMA quick_check` on `snapshot.db`; alert on `ERR_FENCED`, `ERR_SYNC_STALE`, `SQLITE_IOERR_DATA`;
   - System: disk space, NFS/RBD latency, journal/WAL peak size, checkpoint duration, snapshot job success/lag;
   - Data: smoke read/write, optional `PRAGMA integrity_check` on a snapshot copy.
3. Rollout rules:
   - RWX/NFS: never scale replicas >1 or use RollingUpdate against the same DB.
   - RWO: fence/stop the old node fully before the new one mounts; verify volume detach.
   - Incremental sync: never run two publishers (facade + sidecar, or two pods) against the same `durableDir`; a shape B app must not mount the PVC; set `terminationGracePeriodSeconds` above drain timeout + finish budget + margin; use K8s 1.29+ native sidecar ordering, or for ordinary containers `preStop: ctl drain` with `--drain-timeout-ms` / `--drain-quiet-ms` / `--finish-timeout-ms` (plain `ctl stop` can race app shutdown writes).
   - If any acceptance threshold fails (integrity error, error rate increase, p99 regression, snapshot failure) → rollback.

### Native bare DB <-> SnapshotApply deployment switch

`SnapshotApply` can adopt the native `/pvc/state/state.db` directly with `durableDbPath: "../state.db"` and keeps its sidecar metadata in `/pvc/state/.snapshot-apply`. Switch rules:

- **Single replica + Recreate**: keep `replicas: 1` and `strategy.type: Recreate` on the Deployment so the old Pod exits before the new writer starts; native and SnapshotApply must never run together (native SQLite does not read `owner.json`). Change the code path in the same Deployment template and apply, or scale the old Deployment to 0 and wait for termination first.
- **Clean exit**: `openOpenClawSnapshotApplyDatabaseSync` enables `shutdownSignals` by default; on `SIGTERM`/`SIGINT` it synchronously calls `close()`, flushing pending patches, advancing `state.json`, writing the alignment marker, and releasing the lease. Keep a `terminationGracePeriodSeconds` (30s in the example) and call `close()` explicitly in custom entrypoints.
- **Verify before switching back to native**: call `assertCleanSnapshotApplyHandoff({ durableDir: "/pvc/state/.snapshot-apply", durableDbPath: "../state.db" })` from a one-shot Job or other preflight immediately before applying the native Deployment. Pending patches, an active lease, SQLite sidecars (`-wal`/`-shm`/`-journal`), or a durable snapshot whose content identity differs from `state.json` throw `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`; do not start native until SnapshotApply recovers or a backup is restored. Keep this check out of the steady-state native Pod template: native writes change the snapshot content identity and PERSIST/WAL native connections can leave `-journal`/`-wal` sidecars, so an unconditional initContainer would block later native Pod restarts.
- **Crash and conflict**: when SnapshotApply restarts with pending patches and either the snapshot content identity differs from `state.json` or SQLite sidecars (`-wal`/`-shm`/`-journal`) were detected/recovered, it throws `ERR_DURABLE_SNAPSHOT_MODIFIED` and refuses to replay. This covers data-only WAL commits that leave the main DB size, change counter and header hash unchanged; with no pending patches it refreshes the identity (including mtime/ctime stat changes after WAL recovery) and adopts native writes normally. See `examples/k8s/snapshot-apply-switch.yaml` for a minimal Deployment template.

## Stage 4 — Rollback

1. Stop the new instance (prevent dual writers).
2. Restore from the Stage 0/2 backup to the original location using temp + `fsync` + atomic `rename` + directory `fsync`; remove stale sidecars if restoring a single-file snapshot.
   - For **configuration-only** switches, revert pragmas/config/extension loading and restart.
   - For **storage migrations**, restore target data entered since the cutover if it must be kept, or accept data loss within the migration window.
   - **Incremental publisher rollback**: stop the app, then stop the publisher (`ctl stop` in shape B, which synchronously drains/flushes and releases the lease; `close()` in shape A) so no publish is racing. Replay pending patches and restore/validate `snapshot.db` (`netvfs-sidecar restore --durable-dir /pvc/.../durable --target /hot/.../db` in shape B, then `PRAGMA integrity_check`). `snapshot.db` is a normal SQLite file: after writers are stopped and pending patches replayed, it can be adopted as the rollback database. Remove stale `-wal`/`-shm`; if reverting to direct NFS live SQLite, convert to `journal_mode=DELETE` and remove stale `-shm` (see [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.2). Any writes not yet published into durable are lost (flush window).
3. Start old configuration, run `PRAGMA integrity_check`, row counts/aggregates, business smoke test.
4. Record RPO/RTO actually observed and why rollback happened.

## Stage 5 — Steady-state verification

- Monitor: commit latency, busy/IO errors, `netvfs_stats()` per-txn sync count/write amplification, journal/WAL peak size, checkpoint duration, snapshot age/size, free space; incremental publisher `state.json.seq` advance rate, `patches/` retention, lease renewal, `snapshot.db` integrity, sidecar/worker events, and `page_checks` counters if `page_checksum=1`.
- Periodic checks: `PRAGMA integrity_check` on a snapshot copy at low peak; periodic restore drills (shape B: stop app → `restore` → start app; shape A: `close()`/reopen restore path).
- Change discipline: `page_size` only through a migration; changing `journal_mode`/`synchronous`/`locking_mode`/`group`/`window_us` requires staging benchmarks + crash tests; changing publisher flush/tick/lease/`max_delta_bytes` or enabling `page_checksum` requires staging benchmarks, crash tests (pending patch replay, clean-close WAL unlink), and a restore drill; any multi-writer change requires fencing proof first.
