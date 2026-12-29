# PVC guide: choosing and configuring SQLite storage

**English** | [简体中文](zh-CN/pvc-guide.md)

This guide turns the measurements in [`validation-report.md`](validation-report.md) into deployment choices for SQLite on Kubernetes network-backed PVCs. Validate on the actual storage class and mount options before rollout.

## 1. Classify the storage first

```bash
findmnt -T /data/app.db -o TARGET,SOURCE,FSTYPE,OPTIONS
stat -f -c 'f_type=0x%t f_bsize=%S' /data/app.db    # 0x6969=NFS, 0x517b=SMB
mount | grep -Ei 'nfs|cifs|smb|fuse|ceph'
python3 examples/openclaw-migration/tools/openclaw_preflight.py /data
```

| Detected | Meaning | Policy |
|---|---|---|
| `ext4`/`xfs` on local disk or `emptyDir` | local filesystem | Pattern A / local hot DB |
| `ext4`/`xfs` on a **RWO block PVC** (RBD/Longhorn/iSCSI) | looks local to SQLite, single node at a time | Pattern C (WAL + single writer) |
| `nfs*`, `nfs4`, `cifs`/`smb`, `9p`, `virtiofs`, `ceph`, `gluster` | shared network filesystem | Pattern A preferred; Pattern B only if live SQLite must be on it |
| `fuse.sshfs` / SSHFS | no proper POSIX locks | **refuse** |

## 2. Patterns

### A. Local hot DB + durable snapshots (preferred on RWX)

- SQLite lives on `emptyDir` or a local PV; writes use `WAL + synchronous=NORMAL`.
- Publish consistent snapshots to the PVC with SQLite's backup API or `VACUUM INTO`, then `fsync(file)` → atomic `rename()` → `fsync(dir)`. Keep N snapshots.
- Restore on startup (initContainer) from the newest snapshot.
- Measured (250 ms full-snapshot prototype): local writes 26k–32k txn/s; snapshot copy took 43.5 ms mean / 56.6 ms max, integrity `ok`; last snapshot lag 8,049 rows ≈250 ms of writes. The loop waits 250 ms after each publish, so RPO is bounded by 250 ms + copy time: **≤307 ms worst observed**.
- **Incremental publisher (implemented, lower write amplification):** instead of copying the full DB each interval, the TS `SnapshotApply` driver/facade (or the shape B Rust `netvfs-sidecar` for stock SQLite apps) tails the local WAL and publishes only changed pages as `DSDELTA1` patches (`patches/patch-*.dsp`, IEEE CRC-32) applied to a materialized `snapshot.db` on the PVC; pending patches replay idempotently on restore. Defaults: tick 20 ms, flush interval 100 ms, lease TTL 10 s. Measured 48 rounds: 7.33 MB durable vs 309.51 MB for full snapshots (~42× less), 0 compaction, final 3 files 7.07 MB, cold restore 28.48 ms; sync facade 948.1 turns/s vs 68.4 stock (13.9×), state cold restore 23.25 ms; shape B real OpenClaw 2026.10.9 on k3s: 9 patches / 128 pages, clean-close `snapshot.db` byte-identical to the local DB (0 of 102,842 pages differ), restore 1,024 ms. RPO = last published patch + at most one flush window (default 100 ms) + tick, with pending-patch replay. The sidecar must run before SQLite checkpoints or unlinks the WAL; restore still copies the whole snapshot (O(DB size)); embedded shape A requires all DB access through one owner facade, while real OpenClaw needs shape B ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3). See [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 and [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22, and [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3.
- Alternatives: Litestream/LTX sidecar for continuous replication.
- Manifest example: `examples/k8s/local-hot-snapshot.yaml` (generic) and `examples/openclaw-migration/k8s/openclaw-local-hot-snapshot.yaml`.
- Trade-offs: RPO = snapshot interval + copy time (250 ms + 43.5 ms mean / 56.6 ms max; ≤307 ms worst observed on ungraceful pod loss); `emptyDir` is lost on pod relocation, so restore path must be tested; snapshots cost full DB size × frequency if using full backups.
- On-demand mode: set `SNAPSHOT_INTERVAL=0` to disable periodic snapshots; the sidecar publishes only on `SIGUSR1` and on graceful exit (`SIGTERM`/`SIGINT`). This removes periodic snapshot work at the cost of unbounded RPO (time since the last published snapshot), so use it only when the deployment accepts losing writes after the last snapshot on a hard kill.

### B. RWX / NFS live SQLite (single writer only)

Measured starting point:

```sql
PRAGMA journal_mode = PERSIST;    -- real NFSv4.2: 145.8 vs 95.8 txn/s (+52% over DELETE)
PRAGMA synchronous = FULL;        -- baseline; NORMAL only if you accept losing recent commits
PRAGMA busy_timeout = 30000;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -65536;
-- Optional, only if one connection/process owns the database for its lifetime:
-- PRAGMA locking_mode = EXCLUSIVE;   -- measured 145.8 -> 315.1 txn/s (2.2x)
```

Rules:

- `replicas: 1`, `strategy: Recreate`, never a RollingUpdate; no second pod/node may mount/write.
- Batch writes into transactions (100 rows/txn: 12,918 rows/s with PERSIST+EXCLUSIVE vs ~315 rows/s single-row).
- Never `WAL` on shared mounts (`-shm`/mmap is host-local; second NFS client fails at `PRAGMA journal_mode=WAL` with `disk I/O error`).
- Never `nolock`; avoid `noac` (throughput 0.4–0.7× of default caching). Prefer NFSv4.1/4.2 (`hard,timeo=600,retrans=2`, default caching). If only NFSv3 is available, mount with `local_lock=none` so SQLite's POSIX locks go to the server NLM (`nlockmgr` must be reachable), and verify cross-node `BEGIN IMMEDIATE` contention returns `database is locked`; an in-memory local-hot SnapshotApply setup (see `validation-snapshot-apply.md` §16) avoids direct SQLite locking on the share.
- Under AppArmor/containers, ensure the process can open the DB and create `-journal`.
- If the app can keep a local hot DB, prefer pattern A incremental publishing (TS `SnapshotApply` or shape B `netvfs-sidecar`) over live SQLite on the shared mount; the sidecar route also works for multi-handle apps such as real OpenClaw ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22).
- If target storage makes metadata very cheap and fsync very expensive, compare `DELETE` vs `PERSIST`; our NFSv4.2 loopback showed metadata (`create+fsync+unlink` p50 5.61ms) dominating.
- Manifest: `examples/k8s/rwx-nfs-single-writer.yaml`.

### C. RWO block PVC

```sql
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;   -- or FULL for stricter durability (measure latency)
PRAGMA busy_timeout = 30000;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -65536;
```

- Single pod writer; `strategy: Recreate`; ensure old node is fenced/volume detached before the new pod starts.
- Shared memory/WAL is intact because only one host mounts the volume.
- Manifest: `examples/k8s/rwo-block-pvc.yaml`.

## 3. Using netvfs.so

What it gives you:

1. **Staging decision tool**: inject target storage latency and compare pragma/batch/EXCLUSIVE/PERSIST choices with counters before production.
2. **Production metrics option** (zero delay, wrapper + counters): per-transaction `syncs`, journal open/delete, write bytes, locks. Needs the app/SQLite binding to load the extension and open with `vfs=netvfs`.
3. **Page checksums** (`page_checksum=1`): full-page writes on databases with an 8-byte page reserve (set with `netvfs_reserve_bytes()`; DB header byte 20 == 8) store CRC32C + `NFCK` in the page tail; mismatched full-page reads return `SQLITE_IOERR_DATA`. Covers full-page writes only; databases without the reserve are counted under `page_checks_skipped`. Validated by `tests/test_vfs_features.py` (9/9). CRC32C dispatches to SSE4.2 on x86_64 with a slice-by-8 fallback; it is a detection checksum, not cryptographic protection.
4. **Fault injection and latency histograms** (validation): `netvfs_fault(op, after, kind[, count[, path_suffix]])` injects `eio`/`enospc`/`short_read`/`short_write`/`torn_write`; `timing=1` records 32-bucket histograms for nine op classes, read with `netvfs_hist()`. Process-global; keep off in production.
5. **Group commit** (`group=1`, `syncfs`) for multiple DBs in one process: worked in the simulated serialized-RPC model (syncs/txn 3.0→0.49, 65→150 txn/s) but **not on real NFSv4.2 loopback** (PERSIST +24%, DELETE −10%, WAL −23%; `syncfs` 4.2× slower than `fsync`), so leave `group=0` unless your storage proves otherwise. Note this is VFS-level `xSync` batching, not SQLite transaction/statement batching (see `validation-report.md` §4).

Integration checklist:

- Load `netvfs.so` once per process before opening DBs (`sqlite3_load_extension`); connections open with URI `file:/path/db?vfs=netvfs` or `sqlite3_open_v2(..., "netvfs")`.
- Keep `-Wl,-z,nodelete` when compiling; otherwise closing the bootstrap connection unloads the `.so` and breaks the registered VFS.
- Verify the binary: repo `netvfs.so` is SHA-256 `6dda4664…d30ac991`; the `v0.2.5` release asset is `c0df435a…d71bea5e` (release CI rebuild differs by build-id; the release's `SHA256SUMS` is authoritative for release installs).
- For `page_checksum=1`, create or rebuild the DB with an 8-byte reserve (for example `VACUUM INTO` after setting the reserve) and verify `page_checks` counters; existing DBs without the reserve skip checksumming.
- Set all latency knobs to 0, `timing=0`, `group=0`, and no fault injection in production.
- `netvfs_stats()` counters are process-wide; `netvfs_config` is process-wide.
- Run `python3 examples/python_open.py`, `make test`, and `make test-vfs-features` to validate.

## 4. FAQ

**Why did PERSIST lose in the simulated profile but win on real NFS?**
The injected profile used `meta_us=1000` per open/delete/access. Real NFSv4.2 `create+write+fsync+unlink` measured p50 5.61ms while `fsync` was 0.33ms, so avoiding journal create/delete (PERSIST) beats paying one extra fsync. Tune latency injection to your actual storage, or better, run `scripts/nfs_bench.py` against the real endpoint.

**Can I use WAL on an RWX PVC with a single pod?**
It may appear to work on loopback/same-host NFS, but SQLite's WAL requires shared memory across processes/hosts; our two-client test failed on the second client, and `WAL+NORMAL` showed zero fsync per commit (NFS page cache only). Do not deploy WAL on shared mounts; use local-hot + snapshots instead.

**Why is EXCLUSIVE not always on?**
It prevents other connections from accessing the DB and is only safe when one connection/process owns each database for its lifetime. Multi-connection workers/apps cannot use it directly.

**Does batching or page_size help?**
Batching strongly increases row throughput (fewer fixed per-transaction costs). `page_size=64K` slowed autocommit by ~32% and amplified bytes; keep 4K unless you benchmark a large-transaction workload.

**What about `busy_timeout`, `cache_size`, `mmap_size`?**
Set `busy_timeout=30000` (or higher for slow storage), `temp_store=MEMORY`, `cache_size=-65536` (bounded by memory budget). Do not use `mmap_size` on shared/NFS storage; it is only for local POSIX + WAL per SQLite guidance.

**Does netvfs guarantee data safety?**
It is a VFS wrapper; correctness comes from SQLite's journal/WAL plus storage semantics. It can additionally detect full-page corruption with `page_checksum=1` (`SQLITE_IOERR_DATA` on mismatch). Our crash tests pass for process `kill -9`; power-loss durability depends on `synchronous` and the storage cache behavior and is not verified. Incremental publishing (SnapshotApply / Rust sidecar) is a separate layer with its own lease, patch and restore guarantees; see [`data-guarantees.md`](data-guarantees.md).

**When should I use the incremental publisher instead of the 250 ms full-snapshot sidecar?**
Use it when durable write bytes or snapshot-interval RPO matter: the 48-round run wrote 7.33 MB instead of 309.51 MB (~42× less) with pending-patch replay, and the real OpenClaw shape B run restored a byte-identical 421 MB snapshot in 1,024 ms. It adds a publisher lifecycle (worker or Rust sidecar), a single-writer lease, and requires the publisher to be alive before SQLite checkpoints/unlinks the WAL. Restore still copies the whole snapshot, so a DB larger than the local hot volume still needs the unimplemented `shardvfs` on-demand page path. See [`adoption-guide.md`](adoption-guide.md) and [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md).
