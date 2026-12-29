# Validation report Part 2: SnapshotApply, NFSv3 PVC, and metrics (§15–§17)

[简体中文](zh-CN/validation-snapshot-apply.md) | **English**

Part of the validation report; section numbers follow the single report numbering. §1–§14 are in [`validation-report.md`](validation-report.md); §18–§26 are in [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md). Shared limits are under `Limits` in [`validation-report.md`](validation-report.md).

## 15. Cross-node k3s NFS golden case: DeltaStream incremental sync, bounded local storage and cold start (2026-12-23)

Raw JSON: `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`; harness: `drivers/ts-sqlite/bench/deltastream-nfs-e2e.ts` (`npm run bench:nfs-e2e`); lab manifest: `examples/k8s/deltastream-golden-lab.yaml`.

Environment: k3s v1.30.5; Ubuntu 24.04 control-plane `10.254.254.105` runs the NFSv4.2 server (`itsthenetwork/nfs-server-alpine`, privileged host-network container exporting `/`); CentOS Stream 9 worker `k3s-103` (`10.254.254.103`) mounts the PV. Pod is pinned to `k3s-103` (`node:24-bookworm`); `/pvc` is the NFS mount and `/hot` is an `emptyDir`. Mount line: `10.254.254.105:/ /pvc nfs4 rw,relatime,vers=4.2,rsize=1048576,wsize=1048576,namlen=255,hard,proto=tcp,timeo=600,retrans=2,sec=sys,clientaddr=10.254.254.103,local_lock=none`; Node v24.24.0, SQLite 3.54.1.

Workload: OpenClaw-shaped `sessions` + `messages` (240 sessions; 1,400 baseline messages × 2.6 KB; seed DB 5.9 MB), 48 rounds × 2 waves × 8 concurrent `turn` transactions × 3 messages = 768 turns / 2,304 inserted messages; logical payload 1.244 MB. Each round waits 140 ms (timed delta window). Golden config: local hot WAL+NORMAL; group commit window 5 ms / maxBatch 64; delta flush 100 ms; max_delta_pages 256; max_delta_bytes 1 MiB; compact_delta_count 16; compact_delta_bytes 8 MiB; local budget 10 MiB with `adaptive_batching=1`; read path bypasses the write window and write transaction.

| Metric (48 rounds) | Full snapshot | Delta fixed (compact 16) | Delta golden (adaptive, 10 MiB) | Delta no compaction |
|---|---:|---:|---:|---:|
| Durable bytes written in workload | 309.51 MB | 10.40 MB | **10.58 MB** | 5.06 MB |
| Total durable bytes incl. base import | 315.41 MB | 16.30 MB | 16.49 MB | 10.96 MB |
| Write amp vs workload logical bytes | 248.8× | 8.36× | **8.50×** | 4.07× |
| Round write phase mean (16 turns over 2 waves) | 11.30 ms | 11.42 ms | **8.14 ms** | 12.61 ms |
| Delta uploads / compaction | 49 snapshots / 0 | 49 / 3 | 50 / 3 | 58 / 0 |
| Delta / compacted bytes uploaded | — | 3.72 / 6.22 MB | 3.76 / 6.38 MB | 4.25 / 0 MB |
| Final delta chain | — | 1 delta / 0.09 MB | 10 deltas / 0.85 MB | 58 deltas / 4.25 MB |
| Peak local pressure (10.5 MiB budget) | — | 0.845 | 0.858 | 0.858 |
| Backpressure / write errors | — | 0 / 0 | 0 / 0 | 0 / 0 |
| Cold restore bytes read from NFS | 7.0 MB (single file copy) | 7.05 MB | 7.61 MB | 10.14 MB |
| Cold restore internal time | 19.41 ms copy + 10.40 ms open/check | **66.94 ms** | 80.14 ms | 144.89 ms |
| Cold process wall (incl. Node startup) | 162.11 ms | 247.84 ms | 259.72 ms | 321.24 ms |
| History read p50 (recent / last-50 msgs) | 0.064 / 0.122 ms | 0.062 / 0.106 ms | **0.058 / 0.096 ms** | 0.070 / 0.123 ms |

- **Same-workload group commit comparison (8 rounds, 128 turn transactions)**: per-commit uploads = 128 uploads / 3.272 MB / 15.23 MB durable workload / 285.12 ms round write mean; group commit + 100 ms window = 16 batches/commits, 8 uploads / 0.537 MB / 0.60 MB durable workload / 11.4 ms write mean. Upload count **16×**, delta bytes **6.1×**, durable workload **25.4×**, write-phase latency **25×**; WAL frames→pages coalescing 1.57× (1.0× per commit).
- **Read-path finding and fix**: `GroupCommitDatabase.read()` previously joined the write group-commit queue (waiting `windowMs` and committing a `BEGIN IMMEDIATE` transaction). With a 5 ms window, history reads measured ~5.3 ms p50 even on local hot disk. It now executes immediately when no write is queued (still ordered after pending writes), dropping history reads to **0.06–0.11 ms p50** (~80×) and removing reads from group-commit stats; regression test added in `drivers/ts-sqlite/test/driver.test.ts`.
- **Compaction tradeoff**: 48 deltas without compaction cost 5.06 MB durable bytes but cold restore reads 10.14 MB / 144.89 ms; compacting at 16 keeps the chain bounded (7.05 MB / 66.94 ms) for +5.3 MB of compaction writes. Compaction is required for bounded cold start under long accumulation.
- **Cold start reality check**: at 7 MB, full DeltaStream restore (27 shard files + delta + verification) is ~3.4× slower internally than copying one snapshot file (66.94 vs 19.41 ms), and process wall includes ~120 ms Node startup. Snapshot wins small-DB cold start but writes **29× more** durable bytes (309.5 vs 10.58 MB). For large/long-lived DBs the golden path is on-demand page/shard-index VFS (`shardvfs`) so restart reads only schema/index/hot pages; see `docs/runtime-ops-and-index-layer.md`.

### Raw SQLite operation latencies on the same cross-node NFS PVC (p50 ms)

Stock `node:sqlite` `DatabaseSync` with OpenClaw schema; fresh connection per config; warm SQLite page cache for op rows (OS/NFS client cache not dropped). `quick_check`/`integrity_check` run after reopening.

| Operation | NFS DELETE+FULL | NFS PERSIST+FULL | NFS PERSIST+FULL+EXCLUSIVE | NFS WAL+NORMAL (unsafe reference) | Local WAL+NORMAL reference |
|---|---:|---:|---:|---:|---:|
| Single-row insert (autocommit) | 1.584 | 1.720 | 7.936 | 0.509 | 0.018 |
| Batched 100 rows / txn | 2.856 (34.5k rows/s) | 2.626 (36.9k rows/s) | 2.081 (48.8k rows/s) | 1.077 (77.8k rows/s) | 0.499 (177.6k rows/s) |
| Update session (autocommit) | 1.456 | 1.640 | 0.809 | 0.481 | 0.013 |
| OpenClaw turn tx (3 inserts + 1 update) | 1.786 (534 tx/s) | 1.969 (487 tx/s) | 1.047 (748 tx/s) | 0.578 (1,468 tx/s) | 0.038 (23.4k tx/s) |
| Delete session + messages tx | 1.472 | 1.989 | 0.857 | 0.461 | 0.025 |
| Recent sessions query (warm) | 0.050 | 0.331 | 0.040 | 0.053 | 0.042 |
| Session last-50 messages query (warm) | 0.103 | 0.373 | 0.090 | 0.107 | 0.094 |
| Cold connection: recent sessions | 0.10 | 0.47 | 1.44 | 0.13 | 0.16 |
| Cold connection: last-50 messages | 0.18 | 0.59 | 0.23 | 0.21 | 0.30 |
| `quick_check` / `integrity_check` | 3.62 / 2.03 | 3.96 / 8.33 | 3.80 / 2.02 | 3.74 / 2.12 | 5.16 / 3.21 |

- PERSIST+FULL without EXCLUSIVE pays a hot-journal probe on reads: history queries are **3.6–6.6×** slower than DELETE+FULL (0.331/0.373 ms vs 0.050/0.103 ms); EXCLUSIVE recovers read speed (~0.04/0.09 ms).
- NFS direct OpenClaw turn writes are ~**47×** slower than local WAL (1.786 vs 0.038 ms); the local-hot + group-commit golden path amortizes 8 concurrent turns into one ~0.5 ms batch commit.
- NFS WAL+NORMAL is listed only as a reference; it is unsafe for shared/multi-writer mounts.

Limitations: synthetic workload (no real OpenClaw binary); OS/NFS page cache was not dropped for raw cold-query rows; single writer pod; NFS server not restarted and network not partitioned; local budget in full-restore mode (10 MiB) triggers checkpoints/adaptive batching but requires the C `shardvfs` path for DBs larger than the local budget; 48 rounds is a bounded proxy for long accumulation.


### 15.1 Snapshot-apply path: incremental page deltas applied to a materialized PVC snapshot

The write amp seen in §15 (`compaction` 6.38 MB + shard/manifest rewrites) comes from the fork's durable layout: immutable base shards + delta chain + manifest JSON, which needs `compactDeltaChain` to bound the chain and rebuilds shards on restore. It is not inherent to an incremental commit stream. The intended layout instead materializes a valid SQLite file on the PVC and applies page deltas directly to it:

- Durable files: `snapshot.db` (latest valid SQLite snapshot), `patches/patch-NNNNNNNN.dsp` (page images, `DSDELTA1` + CRC), `state.json` (`seq`, `db_size`, `page_size`). Single writer; applied patches are pruned (keep 1).
- Write path: capture committed local WAL frames → write patch to PVC (fsync + rename) → `pwrite` changed pages into `snapshot.db` at page offsets + `ftruncate`/`fsync` → atomically advance `state.json`. Crash between patch write and apply is recovered idempotently by replaying patches with `seq > state.seq`.
- Cold start: replay any pending patches, then copy the single snapshot file to `/hot` and open it; no shard reassembly, no compaction, no manifest chain.

Same 48-round cross-node NFS workload (harness adds `snapshot_apply` and `snapshot_apply_crash` scenarios):

| Metric | Full snapshot | Delta shard golden (compact 16) | **Snapshot-apply** | Snapshot-apply crash variant |
|---|---:|---:|---:|---:|
| Workload durable bytes written | 309.51 MB | 10.58 MB | **7.33 MB** | 7.24 MB (last apply deferred) |
| Breakdown | 49 full files | 3.76 MB delta + 6.38 MB compact + meta | 3.663 MB journal + 3.658 MB apply + 5 KB state | 3.663 MB journal + 3.568 MB apply |
| Write amp vs workload logical | 248.8× | 8.50× | **5.89×** | 5.82× |
| Compaction / merge rewrites | 0 | 3 compactions, 6.38 MB | **0** | **0** |
| Final durable tree | 2 snapshots (~14 MB) | 16.49 MB / 156 files | **7.07 MB / 3 files** | 7.14 MB / 4 files before recovery |
| Write phase mean (16 turns) | 11.30 ms | 8.14 ms | 11.47 ms | 11.49 ms |
| Patches / pages / frames | 49 snapshots | 50 patches / 917 pages / 1476 frames | 48 / 893 / 1476 (1.65× coalescing) | 48 / 893 / 1476 |
| History read p50 (recent / last-50) | 0.064 / 0.122 ms | 0.058 / 0.096 ms | 0.080 / 0.121 ms | 0.076 / 0.130 ms |
| Cold restore internal | 29.88 ms | 80.14 ms | **28.48 ms** (copy 15.72 + open/check 10.90 + recovery 1.45) | 31.82 ms (recovered 1 patch / 22 pages / 90,112 B in 7.63 ms) |
| Cold process wall | 162.11 ms | 259.72 ms | **166.61 ms** | 174.10 ms |
| Cold integrity / row count | ok / 3704 | ok / 3704 | ok / 3704 | **ok / 3704** (after pending-patch replay) |

- This removes merge/compaction write amp entirely while keeping the cold-start cost of a single snapshot copy (166.61 ms process wall vs 259.72 ms for shard restore). Final durable storage stays at 3 files instead of 156.
- Residual write amp is bounded and explainable: patch-ahead journal + applied pages = ~2× changed page bytes (3.663 + 3.658 MB), plus SQLite's own page/index granularity; there is no periodic full snapshot and no shard rewrite. Cutting the journal copy further requires a storage primitive that makes multi-page apply atomic on NFS, which is not assumed here.
- Cold start is still O(DB size) because the whole snapshot file is copied; for large DBs the page/shard on-demand index layer remains the next step (`docs/runtime-ops-and-index-layer.md`).

### 15.2 SnapshotApplyDatabase strategy, OpenClaw-shaped e2e and runtime-ops root-cause tracing

`drivers/ts-sqlite/src/deltastream/snapshot-apply.ts` turns the §15.1 protocol into a reusable driver strategy: `SnapshotApplyDatabase` / `openSnapshotApplyDatabase()` combines a local hot WAL DB, a patch-ahead journal, in-place page writes to a materialized `snapshot.db` on the PVC, single-writer lease fencing (`owner.json` + `leases/`), idempotent pending-patch replay, local budget/backpressure, and driver-internal runtime ops statistics. The harness adds `snapshot_apply_driver_openclaw` and `snapshot_apply_driver_openclaw_crash`, which exercise the strategy API against the same OpenClaw-shaped workload (48 rounds, 768 turn transactions, 2,304 messages) and cold-restore in a fresh process by opening the strategy again on the same durable directory. Cold-restore runs 20 recent-session queries and 20 last-50 message queries with `SnapshotApplyOpMeta` labels, then verifies `integrity_check=ok` and exact row counts.

| Metric (48 rounds) | Inline snapshot-apply (§15.1) | **SnapshotApplyDatabase (OpenClaw e2e)** | Driver crash variant |
|---|---:|---:|---:|
| Durable workload bytes | 7.33 MB | **7.76 MB** | 7.84 MB |
| Breakdown | 3.663 MB journal + 3.658 MB apply + 5 KB state | 3.880 MB journal + 3.875 MB apply + 5.4 KB state | 3.922 MB + 3.916 MB + 5.6 KB |
| Write amp vs logical payload | 5.89× | **6.24×** | 6.30× |
| Compaction / merge rewrites | 0 | **0** | **0** |
| Patches / pages / frames (coalescing) | 48 / 893 / 1476 (1.65×) | **52 / 946 / 1476 (1.56×)** | 53 / 956 / 1486 (1.55×) |
| Checkpoints (local WAL) | — | 4 | 4 |
| History read p50 in worker (recent / last-50) | 0.073 / 0.113 ms | **0.072 / 0.119 ms** | 0.102 / 0.157 ms |
| Cold restore internal (strategy `restoreInfo.elapsed_ms`) | 28.48–34.97 ms | **33.00 ms** | 45.79 ms (1 pending patch / 10 pages / 40,960 B) |
| Cold start op incl. lease + policy (`cold_start`) | n/a | 64.85 ms | 52.74 ms |
| Cold queries p50 after restore (recent / last-50) | 0.046 / 0.079 ms | **0.076 / 0.115 ms** | 0.067 / 0.105 ms |
| Cold integrity / rows | ok / 3704 | **ok / 3704** | **ok / 3707** (240 sessions; 3 extra messages replayed) |

The driver `round_write_ms_mean` is 27.48 ms because the strategy's `flush()` includes WAL capture and the NFS patch apply; the inline scenario times only SQLite write commits before capture. Durable byte growth over the inline path (+0.43 MB) comes from extra captures at the 20 ms tick boundary and 4 local checkpoints; compaction remains zero. The driver cold-restore child's `total_ms` (174.96 ms) and process wall (321.95 ms) also include lease release, a full `integrity_check`, 40 measured history queries, and runtime-ops SQLite flush/export; the strategy's own restore path is the 33.00 ms `restoreInfo` value.

#### Runtime-ops root-cause trace (driver tables)

Every strategy operation writes `runtime_ops` plus `runtime_op_spans`; cold-start phases also write `cold_start_phases`, and unique SQL statements are classified through `EXPLAIN QUERY PLAN` into `query_plan_stats`. Worker run (`52` patch applies, `768` turns, `144`+`144` history reads):

| Op | n | avg ms | p95 ms | Dominant bottleneck (share) | Remaining |
|---|---:|---:|---:|---|---|
| `turn_write` | 768 | 5.477 | 6.728 | `local_fsync` 100% | group-commit WAL commit |
| `patch_apply` | 52 | 13.745 | 25.313 | `nfs_write` 69.4% | `metadata_rpc` 24.8%, `local_io` 5.8% |
| `local_checkpoint` | 4 | 34.062 | 42.291 | `local_fsync` 100% | WAL truncate |
| `cold_start` (bootstrap import) | 1 | 31.438 | — | `nfs_write` 81.7% | `metadata_rpc` 14.2% |
| `query_session_last50` | 144 | 0.125 | 0.193 | `sql_table_lookup` 100% | non-covering `(session_id, ts)` index → content lookup |
| `query_recent_sessions` | 144 | 0.085 | 0.143 | `temp_sort` 100% | covering index scan + `USE TEMP B-TREE FOR ORDER BY` |

Cold-restore phases recorded by the strategy:

| Phase | Normal cold restore ms | Crash-variant cold restore ms | Bytes / notes |
|---|---:|---:|---|
| `lease_acquire` | 27.74 | 6.36 | NFS metadata + `owner.json`/lease claim |
| `policy_load` | 4.03 | 0.52 | `policy.json` read |
| `recover_patches` | 2.63 | 9.86 | crash variant replays 1 pending patch / 10 pages / 40,960 B |
| `local_copy` | 21.86 | 27.88 | 6,983,680 / 6,987,776 B `snapshot.db` → `/hot` |
| `db_open` | 1.30 | 1.19 | local WAL connection |
| `quick_check` | 6.14 | 6.06 | full snapshot verification |

Root-cause conclusions from the tables:

- **Cold start** is dominated by NFS metadata (`metadata_rpc` 54.0%, mostly lease acquisition) and snapshot copy (`nfs_read` 34.3%), with `verify_cpu` (`quick_check`) at 9.6% and local open at 2.0%. In the crash variant the copy dominates (`nfs_read` 72.8%) because lease acquisition was faster on that run (6.36 vs 27.74 ms); cross-node NFS metadata RPC latency is the high-variance term, so shortening/relaxing the lease and caching metadata is the first cold-start win. The snapshot copy is still O(DB size) and remains the next structural bottleneck for large DBs.
- **History reads** are now attributed by query plan: `query_recent_sessions` scans the `(agent, updated_at)` covering index and sorts with a temp B-tree (`temp_sort`), confirming the missing `(updated_at DESC)` index; `query_session_last50` searches `(session_id, ts)` but must fetch 2.6 KB `content` rows from the table (`sql_table_lookup`). Both are sub-millisecond on the local hot DB; the table points to index/covering-index changes as the next lever, rather than NFS.
- **Writes** split into local commit fsync (`turn_write`, `local_fsync`) and durable patch apply (`patch_apply`, `nfs_write` + metadata RPC). There is no compaction bucket; the remaining ~2× changed-page bytes is the journal + in-place apply cost.
- **Crash recovery** on the real cross-node NFS PVC replayed one pending patch, advanced `state.seq`, restored all rows, and passed `integrity_check` with 3707 messages.

Raw artifacts: `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`; runtime-ops exports `openclaw-snapshot-apply-driver-runtime-ops.json`, `openclaw-snapshot-apply-driver-cold-runtime-ops.json`, `openclaw-snapshot-apply-driver-crash-cold-runtime-ops.json`. Repro: `node bench/deltastream-nfs-e2e.ts all ...` (scenarios `snapshot_apply_driver_openclaw` / `snapshot_apply_driver_openclaw_crash`). Unit tests: `test/snapshot-apply.test.ts`, `test/runtime-ops.test.ts`.

### 15.3 Synchronous SnapshotApply facade for OpenClaw's `node:sqlite` (`DatabaseSync`) and k3s cross-node run

OpenClaw calls `node:sqlite` synchronously (`new DatabaseSync(path)`, `prepare().run/all/get`, `exec("BEGIN IMMEDIATE")`/`exec("COMMIT")`), while `SnapshotApplyDatabase` (§15.2) is async (`write(tx => ...)` / `await`). `drivers/ts-sqlite/src/deltastream/snapshot-apply-sync.ts` adds `SnapshotApplySyncDatabase` / `openSnapshotApplyDatabaseSync()`, and `src/openclaw-adapter.ts` adds `openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, options)`. The facade wraps `SqliteDriver` directly, performs lease/policy/bootstrap/patch replay/`quick_check` in the constructor (cold restore is synchronous), and exposes the `DatabaseSync` surface (`prepare`, `exec`, `function`, `aggregate`, `location`, `isOpen`, `isTransaction`, ...). Prepared-statement results are proxied so `run/get/all/iterate` are classified into semantic ops and query plans automatically; `exec()` records `COMMIT`/`ROLLBACK`. A background timer (default 20 ms tick, 50 ms delta flush) captures committed WAL frames and applies patches; `flush()` forces capture/apply and `close()` flushes before releasing the lease. Timer ticks and patch apply run on the main thread.

Harness: new scenario `ported_snapshot_apply_sync` in `bench/openclaw-e2e.ts` (sync `DatabaseSync` call sites; 5 DBs; 800 sessions × 20 messages; 120 turns of 4 state + 2 agent statements; 100 history reads; 15 deletes). Local hot DBs live in `/hot`, durable dirs in `/pvc`; after seeding the local hot directory is removed so startup measures a true cold restore from NFS. Raw: `drivers/ts-sqlite/bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`; same k3s cross-node NFSv4.2 environment as §15, Node 24.24.0 / SQLite 3.54.1, one sequential run of the 7 scenarios that do not require `netvfs.so` (single run; [`validation-report.md`](validation-report.md) §12 medians across 8 runs still apply to the older scenarios).

| Scenario (same run) | Startup ms | History p50 ms | Turns/s | Turn p50/p95 ms | Delete p50 ms |
|---|---:|---:|---:|---:|---:|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` | 5.66 | 0.095 | 68.4 | 10.223 / 47.073 | 2.569 |
| Ported NFS: PERSIST+FULL, sync | 26.63 | 0.737 | 53.8 | 11.334 / 74.903 | 2.301 |
| Ported NFS: PERSIST+FULL + driver group commit | 9.82 | 0.550 | 681.6 | 11.333 / 15.249 | 4.729 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 9.71 | 0.065 | 386.2 | 19.076 / 41.644 | 5.693 |
| Local hot WAL+NORMAL + 250 ms snapshot sidecar (sync) | 5.78 | 0.074 | 2,188.1 | 0.105 / 0.207 | 0.232 |
| Local WAL reference (RWO shape) | 5.67 | 0.072 | 3,471.7 | 0.100 / 0.212 | 0.227 |
| **SnapshotApply sync facade: `/hot` WAL+NORMAL + page deltas → `/pvc` snapshot.db** | **253.69** | **0.099** | **948.1** | **0.133 / 0.314** | **0.304** |

- Startup comparability: the non-snapshot scenarios open DB files that already exist (no restore); `ported_snapshot_apply_sync` deletes `/hot` after seeding and restores all 5 DBs from `/pvc`. Its 253.69 ms covers 5 × (`runtimeOps` recorder SQLite schema init + lease + snapshot copy + `quick_check` + counts). The state DB's own restore path (`restoreInfo.elapsed_ms`) is **23.25 ms** for a 2,011,136 B snapshot, and the state `cold_start` op including lease/policy/recovery is **27.21 ms**; each agent restores in ~7–10 ms.
- Turn writes: sync turn latency p50 0.133 ms / p95 0.314 ms (13.9× the stock 68.4 turns/s). Patch application is off the turn path in the timer: state DB wrote 4 patches (205,144 B journal + 204,800 B applied + 408 B state; 50 pages; 1,089 WAL frames; 480 commits; 0 checkpoints; 1 chain reset; 4 patches pruned), each agent wrote 4 patches (94,444 B journal + 94,208 B applied; 23 pages; 127 frames; 60 commits). Zero compaction.
- Durable verification after `close()`: all 5 `snapshot.db` files pass `PRAGMA integrity_check` (`ok`); state snapshot matches the final counts exactly (725 sessions / 14,590 messages; `sessionsCountMismatch=0`), final state `snapshot.db` 2,027,520 B, agent snapshots 360,448 B total, `state.seq=6`, agent `seq=5`, agent memory rows 4,120.
- Cold restore phases (state DB): `lease_acquire` 3.593 ms, `policy_load` 0.327, `recover_patches` 0.994 (no pending patches), `local_copy` 15.715 (2,011,136 B `snapshot.db` → `/hot`), `db_open` 0.487, `quick_check` 4.878.

#### Runtime-ops root-cause trace from the sync facade (table-driven)

Every proxied `prepare().run/get/all/iterate` and `exec()` records an op; unique read SQL is classified through `EXPLAIN QUERY PLAN`. State DB run (`112` warm + `3` cold `query_recent_sessions`, `98` warm + `2` cold `query_session_last50`):

| Op | n | avg ms | p50 / p95 ms | Dominant bottleneck (share) | Notes |
|---|---:|---:|---:|---|---|
| `cold_start` | 1 | 27.209 | — | `nfs_read` 60.5% | `metadata_rpc` 18.9% (lease/policy/recover), `verify_cpu` 18.8% (`quick_check` 4.88 ms), `local_io` 1.9% |
| `patch_apply` | 4 | 6.069 | 5.944 / 6.626 | `nfs_write` 50.7% | `local_io` 34.1% (WAL capture + delta encode), `metadata_rpc` 15.1% |
| `insert_message` | 240 | 0.030 | 0.021 / 0.058 | `local_io` 100% | local WAL commit statement |
| `update_session` | 120 | 0.017 | 0.016 / 0.025 | `local_io` 100% | — |
| `insert_meta` | 120 | 0.014 | 0.011 / 0.020 | `local_io` 100% | — |
| `commit` | 15 | 0.089 | 0.071 / 0.329 | `local_io` 100% | delete transactions |
| `query_recent_sessions` (warm) | 112 | 0.025 | 0.024 / 0.033 | `sql_table_lookup` 86.0% | `temp_sort` 14.0%; plan `SCAN sessions USING INDEX idx_sessions_updated` (needs table for `id/title/message_count`) |
| `query_session_last50` (warm) | 98 | 0.038 | 0.035 / 0.046 | `sql_table_lookup` 100% | plan `SEARCH messages USING INDEX idx_messages_session (session_id=?)`; content requires table fetch |
| `delete_message` | 15 | 0.094 | 0.093 / 0.135 | `local_io` 100% | — |
| `delete_session` | 15 | 0.019 | 0.017 / 0.033 | `local_io` 100% | — |
| `count_sessions` | 3 | 0.311 | 0.015 / 0.908 | `sql_index_lookup` 100% | plan `SCAN sessions USING COVERING INDEX idx_sessions_updated` (one outlier) |
| `count_messages` | 2 | 0.027 | 0.017 / 0.036 | `sql_index_lookup` 100% | plan `SCAN messages USING COVERING INDEX idx_messages_session` |

The delete-candidate query (`SELECT id FROM sessions ORDER BY updated_at ASC, id ASC LIMIT ?`) has plan `SCAN sessions USING INDEX idx_sessions_updated` + `USE TEMP B-TREE FOR LAST TERM OF ORDER BY`; its SQL also matches the `query_recent_sessions` classifier, which is why that op count is 115 rather than 100. Conclusions mirror §15.2: cold restore is dominated by snapshot copy (`nfs_read`) with lease metadata second and `quick_check` third; history reads are local hot table lookups (sub-0.05 ms) where the next lever is a covering index for the recent-session list, not NFS; durable write cost sits in `patch_apply` (`nfs_write` ~51%, local capture/encode ~34%).

Limitations of the sync facade: `ported_snapshot_apply_sync` is a single run; the timer applies patches synchronously on the main thread (~6 ms per apply here), so a turn loop that never yields to the event loop defers patches until `flush()`/`close()`; OpenClaw's async agent turns provide natural gaps; patch publication was later moved to the publisher worker ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2). Startup includes 5 runtime-ops schema initialisations, and `quick_check` runs synchronously inside the constructor. No power-loss injection was performed.

Unit tests: `test/snapshot-apply-sync.test.ts` (sync `prepare/exec`, cold restore, crash replay, lease, runtime-ops attribution, OpenClaw adapter) in addition to `test/snapshot-apply.test.ts` and `test/runtime-ops.test.ts`. Local suite: 35 pass / 0 fail / 4 skipped (netvfs-only on Windows; 3 new tests in `test/sqlite-metrics.test.ts`).

## 16. NFSv3 PVC validation (2026-12-23)

**Server / mount.** The lab NFS server container (`itsthenetwork/nfs-server-alpine`, host network on `10.254.254.105`) was v4-only by image default: `/proc/fs/nfsd/versions` was `-3 +4 +4.1 +4.2`, and `rpc.nfsd` / `rpc.mountd` were started with `--no-nfs-version 3`. Enabling v3 required removing `--no-nfs-version 3` from both invocations in `/usr/bin/nfsd.sh` (backup kept at `/tmp/nfsd.sh.v4only.orig` on the host) and restarting the container; versions are now `+3 +4 +4.1 +4.2`. Export: `/export *(rw,fsid=0,async,no_subtree_check,no_auth_nlm,insecure,no_root_squash)`; `rpcinfo -p` shows `nfs` 3/4 on tcp 2049, `mountd` on tcp 49699, `nlockmgr` 3/4 on tcp 40029 / udp 53567. NFSv4.2 remains enabled.

Manifest: `examples/k8s/nfsv3-golden-lab.yaml` adds PV `sqlite-dsvfs-v3-pv` (`server: 10.254.254.105`, `path: /export`, mountOptions `vers=3, hard, timeo=600, retrans=2`), PVC `sqlite-dsvfs-v3-pvc`, and pod `dsvfs-node-v3` pinned to `k3s-103` (`node:24-bookworm`, `/pvc` PVC + `/hot` emptyDir). The existing v4.2 PV/PVC/pod were left untouched; the v4.2 pod still ran the metrics benchmark after the server change. Mount line inside the pod:

```
10.254.254.105:/export /pvc nfs rw,relatime,vers=3,rsize=1048576,wsize=1048576,namlen=255,hard,proto=tcp,timeo=600,retrans=2,sec=sys,mountaddr=10.254.254.105,mountvers=3,mountport=49699,mountproto=tcp,local_lock=none,addr=10.254.254.105
```

Probe on the v3 PVC: single-client `DatabaseSync` tests of `DELETE`, `PERSIST` and `WAL` journal modes with `BEGIN IMMEDIATE`/`COMMIT` all succeeded with `PRAGMA integrity_check = ok` (WAL on NFSv3 remains single-client only and unsafe for shared writers).

### 16.1 OpenClaw-shaped sync workload, NFSv3 vs NFSv4.2

Raw: `drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-nfsv3-pvc.json` (7 scenarios, one sequential run, same harness and defaults as §15.3). NFSv4.2 column is the same-run table from §15.3.

| Scenario (sync `DatabaseSync`) | v3 Startup ms | v4.2 Startup ms | v3 History p50 ms | v4.2 History p50 ms | v3 Turns/s | v4.2 Turns/s | v3 Turn p50/p95 ms | v4.2 Turn p50/p95 ms | v3 Delete p50 ms | v4.2 Delete p50 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Stock OpenClaw NFS: DELETE+FULL | 79.76 | 5.66 | 1.958 | 0.095 | 28.8 | 68.4 | 29.542 / 58.708 | 10.223 / 47.073 | 5.43 | 2.569 |
| Ported NFS: PERSIST+FULL | 289.02 | 26.63 | 8.832 | 0.737 | 21.1 | 53.8 | 41.812 / 100.424 | 11.334 / 74.903 | 5.582 | 2.301 |
| Ported NFS: PERSIST+FULL + group commit | 592.39 | 9.82 | 6.78 | 0.550 | 113.0 | 681.6 | 67.495 / 113.978 | 11.333 / 15.249 | 20.146 | 4.729 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 348.32 | 9.71 | 0.067 | 0.065 | 668.2 | 386.2 | 9.071 / 33.955 | 19.076 / 41.644 | 4.033 | 5.693 |
| Local hot WAL + 250 ms snapshot sidecar | 5.84 | 5.78 | 0.073 | 0.074 | 2,296.3 | 2,188.1 | 0.103 / 0.190 | 0.105 / 0.207 | 0.233 | 0.232 |
| Local WAL reference (RWO shape) | 5.75 | 5.67 | 0.074 | 0.072 | 3,166.5 | 3,471.7 | 0.101 / 0.210 | 0.100 / 0.212 | 0.214 | 0.227 |
| **SnapshotApply sync facade** | 336.77 | 253.69 | 0.105 | 0.099 | 597.7 | 948.1 | 0.135 / 0.294 | 0.133 / 0.314 | 0.488 | 0.304 |

All 7 NFSv3 scenarios ended with `integrity_check=ok`, exact counts (725 sessions / 14,590 messages for state, 4,120 agent memory rows), and 0 compaction in the SnapshotApply scenario.

SnapshotApply sync details on NFSv3:

- State cold restore `restoreInfo.elapsed_ms` **28.50 ms** for 2,011,136 B (v4.2: 23.25 ms), all 4 agents restored from durable. Phases: `lease_acquire` 8.715 ms (v4.2 3.593), `policy_load` 0.524 (0.327), `recover_patches` 3.651 (0.994), `local_copy` 18.372 / 2,011,136 B (15.715), `db_open` 0.489 (0.487), `quick_check` 3.561 (4.878); state `cold_start` op 37.78 ms (27.21). Total 5-DB startup 336.77 ms includes five runtime-ops recorder schema initialisations (as in §15.3).
- Durable counters identical to v4.2: 4 patches for state (205,144 B journal + 204,800 B applied + 408 B state; 50 pages; 1,089 WAL frames; 480 commits; 0 checkpoints; 1 chain reset), 4 patches per agent; final state `snapshot.db` 2,027,520 B + agents 360,448 B; `state.seq=6`, agent `seq=5`; all 5 durable snapshots pass `PRAGMA integrity_check`.
- Runtime-ops root cause on v3: `cold_start` → `nfs_read` 52.0% (`local_copy` 18.37 ms) + `metadata_rpc` 36.5% (lease 8.72 ms + policy/recover) + `verify_cpu` 10.1% (`quick_check` 3.56 ms) + `local_io` 1.4%; `patch_apply` (4× avg 9.20 ms, p95 11.58) → `nfs_write` 52.7% + `local_io` 27.9% + `metadata_rpc` 19.4%; warm `query_recent_sessions` p50 0.026 ms (`sql_table_lookup` 81.6% + `temp_sort` 18.4%), `query_session_last50` p50 0.037 ms (`sql_table_lookup` 100%); `insert_message` avg 0.032 ms, `update_session` 0.018, `insert_meta` 0.012, `commit` 0.115, `delete_message` 0.156, `delete_session` 0.032 (all `local_io` 100%).

### 16.2 48-round DeltaStream / SnapshotApply harness on NFSv3

Raw: `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-nfsv3-pvc.json` (`node bench/deltastream-nfs-e2e.ts all --root /pvc/v3-dsvfs-lab --local-root /hot/v3-dsvfs-lab ...`, default harness options: rounds 48, waves 2, turns 8, window 5 ms, delta flush 100 ms, local limit 16 MiB, compact 16). Same workload as §15 (240 sessions, seed 5.9 MB, 768 turn transactions, 2,304 messages, 1.244 MB logical).

| Scenario (48 rounds) | Workload durable MB | Total MB | Compaction | Write stage mean ms | Cold restore internal ms | Integrity / messages |
|---|---:|---:|---:|---:|---:|---|
| Full snapshot baseline (49 snapshots) | 309.51 | 315.41 | 0 | 11.39 | 90.58 (copy 79.84 + open/check 10.55) | ok / 3704 |
| Delta golden (adaptive, 16 MiB budget) | 5.18 | 11.09 | 1 × 2.16 MB | 16.08 | 509.39 (25 shards + 15 deltas; process total 573.44) | ok / 3704 |
| Inline Snapshot-apply | 7.33 | 12.61 | **0** | 11.54 | 40.34 (copy 26.06 + open/check 11.16) | ok / 3704 |
| Inline Snapshot-apply crash | 7.24 | 12.52 | **0** | 11.56 | 59.97 (replayed 1 patch / 22 pages / 90,112 B, 12.01 ms) | ok / 3704 |
| `SnapshotApplyDatabase` driver (OpenClaw shape) | 7.76 | 13.66 | **0** | 21.99 | 48.41 (`restoreInfo`; process total 144.00) | ok / 3704 |
| Driver crash | 7.84 | 13.74 | **0** | 24.18 | 78.60 (replayed 1 patch / 10 pages / 40,960 B) | ok / 3707 |

Raw SQLite `DatabaseSync` op p50 (ms) on the NFSv3 PVC (same probe as §15 walkthrough; `local_wal_normal` on `/hot`):

| Op | NFSv3 DELETE+FULL | NFSv3 PERSIST+FULL | NFSv3 PERSIST+FULL+EXCLUSIVE | NFSv3 WAL+NORMAL (reference) | Local WAL+NORMAL |
|---|---:|---:|---:|---:|---:|
| Single-row insert (autocommit) | 2.891 | 9.904 | 2.959 | 6.718 | 0.019 |
| Batch 100 rows / txn | 4.800 | 30.562 | 3.987 | 14.175 | 0.529 |
| Update session (autocommit) | 2.560 | 8.051 | 2.506 | 8.727 | 0.014 |
| OpenClaw turn txn (3 insert + 1 update) | 2.969 | 7.634 | 3.667 | 2.357 | 0.045 |
| Delete session + messages txn | 7.972 | 7.728 | 2.200 | 2.999 | 0.015 |
| Recent-sessions query (warm) | 2.030 | 2.470 | 0.039 | 0.641 | 0.041 |
| Last-50 messages query (warm) | 1.819 | 3.547 | 0.096 | 0.676 | 0.093 |

Interpretation: NFSv3 works end-to-end on the PVC and the SnapshotApply strategy keeps its economics (zero compaction, 4 patches/DB, exact counts, 597.7 turns/s = 20.8× the v3 stock 28.8 and 5.3× v3 group commit 113.0). The v3 run pays substantially more metadata/RPC latency than v4.2 in this lab: every scenario's startup is higher (5.7–79.8 ms vs 5.8–337 ms scale; e.g. stock 79.76 vs 5.66 ms, PERSIST 289.02 vs 26.63 ms), cold restore is 28.50 vs 23.25 ms (lease 8.72 vs 3.59), `patch_apply` 9.20 vs 6.07 ms, and direct NFSv3 reads/fulls are slower (raw warm query 2.03 ms vs 0.05 ms on v4.2; full snapshot copy 79.84 ms vs 16.67–29.88 ms). The local hot turn path is unchanged (0.135 ms p50 vs 0.133 ms). Prefer NFSv4.2 when the storage class allows choosing the protocol; NFSv3 is validated and safe with the local-hot SnapshotApply design, single writer only (NLM locks were reachable through host-network dynamic ports 40029/53567; same-node multi-process NLM contention is covered in §16.3, cross-node contention and server restart/network partition were not tested).

Limitations: single run for each protocol; the NFSv3 `delta golden` row uses the harness's default 16 MiB local budget (the v4.2 §15 golden table used 10 MiB and 3 compactions, so only the deterministic byte rows and same-harness comparisons should be compared directly); enabling v3 changed the shared lab server config (v4.2 remained enabled and usable); NFSv3 dynamic mountd/lockd ports require reachable rpcbind/mountd/nlockmgr in production; do not replace NLM with `nolock` (not tested, and it disables cross-client lock exclusion).

### 16.3 NLM lock and `local_lock=none` probe

`local_lock=none` disables client-local POSIX byte-range locking on NFSv3, so SQLite's `fcntl` lock requests go to the server NLM (`lockd` / `nlockmgr`). The pod mount line shows `local_lock=none`, the server's `rpcinfo -p` lists `nlockmgr` 3/4 (tcp 40029 / udp 53567), and the export has `no_auth_nlm,insecure`. `examples/k8s/nfsv3-golden-lab.yaml` now sets `local_lock=none` explicitly instead of relying on the node kernel default.

Probe (`dsvfs-node-v3`, two independent processes in the same pod):

- Process A opens `/pvc/nlm-lock-test/nlm2.db` and holds `BEGIN IMMEDIATE` for 20 s (acquired in 2 ms).
- Process B runs `PRAGMA busy_timeout=0; BEGIN IMMEDIATE` and gets `database is locked` in 1 ms.
- While A holds the lock, host `ss -tn` shows `10.254.254.105:40029` connected to `10.254.254.103:970` in `ESTAB` — the NLM port.
- After A commits, B acquires in 4 ms, writes and commits; `COUNT(*)=3`, `PRAGMA integrity_check=ok`.

Limitation: both processes run on `k3s-103` (same NFS client host). The control-plane host lacks `mount.nfs`, and self-mounting `local_lock=none` on the same host that runs the NFS server stalls NLM requests, so cross-node NLM contention and server restart/lock reclaim (grace/reclaim) were not exercised here; verify them against a production NAS and a multi-node PVC.

**Production NAS checklist**

- First confirm whether the production NAS offers NFSv4.1/4.2; prefer v4.2 when available (built-in locking, no NLM/rpcbind dynamic ports, and faster in this lab).
- For NFSv3 only: confirm NFSv3 is enabled and `rpcinfo -p <nas-vip>` shows `nfs` 3 (tcp 2049), `mountd` and `nlockmgr` (3/4); allow rpcbind/mountd/lockd/NSM ports through firewalls; set `vers=3,local_lock=none` explicitly.
- Cross-node acceptance: two pods on different nodes mount the same PVC; A holds `BEGIN IMMEDIATE`, B with `busy_timeout=0` must get `database is locked`. `cat /proc/mounts` must show `local_lock=none`; during the hold, `ss -tn` should show the nlockmgr connection. If B can write, NLM is not enforced and multi-client direct SQLite must not be used.
- Do not use `nolock` or `local_lock=all` to work around NLM; both remove cross-client mutual exclusion. SnapshotApply is single-writer (lease + fencing) and NLM is defense in depth; lock reclaim and `ESTALE`/`EIO` handling after a gateway failover/restart still need real-device testing.

### 16.4 NFSv3 PVC benefit summary

| Metric (same NFSv3 PVC) | v3 stock / baseline | v3 SnapshotApply | Gain |
|---|---:|---:|---|
| OpenClaw-shaped turns/s | 28.8 (stock), 113.0 (group commit) | 597.7 | 20.8× / 5.3× |
| Turn p50 / p95 | 29.542 / 58.708 ms | 0.135 / 0.294 ms | ~219× lower p50 |
| History read p50 | 1.958 ms | 0.105 ms | 18.6× |
| Delete p50 | 5.430 ms | 0.488 ms | 11.1× |
| 48-round total bytes (inline / driver) | full snapshot 315.41 MB; delta golden 11.09 MB + 1 compaction | 12.61 MB / 13.66 MB, 0 compaction | ~25× less than full; no compaction |
| Cold restore (inline / driver / crash) | delta golden 509.39 ms; full snapshot 90.58 ms | 40.34 / 48.41 / 59.97–78.60 ms | 10.5–12.6× faster than delta golden |
| State DB cold restore | — | 28.50 ms (2.01 MB: lease 8.72 + copy 18.37 + `quick_check` 3.56) | same order as v4.2 23.25 ms |
| Durable layout | — | 4 patches/DB, 0 compaction, 5 snapshots `integrity_check=ok`, 725 sessions / 14,590 messages | exact counts, no merge write amplification |

Versus NFSv4.2: v3 reaches 63% of v4.2 throughput (597.7 vs 948.1), cold restore 28.50 vs 23.25 ms, `patch_apply` 9.20 vs 6.07 ms; v3 pays more metadata/RPC overhead while the local-hot turn path is unchanged (0.135 vs 0.133 ms p50). Cost and caveat: total 5-DB startup is 336.77 ms including five runtime-ops schema inits and snapshot copies, higher than stock 79.76 ms at this 800-session scale; cold restore grows linearly with snapshot size, so startup is not the win at this size — the wins are write bytes, history reads, turn throughput and predictable recovery. Prefer v4.2 when the storage class can choose; with NFSv3 only (some NAS setups), SnapshotApply still raises 28.8 turns/s to 597.7 with zero compaction.

## 17. Lightweight optional SQLite metrics and switch overhead

`src/sqlite-metrics.ts` adds an in-memory, opt-in metrics collector alongside (not replacing) the runtime-ops tables. It writes no SQLite file and keeps fixed-size counters, a log-bucket histogram and a bounded ring buffer per category: `cold_start`, `query`, `write`, `commit`, `maintenance`. Options are accepted on `openSnapshotApplyDatabase`, `openSnapshotApplyDatabaseSync` and `openOpenClawSnapshotApplyDatabaseSync`:

```ts
const db = openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/state", {
  storageKind: "shared_network",
  runtimeOps: false,                         // isolate the lightweight metrics
  metrics: {                                    // or true / a shared SqliteMetrics instance
    recentLimit: 64,                            // 0 = aggregates only (lowest overhead)
    sqlLength: 80,                              // optional SQL prefix on events
    onEvent: (e) => { /* push to OTel/Prom/stderr */ },
  },
});
db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)").run(1, Date.now(), "user", "hi");
db.exec("COMMIT");
const snap = db.metricsSnapshot();   // { cold_start{lastPhases}, query, write, commit, maintenance, byOp, recent, total }
db.resetMetrics();
```

The sync facade records through its existing `prepare()` proxy and `exec()` classifier (commit/rollback → `commit`, reads → `query`, writes/DDL → `write`; `patch_apply` / `local_checkpoint` → `maintenance`; cold init → `cold_start` with phase map). The async strategy records `write()`, `read()`, flush/checkpoint and cold init. With the option unset, `metricsSnapshot()` returns `null` and the code takes a single truthiness check per statement.

Overhead measured with `bench/metrics-overhead.ts` (`--ops 20000 --rounds 5`, medians, runtime-ops disabled, local hot DB in `/hot`, durable dir in `/pvc`; raw `bench/results/metrics-overhead-k3s-nfsv4.json` and `metrics-overhead-k3s-nfsv3.json`). Modes: `off` (no metrics), `on` (`metrics: true`: aggregates + 64 recent events), `on_min` (`recentLimit: 0`: aggregates only), `on_callback` (empty `onEvent` + `sqlLength: 80`, no recent ring).

| NFSv4.2 PVC (us/op unless noted) | off | on | Δ on | on_min | Δ on_min | on_callback | Δ on_callback |
|---|---:|---:|---:|---:|---:|---:|---:|
| Autocommit write | 12.786 | 13.778 | +7.8% (+0.99 us) | 12.988 | +1.6% (+0.20 us) | 13.749 | +7.5% (+0.96 us) |
| In-transaction insert | 2.628 | 3.082 | +17.3% (+0.45 us) | 2.865 | +9.0% (+0.24 us) | 3.007 | +14.4% (+0.38 us) |
| Indexed point query | 4.820 | 4.995 | +3.6% (+0.18 us) | 5.014 | +4.0% (+0.19 us) | 5.302 | +10.0% (+0.48 us) |
| BEGIN IMMEDIATE + UPDATE + COMMIT (us/tx) | 9.18 | 9.62 | +4.8% (+0.44 us) | 9.58 | +4.3% (+0.40 us) | 9.53 | +3.8% (+0.35 us) |
| `metricsSnapshot()` call (us) | — | 10.85 | — | 6.29 | — | 6.33 | — |

| NFSv3 PVC (us/op unless noted) | off | on | Δ on | on_min | Δ on_min | on_callback | Δ on_callback |
|---|---:|---:|---:|---:|---:|---:|---:|
| Autocommit write | 12.954 | 13.445 | +3.8% (+0.49 us) | 13.143 | +1.5% (+0.19 us) | 13.087 | +1.0% (+0.13 us) |
| In-transaction insert | 2.577 | 2.936 | +13.9% (+0.36 us) | 2.964 | +15.0% (+0.39 us) | 2.880 | +11.8% (+0.30 us) |
| Indexed point query | 4.829 | 5.215 | +8.0% (+0.39 us) | 5.417 | +12.2% (+0.59 us) | 5.144 | +6.5% (+0.32 us) |
| BEGIN IMMEDIATE + UPDATE + COMMIT (us/tx) | 9.06 | 10.20 | +12.6% (+1.14 us) | 9.94 | +9.7% (+0.88 us) | 9.68 | +6.8% (+0.62 us) |
| `metricsSnapshot()` call (us) | — | 14.11 | — | 6.94 | — | 7.36 | — |

Summary: the optional switch costs about **0.2–1.1 us per statement** in absolute terms on this k3s worker node (medians of 5 rounds; host CPU noise is visible in the few-µs baseline). In-transaction inserts show the highest relative delta (13.9–17.3% for `on`) because the baseline on local hot storage is only ~2.6 us with no fsync; autocommit writes (12.8–13.0 us, dominated by WAL fsync) show 1.5–7.8%. `recentLimit: 0` (aggregates only) keeps the cost near 0.2–0.4 us for writes; `metricsSnapshot()` costs 6–14 us per call and should be sampled, not called per statement; the optional callback is the caller's cost. Disabled mode has no record call or allocation on the statement path. The overhead is independent of NFS protocol since it runs on the local hot connection; differences between v4.2 and v3 rows are measurement noise, not protocol effects.
