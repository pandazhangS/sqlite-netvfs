# DeltaStream: incremental group commit, timed delta sync, and hot/cold virtual sharding for a local hot SQLite DB

[简体中文](zh-CN/deltastream.md) | **English**

This document records the implementation in `drivers/ts-sqlite/src/deltastream/`, the validation data measured on 2026-12-22, and the community/technology options evaluated for large OpenClaw databases with small container-local storage. The goal is to replace the periodic full snapshot of the local-hot pattern with a **page-level incremental stream** (eliminating full-snapshot write amplification), while keeping a virtual sharding + statistics-table prefetch design that can later be pushed down into a SQLite C extension.

> Status (v0.2.5, 2026-12-24): the shard+delta DeltaStream runtime below remains the benchmarked TS reference. `netvfs.so` is built and includes the P0 page checksums, fault injection and histograms, but the C `shardvfs`/in-extension WAL capture path described in §6 is still unimplemented. The production incremental path now implemented in this repository is SnapshotApply (`snapshot.db` + page patches; TS driver/facades with a publisher worker) and the shape B native Rust publisher sidecar (`sidecar/`); see §10, [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 and [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22, and `incremental-sync-pod-integration.md` §1.3.

## 1. Summary

- **Write amplification (measured)**: on the same OpenClaw-shaped workload (`sessions` + `messages` + 2 indexes, baseline DB ≈ 6.07 MB, 5 intervals × 3 group-commit waves, 15 commits), the old "local hot DB + one full snapshot per interval" wrote **29,986,816 B** to the shared directory. DeltaStream wrote **468,865 B** (5 delta segments + 5 manifests + LATEST updates), a **63.96× reduction**. Write amplification vs logical workload bytes (194,396 B) dropped from **154.26× to 2.41×**.
- **Incremental group commit / page coalescing (measured)**: syncing every commit produced **443,286 B / 12 uploads** for 12 transactions; group commit with a timed flush window produced **145,231 B / 3 uploads**, a **4× upload reduction** and **3.05× fewer durable bytes**. Within the timed window, 43 WAL frames collapsed into 27 page images (**1.59× page coalescing**).
- **Main workload coalescing**: the fixed-policy run captured 194 WAL frames across 15 commits and uploaded only 100 page images (**1.94×**).
- **Compression (experimental)**: a 128 KB shard compressed with zstd at **10.62×**, decompressed in **0.23 ms**; a 4 KB page compressed at **5.02×** with **0.037 / 0.032 ms** compress/decompress per page (synthetic compressible text; real data will compress less).
- **Restore / cold load (reference simulation)**: full restore reads the whole 6.07 MB database; a page-level on-demand trace with a 1 MB bounded cache fetched **430 KB** (no prefetch) / **455 KB** (hot-shard prefetch), with hit rate **47.8% → 76.6%**. A 64 KB cache (less than two 128 KB shards) thrashed and reached only **10–12%** hit rate.
- **Incremental compaction**: only shards touched by the delta chain are rewritten. One compaction uploaded **9 / 47 shards (1.09 MB)** instead of the full 6.07 MB DB; after compaction, cold-restore reads dropped from 6.31 MB to 6.07 MB and restore time from 240.5 ms to 133.3 ms (Windows local disk; file count/fsync dominates, use relative values only).
- **Pushdown into the SQLite extension (design conclusion)**: the read path naturally fits a C VFS (`shardvfs`); the write path can be implemented by a C extension using `sqlite3_wal_hook` + a background WAL-tailer thread (or a local VFS wrapper observing `-wal` writes). Applications keep their stock SQLite driver and only load the extension and optionally use the standard URI parameter `vfs=shardvfs`. The C extension (`netvfs.so`) is now compiled and ships the P0 page checksums, fault injection and latency histograms, but `shardvfs` and in-extension WAL capture are still not implemented; see §6 and §8. The implemented production incremental path is SnapshotApply (TS driver/facades) and the native Rust publisher sidecar (shape B), which use a materialized `snapshot.db` + page patches instead of shards/deltas (see §10).

> Environment: Windows, 12 vCPU, Node v24.22.2, SQLite 3.53.4. Byte counts are independent of filesystem; latency numbers are local-FS (not NFS) and only for relative comparison. Raw data: `drivers/ts-sqlite/bench/results/deltastream-bench.json`. Reproduce: `node bench/deltastream-bench.ts --out bench/results/deltastream-bench.json`.

## 2. Architecture and data path

Implementation files in `drivers/ts-sqlite/src/deltastream/`:

| File | Role |
|---|---|
| `types.ts` | Constants, default policy, window metrics, types |
| `wal.ts` | SQLite WAL parsing (checksums, commit boundaries, oversized-transaction safety), `DSDELTA1` / `DSSHARD1` binary formats, CRC32 |
| `durable.ts` | Shared-dir layout, atomic writes (temp + fsync + rename + dir fsync), lease/fencing, manifests, content-addressed shards, GC, catalog |
| `metrics.ts` | Four stats tables (window/session hotness/shard hotness/policy) + adaptive policy controller |
| `prefetch.ts` | Stats-table-driven hot/cold virtual shard tiering and startup prefetch plan |
| `shard-store.ts` | Full restore, incremental compaction, `RemotePageStore`/`BoundedPageCache` reference implementation |
| `delta-stream.ts` | `DeltaStreamDatabase` runtime: WAL capture, group-commit coupling, timed upload, checkpoint, compaction, policy loop, VFS helper bridging |

Shared directory layout (only closed, verified immutable files appear on NFS/PVC):

```
LATEST                              atomic pointer (the single commit point)
manifests/rev-<rev>-e<epoch>.json   immutable manifest (shard refs + delta chain)
shards/s-<sha256>.bin               content-addressed base shards (default 64×4 KiB = 256 KiB)
deltas/e<epoch>/d-<seq>.bin         page-delta segments (DSDELTA1)
leases/claim-<epoch>                writer epoch claims
owner.json                          active lease/fencing owner
heat.json / policy.json             cross-pod heat and policy snapshots
```

- **Write path**: SQLite runs only on the container-local hot DB in `WAL + synchronous=NORMAL`, `wal_autocheckpoint=0`, with checkpoints controlled by the runtime. `GroupCommitDatabase` folds concurrent `write()` callbacks into one transaction/commit; a background tick/flush reads new committed WAL frames (checksum-verified, only complete committed prefixes), coalesces the latest page image per page, encodes one `DSDELTA1` segment, and publishes a new manifest/LATEST. SQLite itself never runs against NFS, avoiding NFS locks, silly-rename, and mmap-WAL issues.
- **Oversized transaction safety**: WAL capture ends at commit boundaries; a single transaction bigger than `max_delta_pages/max_delta_bytes` is still captured whole at its commit frame so the stream cannot stall (fixed in this round; covered by `WAL capture consumes an oversized single transaction without stalling`).
- **Read path**:
  - Small DB / full mode: restore all shards and the delta chain into a new local DB;
  - Large DB / sharded mode: write `<local>.dscatalog`, then the `shardvfs` C VFS serves pages on demand (startup prefetch of schema/hot shards + bounded page cache + cold eviction). This repo currently ships the TS reference and catalog format.
- **Compaction**: when the delta chain reaches `compact_delta_count` or `compact_delta_bytes`, only shards touched by the delta chain are rewritten; untouched shards keep their content-addressed references and are not uploaded.
- **GC**: keep the newest `retain_revisions` manifests and the files they reference; orphan files are cleaned on close.
- **Lease/fencing**: `owner.json` + `leases/claim-<epoch>`; manifest publication verifies token/epoch/expiry and rejects an old-epoch writer (`ERR_FENCED`).

**Implemented production variant (SnapshotApply / Rust sidecar):** `SnapshotApplyDatabase` / `SnapshotApplySyncDatabase` (`src/deltastream/snapshot-apply.ts`) and the native Rust publisher sidecar (`sidecar/`, shape B) replace the shard+delta durable layout with a materialized `snapshot.db` + latest page patch (`DSDELTA1`) on the PVC and no compaction; the app still writes a local hot WAL DB. The DeltaStream runtime below (shards, manifests, compaction) remains the measured TS reference for the sharded/on-demand design. See [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 and [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22, and [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3.

### 2.1 Incremental group commit and local-budget coupling

`GroupCommitDatabase` adds `updateBatching({ windowMs, maxBatch })` and `exclusive(fn)` (drain queued business writes, then run a synchronous maintenance callback such as "capture WAL → upload → `PRAGMA wal_checkpoint(TRUNCATE)` → mark cache clean"). Each stats window, `DeltaStreamDatabase` feeds the rolled row to `recommendPolicy`:

| Local pressure / signal | Policy action |
|---|---|
| Low pressure (≤ low water) with workload activity | Grow `group_commit_window_ms`, `group_commit_max_batch`, `delta_flush_interval_ms`, `max_delta_bytes/pages`: merge more concurrent writes into fewer transactions and more commits into fewer deltas |
| High pressure (≥ high water) or WAL lag over limit | Shrink those values; request immediate flush/checkpoint/trim cache; at ≥ 95% backpressure, `write()` throws `ERR_LOCAL_STORAGE_LIMIT` if it cannot drain below threshold |
| Idle window | No change (prevents thresholds creeping upward while idle) |
| Prefetch waste > 50% | Shrink prefetch budget and shard cap; raise them only when hit rate is low and waste is low |
| RSS over limit | Shrink page cache high-water mark and trigger trim |

Measured adaptive policy at low pressure grew 1.25×/window (2→6.104 ms, 64→195, 100→305 ms, 1 MiB→3.2 MiB); bytes written were nearly identical to the fixed policy (470,144 B vs 468,865 B, +0.27%). A pressure test verified shrinking batching, checkpointing, backpressure, and resuming writes after raising the limit.

### 2.2 Hot/cold virtual sharding driven by stats tables

Four local SQLite tables (`deltastream_metrics_window`, `deltastream_session_hotness`, `deltastream_shard_hotness`, `deltastream_policy`) plus cross-pod `heat.json/policy.json`:

- Shard heat uses `reads×1.0 + writes×2.0 + accesses×0.1`, decays with half-life `cold_tier_after_ms`; used prefetches get +10%, unused prefetches −20%;
- `buildVirtualShardPlan` classifies physical shards into virtual hot/cold tiers without moving data, and produces a startup prefetch list within `prefetch_budget_bytes` and `prefetch_max_shards`; shard 0 (SQLite header/schema) is always hot and first;
- The catalog writes `hot <idx>` and `prefetch <idx>` lines for the C VFS admission/retention policy.

## 3. Optimization benefit data (2026-12-22)

### 3.1 Old full snapshot vs DeltaStream

Workload: 240 `sessions` + 1400 `messages` (2.6 KB text, baseline DB 6,070,272 B) + 2 indexes; 5 sync windows, each with 3 waves × 8 concurrent turn write transactions (each inserts 3 messages and updates a session row). The old path ran a read-only `VACUUM INTO` full snapshot to the shared directory per window (equivalent to one 250 ms snapshot-sidecar round).

| Metric | Old: local hot + full snapshot | New: DeltaStream timed incremental |
|---|---:|---:|
| Shared-dir bytes written | 29,986,816 | **468,865** |
| Write amplification vs logical workload bytes | 154.26× | **2.41×** |
| Bytes per window | 5,931,008 | **93,773** |
| Shared-dir files created (workload) | 5 | 10 (5 delta + 5 manifest) |
| Metadata atomic rewrites | 5 | 15 (per segment: delta + manifest + LATEST) |
| Restore read / elapsed (local) | 6,066,176 B / 128.8 ms | 6,310,040 B / 240.5 ms |
| Restore after compaction | — | 6,071,964 B / 133.3 ms |

- **63.96× fewer durable bytes**. DeltaStream adds ~58.7 KB of manifest/LATEST metadata (12.5% of its bytes) and has 3× the metadata writes per window. Possible follow-ups (not implemented): lower manifest frequency, compress manifests (long shard list), or fold LATEST into an atomic manifest directory rename.
- **Restore time**: rebuilding from 47 shard files with per-shard SHA-256/CRC verification took longer on Windows local disk than copying one snapshot file (240.5 ms vs 128.8 ms); after compaction it fell to 133.3 ms. This supports avoiding full restore for large DBs and using sharded on-demand reads/background hydration; shard count, verification cost, and local-FS metadata performance dominate. Do not extrapolate local latency to NFS.
- **Compaction cost/benefit**: at the end of the workload, the delta chain was 410,180 B; compaction rewrote 9/47 shards and uploaded 1,089,860 B, reducing restore bytes by 410 KB and restore time from 240.5 to 133.3 ms. Compaction should wait until the chain reaches thresholds (default 32 segments or 8 MiB).

### 3.2 Group commit + timed coalescing vs per-commit upload

3 rounds × 2 waves × 2 concurrent transactions (12 transactions total), same schema/baseline:

| Metric | Per commit: `windowMs=0, maxBatch=1`, flush each | Group commit + timed: 5 ms / 64, flush per round |
|---|---:|---:|
| Delta uploads | 12 | **3 (−4×)** |
| Delta bytes | 291,532 | **110,808** |
| Shared-dir bytes written | 443,286 | **145,231 (−3.05×)** |
| WAL frames / uploaded pages | 71 / 71 | 43 / **27 (1.59× coalescing)** |
| Metadata atomic rewrites | 36 | **9** |

In the main workload (5 rounds), 194 captured frames became 100 uploaded pages (1.94× coalescing); group commit folded each wave of 8 concurrent transactions into ~1 batch (avg batch 7.56; 16 batches including the baseline transaction).

### 3.3 Cold-load / small-local-cache reference experiment

A 6.07 MB, 47 × 128 KB shard read-only reference store simulated 201 page accesses (page 1 + 70% hot shards 0/1 + 20% warm shards 2–5 + 10% cold historical shards), using page-level `pread` and a bounded LRU cache (TS reference, not the compiled C VFS):

| Local cache | Strategy | Remote bytes fetched | Hit rate | Evicted pages | Est. remote read time* |
|---:|---|---:|---:|---:|---:|
| Full restore | read whole DB | 6,070,272 | — | — | — |
| 64 KB | no prefetch | 737,280 | 10.4% | 164 | 59.4 ms |
| 64 KB | prefetch shard 0 | 856,064 | 11.9% | 193 | 69.0 ms |
| 256 KB | no prefetch | 524,288 | 36.3% | 64 | 42.2 ms |
| 256 KB | prefetch shard 0 | 561,152 | 47.8% | 73 | 45.2 ms |
| 1 MB | no prefetch | 430,080 | 47.8% | 0 | 34.7 ms |
| 1 MB | prefetch 2 hot shards (256 KB) | 454,656 | **76.6%** | 0 | 36.6 ms |

\* Estimated at 0.33 ms per 4 KB remote page read (from `nfs_raw.json` pwrite+fsync p50; order of magnitude only).

- **Byte savings**: on-demand reads need 0.43–0.86 MB vs 6.07 MB full restore (≈7–14× fewer bytes); avoid loading the whole DB locally.
- **Cache granularity**: a 64 KB cache is smaller than two 128 KB shards and thrashes badly; prefetch also evicts the tiny cache. Keep cache ≥ 2× shard size and prefetch budget ≤ cache/2.
- **Prefetch tradeoff**: with a 1 MB cache, prefetch raised hit rate from 47.8% to 76.6%, but full-shard prefetch included 6 never-accessed pages, increasing total bytes slightly (430→455 KB, +5.7%). Prefetch mainly reduces synchronous miss latency/first-screen jitter; the policy must shrink when `preload_wasted` grows.

### 3.4 Compression experiment (synthetic text workload; route check only)

| Method | Compressed size | Ratio | Compress time | Decompress time |
|---|---:|---:|---:|---:|
| gzip whole DB | 671,862 B | 9.03× | 92.6 ms | 10.0 ms |
| zstd whole DB | 101,535 B | 59.8× | 4.95 ms | 5.96 ms |
| brotli whole DB | 54,706 B | 111.0× | 1,390 ms | — |
| zstd one 128 KB shard | — | 10.62× | — | 0.23 ms |
| zstd one 4 KB page (avg) | 815 B | 5.02× | 0.037 ms | 0.032 ms |

The workload reuses 24 text templates, so ratios are much higher than real OpenClaw data. The transferable conclusions: **zstd dominates gzip/brotli on speed and ratio**, and per-page/block independent compression plus an index (e.g. zstd seekable frames) preserves random page access while shrinking cold transfer, at the cost of index decoding, CPU, and format fields.

## 4. Community / new options as selectable strategies

> Assumptions: SQLite (ideally stock driver), single writer, shared PVC/NFS, small container-local storage cap, fast cold start/on-demand load, growing data. Ordered by fit; “not implemented” means not built/tested in this repo yet.

| Option | Representative source | Problem it solves | Fit / cost | Suggested status |
|---|---|---|---|---|
| **A. Page-indexed on-demand VFS** | Litestream 0.5 VFS/LTX read replicas (2025-10; LTX page index, per-page object fetch + cache); turbolite (Rust SQLite VFS, S3 page reads + compression/encryption) | Large-DB cold start without downloading the whole DB; serve queries with a tiny local cache | High: matches `shardvfs` design; needs C VFS + page index + cache; per-page RTT dominates, needs prefetch | Design done, TS reference validated (§3.3); C `shardvfs` still not implemented (current `netvfs.so` has P0 checksums/fault injection/histograms only) |
| **B. Writable VFS + local write buffer + background hydration** | Litestream Writable VFS (Fly.io, 2026-02, Sprites/JuiceFS): ~1 s write-buffer sync to object storage; background full-DB hydration while serving remote reads, then switch | Instant read/write cold start; gradually becomes local when disk allows | High: isomorphic to local hot DB + delta stream + prefetch; single-writer assumption matches; its ~1 s sync is weaker than our configurable 100 ms window; hydrate file must obey local budget | Optional strategy: background hydration (not implemented) |
| **C. Official `sqlite3_rsync`** | SQLite 3.47+ tool (2025 docs; page-hash exchange over SSH, changed pages only, consistent live copy) | Migration/bootstrap/backup catch-up without full copy; could seed base or second cold backup | Medium: batch/offline/migration, not low-latency page cache; requires compatible WAL/page size; external tool | Optional: migration/seed strategy (not integrated) |
| **D. Cold-shard compression (zstd seekable / per-page frames)** | zstd seekable format; SQLite zstd compression experiment (2026-02) | Smaller cold storage/transfer while keeping random page access | Medium-high: cold tier only; block index; CPU for bandwidth; synthetic test 5–10× | Optional policy/catalog flag (not implemented) |
| **E. Chunked lazy-load ideas: eStargz landmarks / Nydus chunk+dedup / EROFS fscache** | stargz-snapshotter eStargz docs (landmarks + file prefetch); Nydus (on-demand chunks, cross-image dedup, EROFS+fscache); OCI seekability review (2026-02) | Fetch key blocks at startup, rest on demand; content dedup | Medium: not directly SQLite, but “manifest + key-block prefetch + content-addressed dedup” are already used; adds **block-level sharding** (< one shard) to cut single-page read amplification | Study adopted; block-level sharding not implemented |
| **F. App/filesystem local caches (JuiceFS cache, EROFS fscache, local page cache)** | JuiceFS CSI cache docs (cache-dir/size/prefetch); Nydus/EROFS fscache | Cache hot data on local NVMe/RAM, fewer remote reads | Medium: if the PVC is JuiceFS, tune its local cache; node-level cache size is hard to bound per container and cache failures/poisoning affect reads | Optional deployment tuning; keep a small bounded VFS cache in-app |
| **G. Adaptive policy / stats tables (implemented)** | This repo (`metrics.ts`, `heat.json`) | Tune group commit/delta window with pressure; tune prefetch with read/write heat and waste | High: no external dependency; verified policy activates and stays stable when idle | Enabled; thresholds tunable |
| **H. SQLite WAL2 / BEGIN CONCURRENT branches** | sqlite.org branches (not mainline): two WAL files, concurrent writers / lower checkpoint stalls | Reduce checkpoint jitter or allow concurrent writers | Low: requires custom SQLite build/replacement, conflicts with stock driver/engine premise; does not replace cross-node durability | Watch; evaluate only if custom SQLite is acceptable |
| **I. Alternative engine routes: Turso/libSQL embedded replica, dqlite, DuckDB httpfs** | libSQL embedded replicas; dqlite in-memory VFS + Raft; DuckDB HTTPFS/S3 remote reads | Replication/consistency or analytics throughput | Low: new driver/engine/architecture, not “keep driver”; DuckDB fits analytics sidecars | Not adopted; design reference |
| **J. One SQLite DB per tenant/session + small metadata DB** | Fly Sprites (per-tenant SQLite, small block-map DB + NVMe read cache); earlier repo research | Turns “big DB cold start” into on-demand small DB opens | Medium: data model/routing changes; combine A/B for fleets | Optional if app data model changes |

Since v0.2.2–v0.2.5 the implemented incremental sync path is SnapshotApply (TS driver/facades + publisher worker) and the native Rust sidecar (`sidecar/`), using `snapshot.db` + page patches rather than shards/manifests; see §10. The options above remain candidate work for sharded reads/hydration/compression.

**External sources**

- Litestream Writable VFS (Fly.io, 2026-02-04): https://fly.io/blog/litestream-writable-vfs — page index, on-demand S3 reads, local write buffer, background hydration, single-writer assumption.
- Litestream 0.5 LTX / VFS read-replica discussion: https://news.ycombinator.com/item?id=45581761
- `sqlite3_rsync` (SQLite official, 3.47+): https://www.sqlite.org/rsync.html
- turbolite (SQLite VFS over S3, page-level compression/encryption): https://github.com/russellromney/turbolite
- zstd seekable format / SQLite compression practice: https://github.com/facebook/zstd/blob/dev/contrib/seekable_format/zstd_seekable_compression_format.md , https://anyimossi.dev/journal/sqlite-250gb-zstd-compression/
- eStargz prefetch docs: https://github.com/containerd/stargz-snapshotter/blob/main/docs/estargz.md
- Nydus snapshotter (on-demand chunks/dedup/EROFS+fscache): https://github.com/containerd/nydus-snapshotter
- JuiceFS CSI local cache docs: https://juicefs.com/docs/csi/guide/cache/
- Lazy-pull cache bounds and failure semantics (2026-11): https://arxiv.org/html/2611.11739v1
- SQLite WAL2 branch notes (not mainline): https://sqlite.org/cgi/src/doc/wal2/doc/wal2.md

## 5. Suggested selectable strategies for OpenClaw

1. **Default (implemented, validated)**: local hot WAL + group commit + SnapshotApply page patches to a PVC `snapshot.db` at a 100 ms default flush (TS driver with publisher worker; native Rust sidecar shape B for stock SQLite apps). Measured 48-round durable 7.33 MB vs 309.51 MB per-round full snapshots and 10.58 MB for shard+delta golden; crash replay of 1 pending patch; 948.1 turns/s sync facade vs 68.4 stock. The shard+delta DeltaStream alternative (this page) measured 2.41× write amplification (63.96× fewer bytes than full snapshots) with threshold compaction and full restore; use it as the reference for sharded designs.
2. **Large DB / small local cap**: enable sharded `shardvfs` (still pending; current `netvfs.so` has P0 checksums/fault injection/histograms only); keep local cache `≥ 2× shard size` and `≤ local_storage_limit × 0.5`; startup prefetch budget `≤ cache / 2`, hot tier only; on-demand page fetch + cold-scan rejection/second-hit admission; preserve hot shards and never evict dirty pages; cold evictions re-fetch from PVC (NFS reads are much cheaper than synchronous commit writes).
3. **Cold-cost sensitive**: zstd block compression on cold shards only (not implemented; index per 16–64 pages or zstd seekable frames); never compress the hot DB or current deltas; measure CPU/latency vs transfer savings (synthetic 5–10× is an upper bound).
4. **Startup-first / spare local disk**: optional background hydration (not implemented; Litestream Writable VFS pattern): serve queries on demand first, fetch the full DB/hot shards into local storage in heat order, then switch the read source; must fit the local budget and never let a failed hydration break reads.
5. **Migration/DR**: use `sqlite3_rsync` for initial base catch-up or a second cold backup, then switch to the incremental stream; do not use it as an online page cache. The implemented sidecar also provides `seed` and `restore` for initial seeding/cold recovery.
6. **Tuning knobs**: shard size (64 KB / 256 KB) is the main “cold read amplification vs shard/metadata overhead” knob; this experiment suggests 256 KB (64 pages) for bulk large-DB use and 64–128 KB when the local cache is tiny. Current compaction triggers at 32 delta segments or 8 MiB.

## 6. Pushing the incremental stream down into a SQLite extension (no driver replacement)

**Conclusion: yes.** Both read and write paths can live in a loadable SQLite extension while applications keep their stock driver (Python `sqlite3`, Rust `rusqlite`, Go, Node `node:sqlite`, etc.). The only changes are loading the extension on connection setup and, for sharded reads, using the standard SQLite URI parameter `vfs=shardvfs`; no new DB API or driver wrapper is required.

### 6.1 Read path: `shardvfs` C VFS (design)

- Register a VFS named `shardvfs` wrapping the platform `unix` VFS, linked with `-Wl,-z,nodelete` so closing a bootstrap connection does not unload it. When SQLite opens `file:<local.db>?vfs=shardvfs`, `xOpen` detects `<local.db>.dscatalog`.
- `xRead/xWrite/xTruncate/xFileSize/xSync` are forwarded to the base VFS or the remote shard/delta layer: the main DB file looks like a complete DB; missing pages are fetched newest-delta → older-deltas → base shard; writes enter the bounded local cache (dirty pages are not evictable; clean pages are reclaimed with `fallocate(PUNCH_HOLE|KEEP_SIZE)`); `xFetch` returns OK with a null pointer to avoid mmapping the sparse local cache file.
- On open, prefetch the catalog `prefetch`/`hot` entries within budget; SQL functions `dsvfs_stats()`, `dsvfs_heat()`, `dsvfs_trim()`, `dsvfs_set_cache_limit()`, `dsvfs_mark_clean()` expose observability/control.
- Cold scans/one-off accesses go through a ghost table and are admitted only on a second hit; hot shards are retained first; remote read failures must return errors to SQLite without corrupting already-committed local pages (lesson from lazy container-image caches: cache failures must not become unbounded node disk use or break reads).
- Compatibility: public SQLite VFS abstraction version 3 ABI; only standard `sqlite3_vfs`/`sqlite3_io_methods`; after loading the extension any standard SQLite connection can select it via URI.

### 6.2 Write path: capture + publish inside the extension

Two viable paths:

1. **Extension + WAL-tailer thread (recommended first)**: when loaded on the business connection, the extension reads the main DB path and registers `sqlite3_wal_hook`; a background pthread parses local `-wal` using the same logic as `wal.ts` (salt/offset/checksum, commit boundaries, page coalescing), encodes `DSDELTA1` into a bounded local staging area, and atomically publishes delta + manifest + LATEST to the shared dir. Lease/fencing, GC, compaction reuse the existing file protocol. `sqlite3_wal_hook` wakes the thread immediately after a commit; keep a periodic timer for WAL resets/catch-up.
2. **Local VFS wrapper observing `-wal` `xWrite/xSync`**: wrap `unix` for the business connection, copy frames into a local ring as they are written (lowest capture latency), and use the WAL commit frame (`dbSize>0`) or `sqlite3_wal_hook` for commit boundaries. Higher coupling to WAL internals.
3. **Hybrid**: the C extension only does local capture + staging + read VFS; publishing/lease/compaction/policy run in a same-pod sidecar (or optional SQL-callable control plane). Lowest migration cost from the current TS code and keeps “no driver change”.

### 6.3 Usage without replacing the driver

- Local hot capture (delta stream only): load the extension once on the business connection (e.g. Python `conn.load_extension("/opt/sqlite-netvfs/dsvfs.so")`, or `sqlite3_auto_extension` in a bundled SQLite); SQL and driver APIs stay unchanged.
- Sharded on-demand reads: load the extension once via a `:memory:` bootstrap connection (requiring `-z nodelete`) or `sqlite3_auto_extension`; open the business connection with the standard URI `file:/local/hot.db?vfs=shardvfs`. `node:sqlite` needs `allowExtension: true` and can use the URI path like `SqliteDriver`.
- Configuration/observability via SQL functions or extension parameters/env vars; applications do not call `DeltaStreamDatabase`. The TS runtime remains the reference implementation, fallback when extensions cannot be loaded, and the test/benchmark harness.

### 6.4 Risks and unverified items

- Thread lifecycle/exit: join threads on connection close/process exit. On `kill -9`, unpublished deltas are lost from memory but remain in the local WAL; same-volume restart can replay with a persisted WAL cursor; a fresh pod can only recover from the latest durable manifest (RPO = flush window).
- Single writer: still one writer per DB; multi-process/multi-connection needs a file lock/lease to elect the capturer; readers stay read-only. Never put multi-writer SQLite directly on NFS.
- Build/ABI: compile against SQLite 3.x headers; VFS/io-method structs are append-only, but glibc/musl and platforms need separate builds; `xShm*` must be fully forwarded to the base VFS.
- `netvfs.so` is built and tested for the P0 page checksums, fault injection and histograms, but `shardvfs.c`, its Makefile target and end-to-end tests remain future work. All shard/delta read-path numbers above come from the TS reference; for production incremental sync today use SnapshotApply (TS driver/facades) or the Rust sidecar shape B (§10), and keep the TS shard runtime or full restore as reference.

- Snapshot-apply follow-up (materialized PVC snapshot): apply page deltas directly to `snapshot.db` with an idempotent patch-ahead journal; **no compaction/merge rewrites**. 48 rounds: 7.33 MB durable workload (3.663 MB journal + 3.658 MB apply), 0 compaction, 7.07 MB / 3 files final tree, cold restore 28.48 ms internal / 166.61 ms process wall; crash recovery replayed 1 pending patch (22 pages) and stayed `integrity_check=ok` with all 3704 messages. See [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.1.
- Reusable driver strategy (2026-12-23): `SnapshotApplyDatabase` / `openSnapshotApplyDatabase()` in `src/deltastream/snapshot-apply.ts` implements the same protocol with lease fencing, idempotent replay, local budget/backpressure and driver-internal `runtime_ops` tables (`src/deltastream/runtime-ops.ts`). OpenClaw-shaped e2e: 7.76 MB durable workload (6.24×), 52 patches / 946 pages / 1476 frames, zero compaction, cold restore 33.00 ms internal (or 45.79 ms replaying 1 pending patch / 10 pages on the crash variant), `integrity_check=ok` with 3704/3707 messages. Runtime-ops root cause: cold start `metadata_rpc` 54% (lease) + `nfs_read` 34% (copy) + `verify_cpu` 9.6%; recent-sessions read `temp_sort`, last-50 read `sql_table_lookup`; patch apply `nfs_write` 69.4% + metadata RPC 24.8%. See [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.2.

## 7. Tests and reproduction

- Unit/integration: `cd drivers/ts-sqlite && node --test test/deltastream.test.ts` (binary formats, WAL parsing/torn tail/oversized transaction, full restore, group commit batching and cross-commit coalescing, compression/GC/lease fencing/corruption detection, checkpoint, compaction reuse, virtual shard plan, reference page cache, policy coupling and local backpressure).
- Benchmark: `cd drivers/ts-sqlite && node bench/deltastream-bench.ts --out bench/results/deltastream-bench.json` (~31 s; old full snapshot, fixed/adaptive DeltaStream, per-commit vs group-commit coalescing, cold-cache reference, compression).
- Cross-node NFS E2E: `cd drivers/ts-sqlite && node bench/deltastream-nfs-e2e.ts all --root /pvc/dsvfs-lab --local-root /hot/dsvfs-lab --rounds 48 --delta-flush-ms 100 --compact-deltas 16 --local-limit-mb 10 --out /pvc/dsvfs-lab/results/result.json` (`npm run bench:nfs-e2e`).
- Raw results: `drivers/ts-sqlite/bench/results/deltastream-bench.json`, `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`.

## 8. Limits

- Benchmark write bytes/file counts come from a deterministic workload (filesystem-independent), but throughput/restore latency is from Windows local disk (not NFS); do not treat local restore milliseconds as NFS numbers.
- The cold-cache experiment is a TS page-level reference simulation, not the compiled `shardvfs` C VFS; access trace and compressed text are synthetic, so absolute values do not extrapolate directly to production.
- Not implemented yet: C `shardvfs`/in-extension WAL capture, background hydration, cold-shard compression, block-level sharding, `sqlite3_rsync` integration, multi-writer across pods (single-writer design assumption). Implemented since: `netvfs.so` P0 page checksums/fault injection/histograms, SnapshotApply (TS driver/facades + publisher worker), and the native Rust publisher sidecar shape B (§10).
- Durability boundary: asynchronous publication (DeltaStream delta, SnapshotApply/sidecar page patches) can lose at most the unflushed window on a process crash (default 100 ms, policy-adjustable; pending patches already written to durable are replayed); power-loss behavior of local SQLite `WAL+NORMAL` was not hardware-tested, and shape B requires the sidecar to be alive before SQLite checkpoints/unlinks the WAL. Evaluate against `docs/data-guarantees.md`.

## 9. Cross-node k3s NFS golden case (2026-12-23)

Validated on the Ubuntu/CentOS k3s cluster with a PV mounted over NFSv4.2 from `10.254.254.105` into a pod pinned to worker `10.254.254.103` (`/pvc` NFS, `/hot` emptyDir). Harness: `node bench/deltastream-nfs-e2e.ts all ...`; raw JSON: `bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`; manifest: `examples/k8s/deltastream-golden-lab.yaml`; full tables and raw SQLite operation latencies: `docs/validation-snapshot-apply.md` §15.

- Golden config: local hot WAL+NORMAL, group commit 5 ms / maxBatch 64, timed delta flush 100 ms, max_delta_pages 256, compact_delta_count 16, local budget 10 MiB with adaptive batching, immediate read path.
- 48 rounds (OpenClaw sessions/messages, 768 turns, 1.244 MB logical): durable writes **10.58 MB** vs **309.51 MB** for per-round full snapshots (29× less); write amp 8.50× vs 248.8×; round write phase 8.14 ms; history reads p50 **0.058 / 0.096 ms**; cold restore internal 80.14 ms (7.61 MB), process wall 259.72 ms.
- Same-workload 8-round comparison: per-commit 128 uploads / 3.272 MB / 285 ms write phase vs group commit + timed window 8 uploads / 0.537 MB / 11.4 ms (16× fewer uploads, 6.1× fewer delta bytes).
- Read-path fix: `GroupCommitDatabase.read()` no longer waits for the write batching window or opens a write transaction when the queue is empty; history reads dropped from ~5.3 ms to 0.06–0.11 ms p50 (regression test in `test/driver.test.ts`).
- Compaction at 16 deltas bounds the chain (1 delta / 7.05 MB cold read / 66.94 ms) vs no compaction (58 deltas / 10.14 MB / 144.89 ms) at +5.3 MB compaction writes.
- Cold-start caveat: at 7 MB, full DeltaStream restore is ~3.4× slower than copying one snapshot file (66.94 vs 19.41 ms); small DBs favor snapshots, long-lived/large DBs need on-demand page/shard-index VFS (`shardvfs`) as designed in §6. Runtime ops table and index-layer plan: `docs/runtime-ops-and-index-layer.md`.
- Driver strategy + runtime-ops e2e (`snapshot_apply_driver_openclaw` / `_crash`): `SnapshotApplyDatabase` writes 7.76–7.84 MB durable workload (6.24–6.30×), zero compaction, cold restore 33.0 ms internal; crash recovery replays 1 pending patch (10 pages) with `integrity_check=ok`. The runtime-ops tables attribute cold start to lease metadata RPC (6–28 ms) + snapshot copy (22–28 ms) + `quick_check` (~6 ms), history reads to `temp_sort` (recent sessions) and `sql_table_lookup` (last 50 messages), and patch apply to NFS writes (69%) + metadata RPC (25%). See [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.2.
- Synchronous OpenClaw facade (`SnapshotApplySyncDatabase` / `openOpenClawSnapshotApplyDatabaseSync`): OpenClaw calls `node:sqlite` via sync `DatabaseSync` (`prepare/exec`), not async `write(tx => ...)`. The sync facade wraps `SqliteDriver`, restores from durable in the constructor, proxies `prepare().run/get/all/iterate` to classify semantic ops and query plans, and captures WAL / applies patches in a worker thread via `PublisherWorkerHost` (see [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §20.2). Same cross-node k3s run (`ported_snapshot_apply_sync`, 5 DBs, 800 sessions × 20 messages, 120 turns, 15 deletes): 948.1 turns/s (p50 0.133 ms, 13.9× stock 68.4), history read p50 0.099 ms, state cold restore 23.25 ms (copy 15.72 ms / 2.01 MB + quick_check 4.88 ms + lease 3.59 ms), state durable 4 patches / 205 KB journal + 205 KB apply, zero compaction, all 5 `snapshot.db` `integrity_check=ok` and 725 sessions / 14,590 messages exact. Runtime-ops: cold start `nfs_read` 60.5% + `metadata_rpc` 18.9% + `verify_cpu` 18.8%; `patch_apply` `nfs_write` 50.7% + `local_io` 34.1%; warm history reads `sql_table_lookup` 86–100% (sub-0.05 ms, local hot). See [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.3.
- NFSv3 PVC (`vers=3,local_lock=none`, manifest `examples/k8s/nfsv3-golden-lab.yaml`): the same SnapshotApply design remains valid with zero compaction and 4 patches/DB. OpenClaw-shaped run: 597.7 turns/s (20.8× v3 stock 28.8, 5.3× v3 group commit 113.0), history p50 0.105 ms, state cold restore 28.50 ms; 48-round inline Snapshot-apply writes 12.61 MB total vs 315.41 MB for full snapshots (~25× less), cold restore 40.34 ms vs 509.39 ms for delta golden (12.6×), driver 48.41 ms, crash replay 59.97–78.60 ms (1 patch/10–22 pages). Mount options send POSIX locks to server NLM; same-node two-process `BEGIN IMMEDIATE` contention returned `database is locked` while `ss -tn` showed the nlockmgr connection. v3 is 63% of v4.2 throughput in this lab (597.7 vs 948.1); prefer v4.2 when available, and verify NLM across nodes on a production NAS. Raw: `bench/results/openclaw-e2e-k3s-nfsv3-pvc.json`, `openclaw-deltastream-k3s-nfsv3-pvc.json`; [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §16.
- Optional lightweight metrics (`src/sqlite-metrics.ts`): default-off in-memory counters + log-bucket histograms + bounded recent ring for `cold_start`, `query`, `write`, `commit`, `maintenance`; opt in with `metrics` on SnapshotApply/OpenClaw factories, read with `metricsSnapshot()`. k3s measurements: +0.2–1.1 us/statement with `metrics: true` (in-transaction insert +0.24–0.45 us, 13.9–17.3% relative because the baseline is ~2.6 us), lower with `recentLimit: 0`. Raw: `bench/results/metrics-overhead-k3s-nfsv4.json` / `-nfsv3.json`; [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §17.

## 10. Implementation status: SnapshotApply and native Rust sidecar (v0.2.2–v0.2.5)

- DeltaStream (shards + manifests + compaction) remains the measured TS reference; production incremental sync in this repo now uses SnapshotApply: local hot `WAL+NORMAL`, WAL capture → page patch (`DSDELTA1`) → materialized `snapshot.db` + `state.json` on the PVC, pending-patch replay, no compaction. Two implementations share the on-disk protocol:
  - TS `SnapshotApplyDatabase` / `SnapshotApplySyncDatabase` / `openOpenClawSnapshotApplyDatabaseSync` with `PublisherWorkerHost` (WAL capture/publication in a worker thread) and `LeaseHeartbeat`.
  - Native Rust `netvfs-sidecar 0.1.0` (`sidecar/`, MSRV 1.71, release asset in v0.2.5) deployment shape B: the app keeps stock SQLite on the local hot DB; the sidecar owns the lease, tails `<db>-wal`, publishes patches, drains an unlinked `-wal` on clean close (Unix), and provides `seed`/`run`/`restore`/`ctl`.
- Measured (cross-node k3s NFSv4.2): 48-round SnapshotApply 7.33 MB durable vs 309.51 MB full snapshots (~42× less), 0 compaction, final 3 files 7.07 MB, cold restore 28.48 ms internal, crash replay 1 pending patch (22 pages) with `integrity_check=ok` ([`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15.1); sync facade 948.1 turns/s vs 68.4 stock (13.9×), state cold restore 23.25 ms, 5 snapshots `integrity_check=ok` with 725 sessions / 14,590 messages exact (§15.3); NFSv3 597.7 turns/s and 12.61 MB over 48 rounds (§16). Shape B real OpenClaw 2026.10.9 on k3s (421,224,448 B agent DB): seed 1,599 ms, 8 patches and restore 1,699 ms ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.2); v0.2.5 release-binary rerun: 12 commits → 9 patches / 128 pages, `seq=10`, clean-close `snapshot.db` byte-identical to local DB (0 of 102,842 pages differ), restore 1,024 ms; deterministic Node 24 WAL-unlink test: 2 commits → 2 patches, `seq=2`, restore `seed/row1/row2` with `integrity_check=ok` ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22.3).
- Limits: the early single-agent sidecar e2e covered one agent DB (the global state DB and dynamic `agents/` DBs were added and verified in the fresh-Pod run, [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §25); no model-provider credentials (HTTP 403, only user/custom messages); power loss and sustained concurrent turns not tested; embedded shape A real-OpenClaw integration fails under multi-handle opens (§18.3); restore copies the whole snapshot (O(DB size)), so `shardvfs` remains the large-DB follow-up. See [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 and [`../sidecar/README.md`](../sidecar/README.md).
