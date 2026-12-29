# Validation report

**English** | [简体中文](zh-CN/validation-report.md)

All numbers come from the scripts in `scripts/` and raw JSON in `benchmarks/results/`. Two environments:

1. **Latency-injection profile** (single host, `netvfs` injects per-op latency): `sync_us=5000`, `meta_us=1000`, `write_us=10`, `lock_us=200`, `window_us=500`.
2. **Real NFSv4.2 loopback** (Ubuntu host, Docker containers sharing host kernel): `nfs-server` exporting `/export` (`rw,sync,no_subtree_check,fsid=0,no_root_squash,insecure`) + clients mounted with `vers=4.2,hard,timeo=600,retrans=2`, separate netns per client. Same-host loopback, not cross-machine network.

Host: Ubuntu 24.04, kernel 6.17.0-14-generic, 16 vCPU Xeon Gold 5320, 62 GiB RAM, `/dev/sda2` ext4; Python 3.12.3 bundled SQLite 3.45.1; gcc 13.3.0. Prebuilt `netvfs.so` sha256 `6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991` (updated in §21; §20.1 build was `02ea41a190269dca6d8b997dc272bd9ae414c8e918a83cd6ab3dd36c29d521f1`, original build `5908c528…d7fa3bca`).

## 1. Real NFSv4.2 operation latency (`nfs_raw.json`)

| Operation (4KB) | p50 ms | p95 ms | mean ms |
|---|---|---|---|
| pwrite + fsync | 0.330 | 2.967 | 0.720 |
| pwrite + fdatasync | 0.342 | 2.964 | 0.662 |
| pwrite + syncfs | 1.380 | 3.938 | 1.941 |
| create + write + fsync + unlink | **5.607** | 10.189 | 6.572 |

`create+fsync+unlink` is ~17× the cost of a single fsync; `syncfs` is ~4.2× fsync. This explains why avoiding journal create/delete (`PERSIST`) matters on NFS and why `syncfs` group commit is expensive here.

## 2. Single connection — latency-injection profile (`bench.json`)

| Scenario | txn/s | p50 ms | p99 ms | syncs/txn | Notes |
|---|---|---|---|---|---|
| Local unix WAL+NORMAL autocommit | 88,331 | 0.01 | 0.04 | — | reference |
| Local unix DELETE+FULL autocommit | 236.1 | 4.27 | 8.23 | — | reference |
| netvfs DELETE+FULL autocommit (baseline) | 39.4 | 24.56 | 32.90 | 3.0 | open 1, delete 1, access 2, lock 3, unlock 2, 10.07 writes, 17.2KB |
| netvfs DELETE+NORMAL autocommit | 48.8 | 19.16 | 43.52 | 2.0 | |
| netvfs PERSIST+FULL autocommit | 29.7 | 29.99 | 140.24 | 4.0 | slower than DELETE under this profile (4 syncs) |
| netvfs PERSIST+NORMAL autocommit | 40.6 | 23.94 | 29.29 | 3.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE autocommit | 44.0 | 22.16 | 30.52 | 4.0 | writes 7.34, 9.6KB |
| netvfs DELETE+FULL+EXCLUSIVE autocommit | 43.8 | 22.33 | 27.24 | 4.0 | |
| netvfs DELETE+FULL batch100 | 36.3 commits/s (3,633 rows/s) | 26.79 | 33.46 | 3.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE batch100 | 37.5 commits/s (3,752 rows/s) | 25.64 | 30.96 | 4.0 | |
| netvfs WAL+NORMAL autocommit | 5,659 | 0.16 | 0.46 | 0.0 | reference only; not for shared mounts |
| netvfs WAL+FULL autocommit | 135.9 | 7.02 | 11.51 | 1.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE ps=64K autocommit | 40.9 | 23.83 | 28.74 | 4.0 | write bytes 131.6KB/txn |
| netvfs PERSIST+FULL+EXCLUSIVE ps=64K batch100 | 38.6 commits/s | 24.74 | 31.95 | 4.0 | write bytes 261.6KB/txn |

Zero-delay wrapper overhead on local disk: DELETE+FULL 248→269 txn/s (noise), WAL+NORMAL 96.8k→88.3k txn/s (~−9%).

## 3. Single connection — real NFSv4.2 (`nfs_single.json`)

`netvfs` latency knobs all zero (counters only) unless noted.

| Scenario | vfs | txn/s | rows/s | p50 ms | p95 ms | p99 ms | syncs/txn | Notes |
|---|---|---|---|---|---|---|---|---|
| DELETE+FULL autocommit | netvfs | 95.8 | 95.8 | 10.18 | 15.79 | 17.13 | 3.0 | open 1, delete 1, access 2, lock 3, unlock 2, 10.07 writes, 17.2KB |
| DELETE+NORMAL autocommit | netvfs | 101.0 | 101.0 | 9.66 | 13.42 | 17.78 | 2.0 | |
| PERSIST+FULL autocommit | netvfs | 145.8 | 145.8 | 6.77 | 9.80 | 11.20 | 4.0 | open 2, access 2, 11.07 writes, 17.2KB; no delete |
| PERSIST+NORMAL autocommit | netvfs | 127.0 | 127.0 | 7.25 | 11.30 | 29.82 | 3.0 | |
| PERSIST+FULL+EXCLUSIVE autocommit | netvfs | 315.1 | 318.3 | 2.63 | 5.09 | 6.13 | 4.0 | write 7.31, 9.5KB; no lock/access calls |
| DELETE+FULL+EXCLUSIVE autocommit | netvfs | 259.6 | 262.2 | 3.81 | 7.98 | 8.96 | 4.0 | |
| DELETE+FULL batch100 | netvfs | 84.9 commits/s | 8,494 | 11.29 | 15.33 | 17.24 | 3.0 | |
| PERSIST+FULL+EXCLUSIVE batch100 | netvfs | 129.2 commits/s | 12,918 | 7.43 | 11.25 | 11.78 | 4.0 | |
| WAL+NORMAL autocommit | netvfs | 324.9 | 324.9 | 2.28 | 5.37 | 6.44 | 0.0 | 2.26 writes, no fsync (NFS page cache) |
| WAL+FULL autocommit | netvfs | 180.1 | 180.1 | 5.51 | 8.92 | 9.68 | 1.0 | |
| WAL+NORMAL+EXCLUSIVE autocommit | netvfs | 131,896 | 133,216 | 0.006 | 0.015 | 0.019 | 0.0 | pure page cache; not durable |
| WAL+NORMAL+EXCLUSIVE batch100 | netvfs | 5,480 commits/s | 548,014 | 0.18 | 0.23 | 0.27 | 0.0 | |
| PERSIST+FULL+EXCL autocommit ps=64K | netvfs | 213.7 | 215.9 | 5.16 | 6.86 | 7.93 | 4.0 | 32% slower than 4K |
| PERSIST+FULL+EXCL batch100 ps=64K | netvfs | 152.8 commits/s | 15,281 | 6.07 | 10.18 | 11.77 | 4.0 | +18% rows vs 4K but much larger writes |
| DELETE+FULL autocommit | unix | 81.5 | 81.5 | 10.59 | 15.36 | 52.89 | — | native VFS reference |
| DELETE+FULL batch100 | unix | 79.5 commits/s | 7,951 | 11.55 | 18.77 | 27.03 | — | native VFS reference |
| WAL+NORMAL autocommit | unix | 280.7 | 280.7 | 2.34 | 7.50 | 8.10 | — | native VFS reference |

### Repeatability check (`nfs_quick_v42.json`, 3 reps medians)

| Scenario | txn/s median (range) | p50 ms median | rows/s median |
|---|---|---|---|
| DELETE+FULL autocommit | 90.0 (77.0–94.8) | 10.38 | 90.0 |
| PERSIST+FULL+EXCLUSIVE autocommit | 223.4 (191.9–283.9) | 4.39 | 223.4 |
| DELETE+FULL batch100 | 80.5 (74.4–88.9) | 11.83 | 8,049.6 |
| WAL+NORMAL autocommit | 263.6 (202.9–329.7) | 4.13 | 263.6 |

## 4. Multi-database concurrency and group commit (`nfs_multi.json`, 8 threads × 8 DBs × 80 commits)

| Scenario | group | txn/s | p50 ms | p99 ms | syncs total | fsync | syncfs | batches | syncs/txn |
|---|---|---|---|---|---|---|---|---|---|
| PERSIST+FULL | 0 | 116.0 | 60.78 | 160.72 | 1,920 | 1,920 | 0 | 0 | 3.00 |
| PERSIST+FULL | 1 | 144.3 | 55.39 | 81.75 | 1,920 | 0 | 1,479 | 1,479 | 2.31 |
| DELETE+FULL | 0 | 150.7 | 52.03 | 82.26 | 1,920 | 1,920 | 0 | 0 | 3.00 |
| DELETE+FULL | 1 | 135.0 | 58.62 | 92.13 | 1,920 | 0 | 1,518 | 1,518 | 2.37 |
| WAL+NORMAL | 0 | 1,144.7 | 5.23 | 11.67 | 24 | 24 | 0 | 0 | 0.04 |
| WAL+NORMAL | 1 | 885.8 | 6.07 | 17.32 | 24 | 0 | 16 | 16 | 0.03 |

Simulated multi-DB group commit (`bench.json`, 8 threads × 8 DBs): group=0 serialize=1 65.2 txn/s; group=1 serialize=1 150.4 txn/s; syncs/txn 3.00→0.49. On real NFS loopback the 500 µs window coalesces far less (2.3 syncfs/txn) and `syncfs` itself costs 4.2× `fsync`, so gains are inconsistent → default `group=0`.

Scope of group commit here: `netvfs` `group=1` only coalesces `xSync` calls at the VFS layer via `syncfs(2)`; it still runs one SQLite transaction, journal write/delete, and lock sequence per commit. A driver-level group commit (e.g. liustack/sqlite merging concurrent autocommit statements into one transaction) also removes per-transaction journal and lock round trips, which is why its measured gains are larger. In this NFS run PERSIST improved (116→144.3 txn/s, p50 60.8→55.4 ms, p99 160.7→81.8 ms), while DELETE and WAL regressed.

## 5. Crash recovery

- Simulated local single DB (`crash.json`): DELETE+FULL, PERSIST+FULL, PERSIST+FULL+EXCL, PERSIST+FULL group, WAL+NORMAL, WAL+FULL, WAL+NORMAL group: **5/5 rounds each**.
- Simulated local multi DB (`crash_multi.json`): 8 threads × 8 DBs, PERSIST FULL no-group, PERSIST FULL group, group+serialize, WAL NORMAL group: **3/3 rounds each**.
- Real NFSv4.2 (`nfs_crash.json`): DELETE, PERSIST, PERSIST+EXCL, WAL NORMAL, WAL FULL, PERSIST group, WAL group: **4/4 rounds each**.
- Acceptance: `PRAGMA integrity_check = ok`, rows contiguous from 1, every ACKed row present, at most one unacknowledged row visible (ACK print race). Process crash only; power-loss not covered.

## 6. Two independent NFS clients (`race_*.json`)

| Scenario | Result | Integrity |
|---|---|---|
| DELETE+FULL, two clients × 200 rows concurrent | A 200/200; B 198/200 (ids 1000,1001: `OperationalError: disk I/O error`) | `ok`, 398 rows |
| WAL+NORMAL, two clients × 150 rows concurrent | A 150/150; B failed at `PRAGMA journal_mode=WAL` with `disk I/O error` | `ok`, 150 rows |
| PERSIST+FULL + EXCLUSIVE holder (6s), second client write | second client rejected at `PRAGMA journal_mode=PERSIST`: `database is locked` | `ok`, 1 row |

## 7. Mount option variants (`nfs_quick_v41.json`, `nfs_quick_noac.json`)

| Scenario (median) | 4.2 default (3 reps) | 4.1 (2 reps) | 4.2 + `noac` (2 reps) |
|---|---|---|---|
| DELETE+FULL autocommit txn/s | 90.0 | 96.2 | 39.9 |
| PERSIST+FULL+EXCLUSIVE autocommit txn/s | 223.4 | 251.6 | 159.1 |
| DELETE+FULL batch100 rows/s | 8,049.6 | 8,761.0 | 2,397.6 |
| WAL+NORMAL autocommit txn/s | 263.6 | 220.5 | 132.8 |

`vers=4.1` ≈ `4.2`; `noac` is 0.4–0.7× default throughput. `nolock` not tested (rejected as unsafe).

## 8. Local hot DB + online snapshot (`snapshot.json`)

| Metric (2s window) | No snapshots | Snapshot loop (250 ms wait + copy) |
|---|---|---|
| Writer commits | 52,741 (26,369 txn/s) | 64,770 (32,381 txn/s) |
| Snapshots | 0 | 7 |
| Snapshot time mean / max | — | 43.5 / 56.6 ms |
| Last snapshot integrity | — | `ok` |
| Snapshot lag | — | 8,049 rows ≈ 250 ms of writes; RPO ≤307 ms worst observed (250 ms wait + 56.6 ms max copy) |

The throughput difference is run-to-run noise (disk/scheduling); the point is writer stays at local-disk speed while snapshots are published with RPO ≈ interval + copy time (250 ms + 43.5 ms mean / 56.6 ms max; ≤307 ms worst observed).

## 9. Classic SQLite behavior suite (`test_classic.json`)

`tests/test_classic.py` covers ACID commit/rollback, savepoints and constraint atomicity, foreign keys, journal modes (DELETE/TRUNCATE/PERSIST/WAL) and WAL CHECKPOINT(TRUNCATE), integrity/quick check, corrupted-page detection, online backup/restore, concurrent backup consistency, `VACUUM`/`VACUUM INTO`/8K pages, lock contention with `busy_timeout`, EXCLUSIVE guard, multi-threaded group commit correctness, and `kill -9` recovery across DELETE/PERSIST/WAL/group modes. Expect all PASS; raw report in `benchmarks/results/test_classic.json`.

## 10. H1–H14 coverage

| ID | Item | Status | Evidence |
|---|---|---|---|
| H1 | NFS baseline & policy | simulated + real NFS | DELETE FULL 39.4 (sim) / 95.8 (NFS); 3 fsync + journal + locks per txn |
| H2 | Forced WAL boundary | simulated + real NFS | single-client works (NFS WAL+NORMAL 324.9 txn/s, 0 fsync); two-client WAL fails; not for RWX |
| H3 | synchronous levels | simulated + real NFS | FULL/NORMAL compared; power-loss not tested |
| H4 | batching / group commit | verified | batch rows +92× (sim) / +41× (NFS); group benefits simulation only; NFS keep off |
| H5 | checkpoint / journal strategy | simulated + real NFS | PERSIST slower in sim, faster on NFS (+52% vs DELETE); checkpoint scan not exhaustive |
| H6 | locking_mode=EXCLUSIVE | verified + integrated | sim +48%; NFS PERSIST 145.8→315.1 (2.2×), DELETE 95.8→259.6; adapter option + E2E group commit 168.8–175.9→222.0–258.2 turns/s |
| H7 | page_size | simulated + real NFS | 64K no win for small txns, write amplification |
| H8 | cache/mmap/temp_store | not A/B'd | fixed cache_size/temp_store in benchmarks; mmap disabled for shared mounts |
| H9 | busy_timeout / tx modes / multi-writer | partial + two-client race | single-writer and conflicts tested; full concurrent app workload not benchmarked |
| H10 | local hot + snapshot | prototype verified | 26k–32k txn/s local, snapshot 43.5 ms mean / 56.6 ms max, integrity ok, RPO ≤307 ms worst observed (250 ms interval + copy); Litestream sidecar not deployed |
| H11 | page-frame log / group commit prototype | **implemented + measured (TS)** | `syncfs` group commit done; §14 adds page-level delta streaming (`DSDELTA1`), incremental group commit + timed sync, incremental compaction, virtual shard planning and bounded page-cache reference; C `shardvfs` extension not built |
| H12 | OpenClaw doctor paths | **partially verified (real binary)** | OpenClaw 2026.10.9: `doctor --json` (36 checks, 3 advisory warnings), `doctor --session-sqlite inspect` (421 MB agent DB `integrityCheck=ok`), Gateway WS `health`/`sessions.list`/`chat.history` and cold restart all passed on local XFS and NFSv4.2 PVC (§18); netvfs shim integration with the real Gateway remains blocked by concurrent multi-handle opens |
| H13 | multi-client failure modes | real NFS two-client | DELETE I/O errors; WAL second client fails; EXCLUSIVE blocks; SSHFS refusal from OpenClaw |
| H14 | NFS mount options | partial real NFS | 4.1≈4.2, `noac` slow; `nolock` untested/rejected |

## 11. OpenClaw-style end-to-end workload (container-loopback reference)

`drivers/ts-sqlite/bench/openclaw-e2e.ts` (real NFSv4.2 loopback, three sequential runs, sources `drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`): shared state DB + 4 per-agent DBs, 800 sessions × 20 messages; timed startup (open 5 DBs + `quick_check`), history read (recent sessions + last 50 messages × 100), 120 turns (4 state + 2 agent statements each, 8 concurrent async), and 15 history deletes (5 sessions + messages per transaction). Archived loopback result labels call the direct-NFS full-stack scenario “Ported 1+1+1 on NFS”; in the current terminology `1+1+1` is reserved for the cumulative all-layer stack in §12. The local-hot shape adds a separate snapshot sidecar that snapshots all 5 DBs to NFS every 250 ms.

“Stock OpenClaw NFS baseline” means OpenClaw's default network-filesystem policy: `journal_mode=DELETE`, `synchronous=FULL`, synchronous `DatabaseSync`, with no driver group commit and no `netvfs.so` loaded. It is the control for this same single-connection sync E2E workload; the single-connection NFS benchmark (`benchmarks/results/nfs_single.json`) separately reports native sqlite3 single-connection autocommit `txn/s`.

| Scenario | Startup ms | History read p50 ms | Turns/s (p50 ms) | Delete txn mean ms |
|---|---|---|---|---|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` (no group commit/extension) | 6.1–8.7 | 0.089–0.159 | 13.6–14.8 (66–70) | 13.0–14.6 |
| Ported NFS: PERSIST+FULL sync | 22.5–26.9 | 2.277–2.413 | 18.5–20.4 (47–52) | 11.0–13.2 |
| Ported NFS: PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache` sync | 6.6–9.4 | 0.061–0.110 | 32.0–36.2 (26–29) | 8.1–10.8 |
| Ported NFS: PERSIST+FULL + TS driver group commit | 21.9–26.7 | 2.422–2.542 | 168.8–175.9 (44–45) | 13.7–16.5 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 21.2–22.6 | 0.064–0.116 | 222.0–258.2 (29–32) | 9.2–12.0 |
| Ported direct-NFS full stack: PERSIST+FULL + group commit + EXCLUSIVE + netvfs `journal_cache` | 6.5–7.1 | 0.060–0.063 | **245.0–261.6** (30–32) | 10.2–14.4 |
| Local hot WAL+NORMAL + snapshot sidecar to NFS | 6.2–6.7 | 0.065–0.070 | **1,817.8–1,975.5** (0.09) | 0.24–0.25 |
| Local WAL reference (RWO) | 6.2–7.1 | 0.065–0.079 | 2,284.3–2,776.8 (0.08–0.09) | 0.24–0.36 |

- Root cause of the PERSIST read penalty: PERSIST retains a zeroed `-journal`, so SQLite opens and reads its header to check for a hot journal on each read transaction/connection open. Probe: read p50 DELETE 0.010 ms vs PERSIST 1.037 ms; unlinking the journal on the same connection dropped 1.025 → 0.010 ms; open + `quick_check` averaged 0.27 vs 2.7 ms per DB.
- Fixes in the ported stack: `lockingMode: "EXCLUSIVE"` (adapter pragma; holds the lock across transactions) cuts sync turns to 32.0–36.2 and group turns to 222.0–258.2 and read p50 to 0.06–0.12 ms, but startup still probes each DB once (21–23 ms). `netvfs journal_cache=1` caches observed cold journal headers and skips `xAccess` probes (counters: 10 skips sync, 20 skips group per run), restoring startup to 6.5–9.4 ms and read p50 to 0.06 ms. The direct-NFS full stack matches or beats stock on every phase (turns 245.0–261.6/s, ≈17–19× stock in this container loopback; the cross-node k3s PVC in §12 is different: driver group commit reaches a 465.2 median, group commit + `EXCLUSIVE` 687.1 (~8.6×), and the direct-NFS full stack 603.5 (~7.5×); the cumulative local-hot 1+1+1 stack reaches 2,518.2 (~31×)) while retaining NFS FULL durability in the direct-NFS path.
- Both optimisations assume one writer and one connection per DB; a fresh process still performs one real hot-journal probe per DB before caching. No hot journal was masked in a child-process `kill -9` test (hot journal rolled back, `integrity_check=ok`).
- Snapshot sidecar (all 5 DBs, three runs): 88.9–113.1 ms mean / 90.7–133.9 ms max per cycle; latest snapshot `integrity_check=ok`. With a 250 ms interval the multi-DB pod-loss RPO bound is roughly 250 ms + one cycle (~340–400 ms). This is workload emulation of the access pattern, not the OpenClaw binary.

## 12. Cross-node k3s NFS PVC validation (Ubuntu server + CentOS worker)

A second validation ran the same `openclaw-e2e.ts` workload across two k3s nodes: k3s v1.30.5 server on Ubuntu 24.04 (`10.254.254.105`) and CentOS Stream 9 worker `k3s-103` (`10.254.254.103`). The NFS server was a privileged host-network container on the Ubuntu node (`itsthenetwork/nfs-server-alpine`, export `/shared`, `fsid=0`, `sync`, `no_root_squash`); a static PV/PVC mounted NFSv4.2 (`10.254.254.105:/`, `vers=4.2,hard,timeo=600,retrans=2`) into a pod pinned to the CentOS worker. The pod's `/proc/mounts` confirmed `nfs4 ... clientaddr=10.254.254.103 ... addr=10.254.254.105`. Node 24.14.0, SQLite 3.51.2, 800 sessions × 20 messages; **8 sequential runs** (`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`). All scenarios ended with `integrity_check=ok` and 725 sessions / 14,590 messages. Throughput varied across runs (host/network jitter), so the table reports min–max and median across the 8 runs; multipliers use the baseline median (80.3 turns/s) from this set. `1+1+1` denotes the cumulative all-layer stack: local-hot `WAL+NORMAL` + driver group commit (`windowMs=0`) + `netvfs.so` + 250 ms snapshot sidecar (all compatible optimisations; `EXCLUSIVE` is omitted because it blocks the snapshot reader).

| Scenario | Startup ms | History read p50 ms | Turns/s (min–max; median) | vs baseline (median) | Delete txn mean ms |
|---|---|---|---|---|---|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` (no group commit/extension) | 5.8–8.8 | 0.091–0.164 | 34.3–114.6; 80.3 | 1× | 2.2–7.3 |
| Ported NFS: PERSIST+FULL sync | 7.3–20.7 | 0.161–0.270 | 42.5–77.2; 51.1 | ~0.64× | 2.1–3.3 |
| Ported NFS: PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache` sync | 6.3–10.2 | 0.061–0.097 | 87.7–130.2; 102.2 | ~1.3× | 1.4–5.9 |
| Ported NFS: PERSIST+FULL + TS driver group commit | 7.4–15.1 | 0.160–0.230 | 161.9–688.5; 465.2 | ~5.8× | 4.3–14.3 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 6.4–10.1 | 0.061–0.116 | 425.7–1090.6; 687.1 | ~8.6× | 3.7–6.7 |
| Ported direct-NFS full stack: PERSIST+FULL + group commit + EXCLUSIVE + netvfs `journal_cache` | 6.5–10.7 | 0.059–0.110 | 425.3–1000.5; 603.5 | ~7.5× | 3.8–6.4 |
| Local hot WAL+NORMAL + 250 ms snapshot sidecar to NFS (sync driver) | 6.1–8.9 | 0.067–0.078 | 1,706.8–2,357.6; 2,102.2 | ~26× | 0.2–0.4 |
| **Ported 1+1+1 all-layer: local hot WAL+NORMAL + group commit (`windowMs=0`) + netvfs extension + 250 ms snapshot sidecar** | **6.8–7.2** | **0.067–0.071** | **2,332.2–2,765.9; 2,518.2** | **~31×** | **1.4–1.6** |
| Local WAL reference (RWO) | 6.3–7.8 | 0.069–0.083 | 1,496.3–3,525.9; 3,418.6 | ~43× | 0.2–0.3 |

- Run-to-run variance is large on this path. The stock baseline itself spanned 34.3–114.6 turns/s (median 80.3), so median-based multipliers are approximate. Group commit + `EXCLUSIVE` reached a 687.1 turns/s median (425.7–1090.6); the direct-NFS full stack reached 603.5 (425.3–1000.5), so `journal_cache` gave no stable incremental throughput once group commit was enabled in this environment.
- Synchronous `PERSIST+FULL` read p50 was 0.161–0.270 ms (stock 0.091–0.164 ms) with startup 7.3–20.7 ms. Adding `EXCLUSIVE` + `journal_cache` restored read p50 to 0.061–0.097 ms and raised the median to 102.2 turns/s (~1.3×); PERSIST alone did not help throughput.
- Driver group commit was the main direct-NFS gain: median 465.2 turns/s (~5.8× stock); group commit + `EXCLUSIVE` median 687.1 (~8.6×). The container-loopback direct-NFS full-stack result (245–261.6 turns/s vs stock 13.6–14.8, ≈17–19×) does not transfer as a universal multiplier.
- Local-hot + snapshot reached 1,706.8–2,357.6 turns/s (median 2,102.2, ~26× stock median). Snapshot sidecar 5-DB cycle: 33.6–119.2 ms mean / 36.0–120.4 ms max (medians 49.0 / 51.5 ms). Pod-loss RPO ≈ 250 ms + one cycle: median bound ~300 ms, worst observed bound ~370 ms.
- The cumulative `1+1+1` stack (local-hot + group commit `windowMs=0` + `netvfs.so` + snapshot) reached 2,332.2–2,765.9 turns/s (median 2,518.2, ~31× stock median; ~1.2× over local-hot alone). Snapshot sidecar cycle: 34.6–76.6 ms mean / 36.7–120.2 ms max (medians 50.8 / 54.7 ms); pod-loss RPO median bound ~305 ms, worst observed bound ~370 ms. With the default 2 ms group-commit window the same local stack was slower (~1,585 turns/s median in a separate 8-run set), so local storage uses `windowMs=0`. `EXCLUSIVE` is not compatible with the snapshot sidecar reader, and `journal_cache` is inert under WAL.
- Local WAL without snapshot (RWO reference) was 1,496.3–3,525.9 turns/s (median 3,418.6, ~43×), but has no PVC snapshot.
- Equivalent single-connection Node `DatabaseSync` autocommit diagnostic on the same cross-node PVC (100 row commits, 3 runs, medians): DELETE+FULL 675 txn/s (p50 1.42 ms), PERSIST+FULL 856 (1.15 ms), PERSIST+FULL+EXCLUSIVE 1,728 (0.57 ms), PERSIST+NORMAL+EXCLUSIVE 2,168 (0.45 ms). Absolute numbers remain environment-specific.
- These numbers are still not directly comparable with the WSL design document (`openclaw-sqlite-hot-nfs-s3-io-optimization-design.md`), which uses a tmpfs NFS export over veth and reports single-row/mixed-ops `tps` for `nfs_direct_*` (its hotstore numbers come from a local-hot + async WAL architecture). This repository implements direct-NFS optimizations and a local-hot snapshot prototype; §14 adds an incremental delta-stream runtime in the TS driver (local-filesystem validated; this run does not cover NFS).

## 13. Future validation items

- **LSM / log-structured session storage**: candidate follow-up (not implemented or measured). Hypothesis: append-heavy session/message writes avoid per-turn B-tree page updates and rollback journal churn via memtable + WAL + background compaction; this may raise raw session-write throughput. Must validate: compaction write amplification and fsync bursts on NFS, p50/p99 commit vs SQLite PERSIST/group commit, startup/recovery time, recent-session/history range scans (secondary index), delete/tombstone space reclamation, snapshot/backup consistency, and NFS single-writer/locking behavior. Benchmark with the same `openclaw-e2e.ts` phases (startup, history read, turns, deletes) against SQLite PERSIST/group commit and local-hot snapshot.
- **Real OpenClaw binary end-to-end**: §18 now covers `openclaw doctor`, `--session-sqlite inspect`, Gateway WS `health`/`sessions.list`/`chat.history` and cold-restart persistence on both local XFS and NFSv4.2 PVC (H12); sustained concurrent turn load, a snapshot restore drill, and real-gateway netvfs shim multi-handle integration remain open.
- **Route OpenClaw write call sites through the TS group-commit driver**: patch the actual Kysely/sqlite wrapper, verify transaction semantics, and re-run the E2E harness.
- **Power-loss / NFS server restart / cross-host network** (dm-flakey, server reboot, network partition), RWO block devices (Ceph RBD/Longhorn) latency and `group=1` behavior.
- **DeltaStream C extension pushdown / large-DB cold load**: compile and test `shardvfs` (on-demand page VFS with bounded cache, hot/cold admission, startup prefetch) and the extension-side WAL capture path so stock SQLite drivers need no custom wrapper; validate background hydration, zstd cold-shard compression, block-level sharding, and RPO/crash-tail replay on a real NFS PVC (§14, `deltastream.md` §4/§6).
- **Read-side journal overhead**: root cause confirmed and mitigated in the ported stack (`lockingMode: "EXCLUSIVE"` + `netvfs journal_cache=1`; see §11). Remaining: first hot-journal probe per DB after a process restart still requires one real NFS probe (cache is in-process); validate the optimisation against the real OpenClaw call sites and other NFS server/client implementations.

## 14. DeltaStream incremental group commit + timed delta sync (implemented and measured)

`drivers/ts-sqlite/src/deltastream/` replaces the periodic full snapshot with local WAL page capture → coalesced page delta (`DSDELTA1`) → immutable manifest/LATEST on the shared dir, plus stats-table-driven virtual sharding/prefetch and incremental compaction. Full design, pushdown-to-extension plan and community options are in [`deltastream.md`](deltastream.md); raw JSON is `drivers/ts-sqlite/bench/results/deltastream-bench.json` (2026-12-22, Node v24.22.2, SQLite 3.53.4, Windows local disk; byte counts are filesystem-independent, latency is local-FS only).

Workload: OpenClaw-shaped `sessions` + `messages` (240 sessions, 1400 rows × 2.6 KB text, 2 secondary indexes; baseline DB 6,070,272 B); 5 sync windows × 3 group-commit waves × 8 concurrent turn transactions (15 commits, 120 turn writes). The old shape publishes one full `VACUUM INTO` snapshot per window.

| Optimization | Before | After | Gain |
|---|---:|---:|---:|
| Durable bytes written (workload) | 29,986,816 B (full snapshots) | **468,865 B** (5 deltas + 5 manifests) | **63.96× fewer bytes** |
| Write amplification vs logical workload bytes (194,396 B) | 154.26× | **2.41×** | 64.0× lower |
| Coalescing: per-commit uploads vs group commit + timed window (12 tx) | 12 uploads / 443,286 B | **3 uploads / 145,231 B** | **4× fewer uploads; 3.05× fewer bytes** |
| Page coalescing within delta windows | 71 WAL frames → 71 pages | 43 frames → **27 pages** | **1.59×** (1.94× in the 5-round workload) |
| Metadata atomic rewrites (5 windows) | 5 snapshot publishes | 15 (delta + manifest + LATEST each) | **3× more metadata ops** (tradeoff) |
| Incremental compaction (after workload) | full DB 6.07 MB rewrite | 9 / 47 shards, 1,089,860 B | 5.6× less than full rewrite |
| Restore bytes after compaction | 6,310,040 B (base + 410 KB chain) | 6,071,964 B | 238 KB less; 240.5→133.3 ms local |
| Cold-load reference (201 page accesses) | full restore 6,070,272 B | on-demand 430–856 KB with 64 KB–1 MB cache | 7–14× fewer remote bytes |
| Prefetch hit rate at 1 MB cache | 47.8% (no prefetch) | **76.6%** (2 hot shards, 256 KB) | +28.8 pp; bytes +5.7% due to unused prefetched pages |
| Adaptive policy under low pressure | fixed 2 ms / 64 / 100 ms | 6.104 ms / 195 / 305 ms over 5 windows | bytes 470,144 vs 468,865 (+0.27%, no regression) |
| Cold compression (synthetic text) | raw | zstd shard 10.62×, per-page 5.02× (0.032 ms/page decompress) | optional cold-tier strategy only |

- Key caveats: full restore from 47 verified shard files was slower than copying one snapshot file on this host (240.5 vs 128.8 ms); avoid full restore for large DBs and use sharded on-demand reads/background hydration. The cold-cache experiment is a TS page-level reference (not the compiled C VFS); compression ratios use repetitive synthetic text and are upper bounds. C `shardvfs` + extension-side write capture, background hydration, cold compression and block-level sharding are design options for later validation, including the “stock driver + loadable extension” pushdown path in `deltastream.md` §6.
- Tests: `node --test drivers/ts-sqlite/test/deltastream.test.ts` covers codecs, WAL parsing/torn tails/oversized transactions, full restore, group commit/coalescing, checkpoint, compaction reuse, lease fencing/GC/corruption, virtual shard plan, reference page cache, policy coupling and local-storage backpressure. `node bench/deltastream-bench.ts` reproduces the numbers above.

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

Harness: new scenario `ported_snapshot_apply_sync` in `bench/openclaw-e2e.ts` (sync `DatabaseSync` call sites; 5 DBs; 800 sessions × 20 messages; 120 turns of 4 state + 2 agent statements; 100 history reads; 15 deletes). Local hot DBs live in `/hot`, durable dirs in `/pvc`; after seeding the local hot directory is removed so startup measures a true cold restore from NFS. Raw: `drivers/ts-sqlite/bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`; same k3s cross-node NFSv4.2 environment as §15, Node 24.24.0 / SQLite 3.54.1, one sequential run of the 7 scenarios that do not require `netvfs.so` (single run; §12 medians across 8 runs still apply to the older scenarios).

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

Limitations of the sync facade: `ported_snapshot_apply_sync` is a single run; the timer applies patches synchronously on the main thread (~6 ms per apply here), so a turn loop that never yields to the event loop defers patches until `flush()`/`close()`; OpenClaw's async agent turns provide natural gaps; patch publication was later moved to the publisher worker (§20.2). Startup includes 5 runtime-ops schema initialisations, and `quick_check` runs synchronously inside the constructor. No power-loss injection was performed.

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

## 18. Real OpenClaw binary end-to-end validation: Gateway WebSocket, session list, and chat history

§11 and §15–§16 use OpenClaw-shaped synthetic workloads. This round ran the real OpenClaw `2026.10.9 (8b18b55)` binary (Node `v24.22.2`, SQLite `3.53.4`) directly in the k3s lab pod `openclaw-quarantine-lab` to validate the Gateway WebSocket request path, `sessions.list` / `chat.history`, and cold-restart persistence. The same state ran on pod-local XFS (`/hot/oc-stock-state`) and on an NFSv4.2 PVC (`/pvc/oc-stock-nfs-state`; `/proc/mounts`: `10.254.254.105:/ /pvc nfs4 rw,relatime,vers=4.2,rsize=1048576,wsize=1048576,hard,proto=tcp,timeo=600,retrans=2,clientaddr=10.254.254.103,local_lock=none,addr=10.254.254.105`). The agent DB `openclaw-agent.sqlite` is 421,224,448 B; the state DB is about 3.1–3.4 MB.

Method: start `openclaw gateway run --allow-unconfigured` with `HOME=/hot/ws-lab/home OPENCLAW_STATE_DIR=<state>` (`gateway.auth.mode=token`; ports 18789 for local and 18790 for NFS), then call Gateway methods with `openclaw gateway call <method> --url ws://127.0.0.1:<port> --token <token> --json`. The subcommand's `--url` is the Gateway WebSocket URL; Gateway logs record `[ws] ⇄ res ✓ health` / `chat.history` responses. Raw responses are on the pod under `/hot/oc-stock-*.json` and `/hot/oc-stock-nfs-*.json`, with a compact archive at `examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`; the reusable probe is `examples/openclaw-migration/tools/openclaw_gateway_ws_probe.mjs`.

| Run (state location / cold restart) | `health` | Plugins loaded/errors | `sessions.list` | `chat.history` |
|---|---|---|---|---|
| Local XFS, initial start | `ok=true`, 97 ms | 18 / 0 | `count=1`, `totalCount=1`, `hasMore=false`; `key=agent:main:main`, `displayName=Hi`, `sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d` | `totalMessages=1`, `hasMore=false`; `role=user`, `content="hi"`, `timestamp=1798010074001`, same `sessionId` |
| Local XFS, stop then cold restart | `ok=true`, 1,690 ms | 18 / 0 | Identical to initial | Identical to initial |
| NFSv4.2 PVC, initial start | `ok=true`, 96 ms | 18 / 0 | Identical to initial (`path=/pvc/oc-stock-nfs-state/agents/main/agent/openclaw-agent.sqlite`) | Identical to initial |
| NFSv4.2 PVC, stop then cold restart | `ok=true`, 110 ms | 18 / 0 | Identical to initial | Identical to initial |

Conclusion: the real OpenClaw binary starts its Gateway and serves WebSocket `health`, `sessions.list`, and `chat.history` on both local XFS and the cross-node NFSv4.2 PVC. The same session `agent:main:main`, `sessionId`, and message "hi" survive stopping and restarting the Gateway, validating the restart persistence path with the real binary.

On 2026-12-24T02:19Z the reusable WS probe was re-run against the NFS Gateway (`ws://127.0.0.1:18790`, state `/pvc/oc-stock-nfs-state`, Gateway pid 10371): `health.ok=true` with 18 plugins / 0 errors, `sessions.list` returned `key=agent:main:main`, `displayName=Hi`, `sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d`, and `chat.history` returned `role=user`, `content="hi"`, same session. The redacted probe summary plus doctor, session-inspect and stability evidence are archived in `examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`; `openclaw doctor` reports three advisory warnings (loopback-only bind, plaintext config fields, stale Control UI assets) and zero errors.

### 18.1 OpenClaw doctor and session SQLite inspection

`openclaw doctor --json` returned `checksRun=36`, `checksSkipped=30`, `ok=false` on both local and NFS state, with only three advisory warnings: `core/doctor/node-hosting-preconditions` (Gateway bound to loopback only), `core/doctor/security` (`openclaw.json` contains plaintext fields), and `core/doctor/ui-protocol-freshness` (Control UI assets differ from the current Gateway build). There were no database errors. `openclaw doctor --session-sqlite inspect --session-sqlite-all-agents --json` returned `integrityCheck=ok`, `dbSizeBytes=421224448`, `sqliteEntries=1`, `issues=[]`, and the matching `sessionId` (events=2) on both state locations. This fills in the real-binary path for H12 (the advisory warnings reflect lab configuration, not SQLite failures).

### 18.2 NFS migration caveat: do not raw-copy WAL-mode DBs onto NFS

The first NFS attempt copied the local state directory as-is and failed to start: `Startup failed: required secrets are unavailable. Error: database is locked` (stability bundle `/pvc/oc-stock-nfs-state/logs/stability/openclaw-stability-2026-12-24T01-34-07-408Z-9617-gateway.startup_failed.json`). The state and agent DBs still had `journal_mode=wal` from local execution (with `-shm`/`-wal` sidecars copied). After running `PRAGMA journal_mode=DELETE` on both DBs and removing the stale `-shm`, the real Gateway started on the NFSv4.2 PVC and passed the WS/restart checks above (the DBs then stayed in rollback mode and the directory had no `-shm`/`-wal`). Operational implication: stop the writer before migrating to NFS and build target DBs with the SQLite Online Backup API, `VACUUM INTO`, or `sqlite3_rsync`, or explicitly switch to `DELETE` offline and remove sidecars; do not just copy files.

### 18.3 Gap to netvfs SnapshotApply driver integration (not passed)

This round also tried a Node preload intercepting `node:sqlite` and routing OpenClaw's state/agent DBs (state `/hot/oc-netvfs-local/state/state/openclaw.sqlite` → durable `/pvc/oc-netvfs-durable-2/state`) to `openOpenClawSnapshotApplyDatabaseSync`, so the real Gateway would use SnapshotApply directly. Both attempts failed:

- With default `verifyRestore`: the second open's `quick_check` failed with `snapshot restore quick_check failed: *** in database main *** tree 46 page 46 / tree 48 page 48 / tree 49 page 49: unable to get the page. error code=522` (SQLITE_IOERR_READ); stability bundle `/hot/oc-netvfs-local/state/logs/stability/openclaw-stability-2026-12-24T01-17-59-439Z-7433-gateway.startup_failed.json`.
- With `verifyRestore` disabled: the Gateway still failed with `[state/db] Shared-state WAL maintenance failed error="disk I/O error"` and `SqliteIntegrityError: SQLite integrity_check failed for /hot/oc-netvfs-local/state/state/openclaw.sqlite: disk I/O error`; stability bundle `...-01-20-56-251Z-7693-gateway.startup_failed.json`.

Logs show the root cause: the real OpenClaw opens the same state DB from multiple worker threads/child processes at the same time (`sqlite-store.worker.js`, `sqlite-readonly-location.worker.js`, `openclaw-state-ownership.worker.js`, `gateway-state-owner-heartbeat.worker.js`, etc.) and keeps native read-only `DatabaseSync` connections. The preload's `shared` registry is per-thread (`globalThis` is isolated between threads) and wraps only read-write opens. Each read-write open may perform a full restore (overwrite the local DB and unlink `-wal`/`-shm`) while live read/write handles exist; the clean-close marker also requires an empty `-wal`, which read-only connections can prevent, so the next open repeatedly restores. Fixing this requires process/pod-wide single-writer and handle reuse (all read-write/read-only handles share one owner; restore runs serially when no other handle exists; the marker tolerates readers holding a non-empty WAL), the P0 item in [`extension-capabilities.md`](extension-capabilities.md) §3, with pod deployment preconditions and integration schema in [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md). Until that exists, embedded real OpenClaw SnapshotApply integration is not counted as verified. The OpenClaw-shaped harness results in §15–§16 remain valid but are a different validation layer from this real-binary baseline.

Follow-up (v0.2.5): this embedded shape A limitation remains. The unmodified Gateway is instead supported through deployment shape B, the separate native Rust publisher sidecar (`sidecar/`), which keeps stock SQLite handles on the local hot DB and passed the real OpenClaw 2026.10.9 k3s end-to-end in §22.2–§22.3 (agent DB, WS probe, clean-close WAL unlink, restore). A process/pod-wide handle broker for embedded shape A is still unimplemented.

## 19. Incremental sync stability scenarios and lease heartbeat under main-thread starvation (2026-12-24)

### 19.1 Seven-scenario stability harness

`drivers/ts-sqlite/bench/incremental-sync-stability.ts` exercises both incremental implementations (`SnapshotApplySyncDatabase` and `DeltaStreamDatabase`) with seven business scenarios: `session_chat_lifecycle` (create/update sessions, history reads, deletes), `burst_turns` (200 rapid turns with interleaved reads), `large_payload_messages` (24 × 48 KiB messages), `long_import_transaction` (one transaction importing 150 sessions / 1,200 messages, then 30 follow-up turns), `burst_idle_resume` (writes, flush, idle past the stall threshold, resume), `read_heavy_dashboard` (300 mixed history/aggregate reads with periodic writes), and `durable_fault_stall_recovery` (replace the durable publish target with a regular file, observe the stall callback and `ERR_SYNC_STALE` write rejection, restore the target, recover via `flush()` and resume writes). Each run uses fresh local and durable directories with `syncStallTimeoutMs=1000`, closes, reopens from durable in a new local path, and compares row counts, a SHA-256 digest over `sessions`/`messages`/`meta`, and `PRAGMA integrity_check`.

| Environment | Harness | Runs passed | Non-fault stalls / callbacks | Fault scenario | Restored digest + integrity |
|---|---|---|---|---|---|
| Local Windows (Node 24.14.0) | `bench/results/incremental-stability-local.json` | 14 / 14 | 0 / 0 | 1 stall + 1 callback per kind; blocked write `ERR_SYNC_STALE`; recovered after `flush()` | match / `ok` |
| k3s pod `/hot` (local XFS) | `bench/results/incremental-stability-k3s-hot.json` | 14 / 14 | 0 / 0 | same | match / `ok` |
| k3s pod `/pvc` (NFSv4.2 PVC) | `bench/results/incremental-stability-k3s-pvc.json` | 14 / 14 | 0 / 0 | same | match / `ok` |

Non-fault scenarios stayed healthy with zero watchdog events and max observed pending time of 577 ms local, 33 ms on `/hot`, and 151 ms on `/pvc` (all below the 1 s threshold). In the fault scenario the watchdog fired at ~1 s (`maxObservedPendingMs` 990–1,114 ms), the blocked transaction failed with `ERR_SYNC_STALE` without changing local rows, and the post-restore `flush()` cleared the stall so subsequent writes and reopen comparisons passed. Wall times (k3s `/hot` 214–1,784 ms per scenario, `/pvc` 194–1,994 ms) include policy windows and are not throughput comparisons. The harness initially expected 1,230 messages for `long_import_transaction`; both implementations produced the correct 1,290 and the expected count was fixed before the recorded runs.

### 19.2 Lease renewal moved off the main thread (heartbeat worker)

Internal validation found that under a busy synchronous Gateway workload, the main-thread lease renewal tick could be starved past `leaseTtlMs`, expiring a healthy writer's lease and fencing it out. All three incremental classes now start `LeaseHeartbeat` (`src/deltastream/lease-heartbeat.ts` + `lease-heartbeat-worker.ts`) after `acquireLease()`. The worker renews `owner.json` every `max(100, ttl/3)` ms on its own thread; a `SharedArrayBuffer` carries `STOP`/`DONE`/`LOST`/`LOST_REASON`. Write entry points check `fenced` and `Atomics.load(LOST)` synchronously without relying on the event loop, then renew inline if needed; a genuine loss rejects the next write with `ERR_FENCED` and its reason before touching the local DB. `close()` keeps the heartbeat alive through the final flush/publish, stops it in `finally`, and releases `owner.json` only after the worker confirms exit, preventing a late renewal from resurrecting the lease.

`test/lease-heartbeat.test.ts` (6 / 6) covers all three classes by blocking the main thread with `Atomics.wait` for 2.8 s against a 2 s TTL (the worker keeps the lease alive and a contender fails `ERR_LEASE_HELD`), by stealing `owner.json`, blocking 1.5 s, and asserting the immediate next write fails `ERR_FENCED` with reason `owner_changed` and no local change before any event-loop turn, and by verifying close releases only its own lease and never resurrects `owner.json` afterwards. The driver suite at that point had 66 tests: 62 pass, 4 skipped (tests requiring the netvfs/shardvfs `.so`), 0 fail; `npm run typecheck` clean; see §20.2 for the latest full run after adding the publisher worker.

Limitation: an uninterruptible NFS syscall can stall both the main thread and the worker, so the lease still expires and fencing rejects writes; pair this with a process/pod-level health check and restart. The heartbeat adds one small `owner.json` atomic write + fsync every `ttl/3` (10 s default TTL); patch-apply publication in `SnapshotApplySyncDatabase` was still on the main-thread timer at that point and moved to the worker in §20.2.

## 20. C extension P0 capabilities and incremental publisher worker (2026-12-24)

### 20.1 Page checksums, fault injection and histograms (C extension)

`src/netvfs.c` absorbs the P0 items from official `cksumvfs` / `vfsstat` / `test_vfs`:

- **Latency histograms**: with `timing=1`, nine op classes (read/write/sync/truncate/lock/unlock/open/delete/access) record nanosecond histograms with 32 fixed buckets (min/p50/p99/max/count/sum, fixed storage, no dynamic allocation); `netvfs_hist()` returns JSON and `netvfs_reset()` clears it; `netvfs_stats()` exposes `timing`/`page_checksum` under `cfg` and a `fault` object.
- **Fault injection**: `netvfs_fault(op, after, kind[, count[, path_suffix]])` skips `after` matching ops (optionally filtered by path suffix) and injects `count` failures of kind `eio`/`enospc`/`short_read`/`short_write`/`torn_write`; `netvfs_fault('status')`/`('off')` query and disarm it, with injection counts reported in `netvfs_stats().fault` and `cnt`.
- **Page checksums**: `netvfs_reserve_bytes([schema])` sets the reserve to 8 via `sqlite3_file_control(... SQLITE_FCNTL_RESERVE_BYTES ...)` (SQLite 3.45.1 has no `PRAGMA reserve_bytes`); only when DB header byte20==8, full-page writes store CRC32C + `NFCK` in the page tail (runtime-dispatched SSE4.2 on x86_64 with a slice-by-8 fallback, see §21.1), and with `page_checksum=1` a full-page read mismatch returns `SQLITE_IOERR_DATA` (`page_checksum=0` permits forensic reads); non-checksum databases are counted under `page_checks_skipped`.

Measurements (Ubuntu 24.04, SQLite 3.45.1, `/tmp/nvbuild`): `make test-vfs-features` passes 9/9, covering histograms, config, all five fault kinds, rollback and WAL page checksums, and single-byte corruption detection; `make test-smoke` OK, `make test-classic` 11/11 pass, and `make test` now includes `test-vfs-features`. The repo's prebuilt `netvfs.so` was refreshed from the same build (the §21 optimized build's sha256 is in the header). Limits: CRC32C now uses runtime-dispatched SSE4.2 on x86_64 with a slice-by-8 fallback (no xxh3); checksums cover only full-page writes on databases that explicitly set reserve bytes; fault injection and config are process-global and intended for validation only.

### 20.2 Incremental publisher worker (sync and async SnapshotApply)

Previously `SnapshotApplySyncDatabase` captured WAL frames and applied patches from its main-thread timer, and the async `SnapshotApplyDatabase` also captured/applied patches from a main-thread tick. When the main thread was blocked in synchronous code, publication was deferred to `flush()`/`close()`, widening the unsynced window and watchdog/lease exposure. Both now share `PublisherWorkerHost` (`src/deltastream/snapshot-publisher-host.ts`), whose `snapshot-publisher-worker.ts` worker thread performs WAL frame capture, page coalescing, atomic patch-journal writes, page application to `snapshot.db`, `state.json` advancement, patch pruning and usage accounting. It synchronizes with the main thread through a `SharedArrayBuffer` control block and `Atomics` (command/ACK, `FLUSH`/`PAUSE`/`RESUME`/`STOP`, write generation `SP_WRITE_GEN`/`SP_SYNCED_GEN`, fenced/error text, `NEED_CHECKPOINT`/`BACKPRESSURED`) without relying on the event loop; telemetry is drained over a `MessageChannel` into metrics/runtime-ops. The main thread syncs shared state at write entry, `flush()`, `checkpointLocal()`, `getState()`/`stats()` and related accessors; lease fencing is checked both inside the worker (`verifyFence`) and at write entry (`assertLeaseForWrite()`). `checkpointLocal()` flushes, `PAUSE`s the worker, runs `PRAGMA wal_checkpoint(TRUNCATE)`, then `RESUME`s it. `DeltaStreamDatabase` delta uploads still depend on main-thread metrics/manifest and were not migrated in this round.

`test/snapshot-publisher-worker.test.ts` (6/6) covers both facades: with the main thread blocked in `Atomics.wait`, durable `seq` still advances, patch pages are applied to `snapshot.db`, counters merge, and rows match after a close/reopen; the watchdog stays healthy during the block (pending cleared, 0 stalls); after `owner.json` is stolen, `flush()` throws `ERR_FENCED` (`owner_changed`), subsequent writes are rejected, and durable `state.json` does not advance. The local seven-scenario stability harness was re-run with the worker publisher: 14/14 pass (`bench/results/incremental-stability-local.json`); its fault-target restore now tolerates the background worker recreating the patches directory during recovery on Windows (transient EPERM/EISDIR). Full driver suite: 72 tests, 68 pass, 4 skipped (3 requiring `netvfs.so`, 1 requiring `shardvfs.so`), 0 fail; `npm run typecheck` clean. Limit: the publisher worker cannot preempt an NFS syscall that hangs inside the worker (the lease still expires and fences); async local commits remain on the main thread, so blocking it only allows the worker to publish WAL frames that were already committed.

## 21. Driver and extension hot-path performance (2026-12-24)

A measured optimization pass over the extension (`src/netvfs.c`) and driver (`drivers/ts-sqlite/src/deltastream/`) hot paths. Raw results: `benchmarks/results/ext-perf-{before,after}.json` and `drivers/ts-sqlite/bench/results/metrics-overhead-{before,after}.json`.

### 21.1 C extension (`src/netvfs.c`)

- **CRC32C**: on x86_64 a `pthread_once` + `__builtin_cpu_supports("sse4.2")` runtime dispatch selects an `__attribute__((target("sse4.2")))` hardware `crc32q` implementation; other platforms or CPUs without SSE4.2 fall back to an 8×256 slice-by-8 table (previously a single table byte-wise loop). The standard vector `0xE3069283` and samples across 0–70,000 bytes match on both implementations.
- **`is_journal` cache**: `NetFile.is_journal` is cached from the file name at `nxOpen`; `nxRead`/`nxWrite`/`nxTruncate` no longer run `strstr`.
- **Lock-free write count**: `nf->writes` uses `__atomic_fetch_add(..., __ATOMIC_RELEASE)` with acquire loads in `run_group_batch`/`net_sync`, removing `g_mu` from the hot path.
- **Histogram bucketing**: `hist_record` computes the bucket with `63 - __builtin_clzll(ns)`.

Benchmark (remote Ubuntu 24.04, SQLite 3.45.1, `scripts/bench_extension_perf.py --rows 6000 --rounds 5`, WAL mode, ms, `t0` means `timing=0`):

| Mode | insert before → after | scan before → after | update before → after |
|---|---:|---:|---:|
| plain_t0 | 55.3 → 58.7 | 7.29 → 6.72 | 13.37 → 12.12 |
| checksum_t0 | 69.1 → 55.1 | 52.05 → 9.30 | 28.21 → 13.27 |

For `checksum_t0` relative to `plain_t0`, scan overhead dropped from +614% to +38%, insert from +25% to −6%, and update from +111% to +9%; `page_checks_written=1,210`, `page_checks_verified=3,612`, `mismatch=0` are identical before and after. The plain baseline has ±5–15% noise on the shared remote host, so read the checksum-vs-plain deltas rather than absolute numbers. `make netvfs.so` builds warning-free; `make test-vfs-features` 9/9, `make test-smoke` OK, `make test-classic` 11/11.

### 21.2 TS driver (`snapshot-apply-sync.ts` / `snapshot-publisher-host.ts` / `sync-watchdog.ts`)

- `snapshot-apply-sync.ts`: statement classification uses `classifySqlCached` with a bounded 256-entry Map; Proxy hot methods are resolved to closures once; `performance.now()` and `recordStatement` are skipped when metrics/runtime-ops are off; a `workerNeedCheckpoint` cache over the read-only control block and sync progress replaces calling `syncWorkerState()` on every write; `applyWorkerSync` loops over `PUBLISHER_COUNTER_KEYS` and calls `watchdog.noteSuccessIfNewer`.
- `snapshot-publisher-host.ts`: new `gate()` / `PublisherGateResult` reads the 4 control atomics plus `nums32` for `SP_SYNCED_GEN`/`SP_LAST_SYNC_OK_AT_MS`, reusing one result object with zero BigInt allocations; `sync()` creates deltas lazily; `cachedUsage` returns null when unchanged; exports `PUBLISHER_COUNTER_KEYS`/`EMPTY_COUNTER_DELTAS`.
- `snapshot-apply.ts` uses the same gate; `sync-watchdog.ts` adds `noteSuccessIfNewer`.

Benchmark (local Windows, Node 24.14.0, SQLite 3.51.2, `node bench/metrics-overhead.ts --ops 6000 --rounds 3`, `metrics: false`, µs/op):

| Operation | Before | After |
|---|---:|---:|
| autocommit write | 72.55 | 57.01 |
| in-transaction write | 9.057 | 2.408 |
| query | 10.761 | 6.054 |
| commit (per transaction phase) | 18.81 | 11.47 |

A temporary facade probe measured `txWrite` dropping from 10.2 to 5.4 µs/op (native driver ~2.1–2.5 µs/op, one `publisher.sync` ~1.0 µs). Local Windows timing is noisy (up to ±30% for the same configuration); the table uses 3-round medians, and the conclusion rests on removing per-statement string classification, per-write worker-state sync, and repeated timer reads from the metrics-off hot path. Verification: `npm run typecheck` clean; `node --test test/*.test.ts` 72 tests, 68 pass, 4 skipped (native `.so`), 0 fail; `bench/incremental-sync-stability.ts` 14/14 pass.

### 21.3 Deployment preconditions

The pod preconditions for embedding in an owner process (normally container PID 1), Kubernetes constraints, and the `state.json`/`owner.json`/`policy.json` and driver config schema are in [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md). Shape B (native Rust publisher sidecar), its CLI/control plane, resource declarations, and end-to-end results are in [`sidecar/README.md`](../sidecar/README.md), [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3, and §22 below.

## 22. Native Rust publisher sidecar: cross-language, Docker build, and real OpenClaw k3s end-to-end (2026-12-24)

### 22.1 Implementation, test matrix, MSRV, and container build

`sidecar/` implements deployment shape B ([`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3): a native Rust publisher (`netvfs-sidecar 0.1.0`, edition 2021, `rust-version = "1.71"`, `Cargo.lock` format v3, only `serde 1` + `serde_json 1`) with `seed`, `run`, `restore`, and `ctl` subcommands. It writes the same on-disk protocol as the TS driver: `.dsp` (`DSDELTA1` + IEEE CRC-32 trailer — distinct from the CRC32C page checksum in `netvfs.so`), `state.json`, `owner.json`/`leases/`, `policy.json`, atomic write + fsync + rename, and WAL capture mirroring TS `captureWalChanges` (pending across commits, commit-boundary limits, salt-change chain reset, 16,000,000-frame cap).

| Suite | Windows (rustc 1.94.0) | Ubuntu 24.04 (rustc 1.98.0) | Coverage |
|---|---:|---:|---|
| lib unit tests | 3 / 3 | 3 / 3 | CRC-32 vector, format/time helpers |
| `control_tcp` | 2 / 2 | 2 / 2 | TCP control lifecycle and error replies |
| `control_unix` | 0 (cfg unix) | 2 / 2 | Unix-socket lifecycle, unsupported `tcp:` prefix rejection |
| `ctl_cli` | 6 / 6 | 7 / 7 | `ctl` status/ping/gate/flush/error/unknown-command, `--require-gate`, drain option forwarding + unix roundtrip |
| `dynamic_agents` | 2 / 2 | 2 / 2 | multi-agent mode dynamic subagent DB discovery, missing-local DB auto-restore, nested codex-home-only DB |
| `gate` | 7 / 7 | 7 / 7 | zero DB/zero writes stay open, unread WAL past window and flush recovery, staged stall, multi-DB aggregation, stale WAL tail and reused frame slot, fence, ping/live lock isolation |
| `golden` | 7 / 7 | 7 / 7 | 17 WAL fixtures, delta/state/owner/policy fixtures generated by the TS implementation |
| `lease` | 7 / 7 | 8 / 8 | acquire/renew/takeover, epoch advance, dead-PID reclaim in same process domain, fence reasons |
| `publisher` | 14 / 14 | 14 / 14 | capture/flush, recovery, pruning, fencing, grow/truncate, pause/resume, recovery rejection of corrupt patch |
| `restore` | 2 / 2 | 2 / 2 | pending-patch replay + target replacement + `-wal`/`-shm` removal; size-mismatch rejection leaves target untouched |
| `shutdown` | 0 (cfg unix) | 5 / 5 | `ctl stop`/SIGTERM final drain + lease release, SIGTERM with post-signal drain timeout, `ctl drain` quiet/timeout |
| `wal_unlink` | 0 (cfg unix) | 2 / 2 | draining an unlinked WAL fd; publisher publishes the last commit written before clean SQLite close |
| **Total** | **50** | **61** | all pass, 0 failed |

- **MSRV**: `rustc 1.65.0` cannot build the dependency tree (`serde_json` → `zmij` requires 1.71); `Cargo.toml` sets `rust-version = "1.71"` and `Cargo.lock` was written as format v3 so older Cargo can parse it. The previous 51-test suite built the release binary with `cargo vendor` + a directory source override and passed under `rustc 1.71.0`; the new gate/dynamic_agents tests added this round were not rerun on MSRV 1.71.0.
- **Node 24 interop** (`node sidecar/test/node-interop.ts` after `cargo build`): `{"ok":true,"flow":"sidecar-node-interop","seq":5,"db_size":16384,"page_size":4096,"patch_files":["patch-00000005.dsp"],"lease_released":true,"checkpoints_verified":5}`.
- **WAL deletion on clean close**: on Unix the sidecar keeps the `-wal` file descriptor open between ticks. When SQLite checkpoints and unlinks `-wal` on the last connection's close, the follower detects the path disappearance and drains remaining committed frames from the unlinked inode (then drops the descriptor; a newly created WAL has a new salt and triggers a chain reset). A path replaced by a different inode (e.g. atomic rename in tests) is switched to immediately. `tests/wal_unlink.rs` covers both the follower and a publisher regression: the last commit appended before `-wal` is unlinked still becomes patch `seq=2`. The same path is exercised end-to-end in the k3s pod in §22.3.
- **Dockerfile**: `sidecar/Dockerfile` (build stage `rust:1.98-slim-bookworm` with `cargo build --release --locked`, runtime `debian:bookworm-slim`, `ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]`) built on Ubuntu with Docker 29.6.1; image size 115 MB; `docker run --rm netvfs-sidecar:0.1.0-test --version` printed `netvfs-sidecar 0.1.0`.

### 22.2 Real OpenClaw 2026.10.9 k3s end-to-end (shape B)

Pod `sqlite-dsvfs-lab/openclaw-quarantine-lab` (node `v24.22.2`, OpenClaw `2026.10.9 (8b18b55)`), fresh copies of `/hot/ws-lab/{state,home}` under `/hot/sidecar-e2e`, Gateway port 18791, agent DB `openclaw-agent.sqlite` 421,224,448 B. The sidecar release binary built on Ubuntu 24.04 (rustc 1.98.0) ran in the pod with `/hot` as the local hot volume and `/pvc/sidecar-e2e/agent-durable` on the NFSv4.2 PVC (`--ttl-ms 10000 --tick-interval-ms 20 --flush-interval-ms 100`, control `unix:/tmp/sidecar-e2e.sock`).

| Step | Command / method | Result |
|---|---|---|
| Seed | `netvfs-sidecar seed --snapshot <agent db> --durable-dir /pvc/sidecar-e2e/agent-durable --page-size 4096` | 421,224,448 B copied to `snapshot.db` in 1,599 ms; `state.json` `seq=0`; `policy.json` defaults |
| Start sidecar | `run` with lease token `oc-sidecar-e2e` | `ready` with `state.seq=0`; `owner.json` epoch 1, TTL 10,000 ms; `control_listening unix:/tmp/sidecar-e2e.sock` |
| Gateway start + WS probe | `openclaw gateway run --allow-unconfigured`; probe `health`/`sessions.list`/`chat.history` | Gateway listened ~19 s after start; probe `ok=true` (health 1,415.5 ms, 18 plugins / 0 errors); session `agent:main:main`, `sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d`; `totalMessages=1`, content `"hi"`; sidecar published `seq=1` (1 patch, 2 pages, 8,192 B) |
| Append via WS | `openclaw gateway call chat.send --params '{"sessionKey":"agent:main:main","message":"sidecar e2e follow-up","idempotencyKey":"sidecar-e2e-followup-1"}'` | `{"runId":"sidecar-e2e-followup-1","status":"started","messageSeq":2}`; no model provider credentials in the lab, so no assistant reply (user message persisted) |
| WS probe after append | same probe, `limit=10` | `totalMessages=2`: `[user "hi", user "sidecar e2e follow-up"]` (second message timestamp 1798089194448); sidecar `seq=8`, 8 patches written / 7 pruned (kept `patch-00000008.dsp`, 41,036 B), 88 pages applied, `snapshot_apply_bytes=360,448`, `db_size=421,228,544` |
| Stop sidecar | `ctl flush` (flushed 0, already caught up) then `ctl stop` | `event=stopped`, `seq=8`, `fenced=false`; `owner.json` removed; `claim-1` remains; `state.json` `updated_at=2026-12-24T05:13:20.211Z` |
| Durable snapshot check | Node `node:sqlite` read-only on `/pvc/.../snapshot.db` | `PRAGMA integrity_check` → `ok`; SHA-256 `fc8c1c9d347b2937aeb4052b521980736dd39160705f19c7e36b8b09393430ff` |
| Restore | stop Gateway, then `netvfs-sidecar restore --durable-dir /pvc/sidecar-e2e/agent-durable --target <local agent db>` | 1,699 ms; `bytes=421,228,544`, `recovered_patches=0`, removed target `-wal`/`-shm`, lease released; restored local SHA-256 identical to durable snapshot |
| Cold restart + WS probe | Gateway restarted from restored local DB; probe with session/content expectations | Listened after 17 s; probe `ok=true`, all 5 checks passed; `totalMessages=2`, contents `["hi", "sidecar e2e follow-up"]` |

Archive: [`../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`](../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json) (probe summaries, messages, counters, hashes; Gateway token not recorded). Scope and limits: only the agent DB was synced (the small state DB stayed on local `/hot`); the lab had no model-provider credentials so the `chat.send` run produced no assistant message; `flush`/`stop` and restore ran with the sidecar stopped before the Gateway, so the clean-close WAL-unlink path was validated by unit/integration tests rather than this run; sustained model-turn load and power loss were not exercised; all test directories and binaries were removed from the pod afterwards.

### 22.3 v0.2.5 release-binary rerun and clean-close WAL-unlink e2e (2026-12-24)

The published release asset `netvfs-sidecar-0.1.0-linux-x86_64` (SHA-256 `c0f62987…e86379781`) was downloaded inside the pod and rerun against fresh `/hot/sidecar-e2e-v3` + `/pvc/sidecar-e2e-v3/agent-durable` directories (Gateway ports 18793/18794). The baseline WS probe returned `totalMessages=1` (`"hi"`); `chat.send` with `message="sidecar e2e compare v3b"` and `idempotencyKey="sidecar-e2e-compare-v3b-1"` returned `messageSeq=2`. The async model request still failed with HTTP 403 (region unsupported), so OpenClaw appended a `custom` error message; final history contained both user messages plus that custom message. The sidecar resumed from `seq=1`, captured 12 commits into 9 patches (128 pages, `snapshot_apply_bytes=524,288`), and reached `seq=10`, `db_size=421,240,832`. After SIGTERM the Gateway logged a clean shutdown in 10,515 ms and truncated `-wal` from 354,352 B to 0 B. `snapshot.db` and the cleanly closed local agent DB were byte-identical (`SHA-256 9b429fbd…ab4d66f5`, 0 differing pages of 102,842). `restore` took 1,024 ms with matching SHA-256, and the cold-restarted Gateway served a WS probe with all 5 checks passing and `totalMessages=3`.

A deterministic Node 24 `node:sqlite` test in the same pod covered the unlink path: with the sidecar tick at 2,000 ms, the app committed `row1` and held the connection open so the sidecar opened the WAL and captured row1; it then committed `row2` and called `DatabaseSync.close()`, which deleted `-wal` (8,272 B before close) and `-shm` before the next tick (`walExists=false`, `shmExists=false`). The sidecar's next tick drained the unlinked inode (`captured_commits=2`, `patches_written=2`, `seq=2`, 2 pages); `restore` returned rows `seed`, `row1`, `row2` with `integrity_check=ok`.

Archive: [`../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`](../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json). This rerun supersedes the earlier run's WAL-unlink limitation; remaining limits are one agent DB, no sustained model load, no concurrent sessions, no power loss, and no state DB sync.

### 22.4 Pod deletion termination ordering: main container still writing after sidecar exit (fixed and verified, 2026-12-24)

**Failure reproduced.** In ordinary Kubernetes containers all containers receive SIGTERM concurrently. Under the earlier recommended manifest (`preStop: ctl stop` on the sidecar), the sidecar could exit while the main container was still writing during its graceful shutdown; those committed WAL frames were then lost when the pod's `emptyDir` was removed. The old `ctl stop` also returned before draining/flushing pending WAL. The baseline run below deliberately used the fixed binary with the old ordinary-container manifest, isolating the termination-ordering failure from the final-flush fix.

**Fix.** Unix SIGTERM/SIGINT now run a final `drain_all_and_flush` + lease release before exit; `--drain-timeout-ms` (default 0: final flush only), `--drain-quiet-ms` (default 1000: end drain once the WAL is absent/empty and unchanged), and `--finish-timeout-ms` (default 5000: finalize/reply wait) bound the tail. `ctl stop` and `ctl drain` reply only after final drain/flush and lease release; `ctl drain` keeps publishing while the app shuts down until timeout or the quiet window (defaults 15000/1000 ms on `ctl`). `status` includes `draining`; `stopped` includes `flushed`, `final_flush_ok`, `released`; `drain_complete` reports `reason` (`quiet`/`timeout`), `elapsed_ms`, `seq`, `wal_bytes`. The run loop waits for final replies to flush before exiting; the final flush itself is not truncated mid-write, and `terminationGracePeriodSeconds` is the hard bound. Deployment guidance: K8s 1.29+ native sidecar (`initContainers` + `restartPolicy: Always`, terminates last) needs only the default drain timeout; ordinary containers use `run --drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` and `preStop: ctl ... drain` with matching budgets, with `terminationGracePeriodSeconds` above drain + finish + margin. Plain `preStop: ctl stop` is no longer recommended for ordinary containers.

**Validation.** k3s `v1.30.5+k3s1` (`k3s-103`, namespace `sqlite-dsvfs-lab`, RWX NFS PVC `sqlite-dsvfs-pvc`), `terminationGracePeriodSeconds=30`, `kubectl delete pod --wait=true`. The synthetic Node 24 app used `node:sqlite` `DatabaseSync` on `/hot` (`emptyDir`, `WAL` + `synchronous=NORMAL`): seed created one row; the app inserted 3 start rows and on SIGTERM inserted 24 shutdown rows (one transaction every 200 ms, ~4.6 s) before `DatabaseSync.close()` removed `-wal`/`-shm` and exited 0. The sidecar was a local release build of the working tree after `v0.2.5` (SHA-256 `0933f4a314b3acf4bf4e92506386e2f5891333454c334862b917fd5ba8a95076`, not a released asset). A verifier pod confirmed no `owner.json` before restore, restored `snapshot.db` to a separate path, ran `PRAGMA integrity_check`, counted rows and compared the snapshot/restored SHA-256.

| Case | Sidecar vs app shutdown | Durable state / restored rows | Snapshot & restore | `delete pod` wall |
|---|---|---|---|---:|
| Baseline: ordinary containers, `preStop: ctl stop` | App SIGTERM `16:51:58.187+08:00`, closed `16:52:02.803`; sidecar stopped `16:51:58.215` (4,588 ms early) | `seq=2`, `flushed=1`, `updated_at=08:51:58.208Z`; 1/24 shutdown rows persisted (23 lost; total 5 = seed 1 + start 3 + shutdown 1) | 12,288 B, SHA-256 `83c20fbe…b9b7`, `integrity_check=ok`, snapshot = restored, owner absent before restore | 5,819 ms |
| K8s 1.29+ native sidecar (`initContainers`, `restartPolicy: Always`, no `preStop`) | App SIGTERM `16:51:23.073+08:00`, closed `16:51:27.690`; sidecar signaled `16:51:27.774`, stopped `16:51:27.775` (84 ms after app close) | `seq=25`, `final_flush_ok=true`, `released=true`, `updated_at=08:51:27.716Z`; 24/24 shutdown rows persisted (total 28, 24 distinct seq) | 12,288 B, SHA-256 `f23ebf63…b12`, `integrity_check=ok`, snapshot = restored, owner absent before restore | 5,879 ms |
| Ordinary containers + budgets `12000`/`1000`/`5000` ms + `preStop: ctl drain` | App SIGTERM `16:52:32.694+08:00`, closed `16:52:37.310`; `drain_complete` `16:52:38.333` (`reason=quiet`, `elapsed_ms=5617`, `wal_bytes=0`), stopped `16:52:38.335` | `seq=25`, `final_flush_ok=true`, `released=true`, `updated_at=08:52:37.326Z`; 24/24 shutdown rows persisted (total 28, 24 distinct seq) | 12,288 B, SHA-256 `64cd5ed9…506c`, `integrity_check=ok`, snapshot = restored, owner absent before restore | 6,419 ms |

Rust verification: 51/51 on Ubuntu 24.04 (rustc 1.98.0), 51/51 with MSRV 1.71.0 vendored dependencies, 40/40 on Windows (rustc 1.94.0; 5 Unix-only tests skipped). The new `sidecar/tests/shutdown.rs` (5/5) covers `ctl stop` final flush/lease release, SIGTERM final flush, SIGTERM + `--drain-timeout-ms` with writes after the signal, `ctl drain` quiet completion, and `ctl drain` timeout. Archive: [`../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json`](../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json). Scope: synthetic Node 24 app rather than OpenClaw (OpenClaw sidecar runs remain §22.2–§22.3); SIGKILL, grace-period expiry, power loss, sustained load and multi-replica writes were not exercised.

### 22.5 Sync gate, dynamic multi-agent DBs, and stale WAL tail fix (2026-12-25)

**Background and implementation.** Under OpenClaw `2026.10.9`, `agents/<id>/agent/codex-home/` dynamically creates `state_5/logs_2/goals_1/memories_1/queue_1/thread_history_1.sqlite` per agent; `openclaw agents add <id>` hot-loads while the Gateway runs and creates the new agent's DBs, and the first `chat.send` creates the legacy `openclaw-agent.sqlite` plus `thread_history_1.sqlite`. Watching only a fixed `--wal-path` misses those DBs, so the sidecar adds a multi-agent mode (`run --agents-root DIR --durable-root DIR`):

- At startup and every `--discover-interval-ms` (default 100, min 5) it recursively scans `agents/` for `*.sqlite`/`*.db` up to depth 8 and validates the SQLite header before managing them; new DBs created at runtime are auto-seeded on the next scan (`seeded_new_agent_db`) and added to the aggregate gate.
- Legacy `agents/<id>/agent/openclaw-agent.sqlite` → id `<id>`, durable `<durable-root>/<id>`; other nested paths → id is the relative path, durable `<durable-root>/.dbs/<relative-path>`.
- On startup it walks top-level legacy durable dirs and the recursion under `.dbs`, auto-restoring DBs missing locally (`restored_missing_local`).
- `--gate-listen ADDR` serves `GET /ready` (200 when the gate is open / 503 when closed, JSON includes `gate`) and `GET /live` (always 200). Per-DB `pending_bytes = max(live unread WAL bytes, last capture hint) + staged estimate`; the gate closes when `pending_bytes>0` lasts beyond `--sync-stall-timeout-ms` (default 30000) or when `fenced`/`stopping`; zero DBs/zero writes stay open. Aggregate `reason` priority is `stopping` > `fenced` > `sync_stalled` > `pending` > `ok`. `ping`, `gate`, and HTTP probes read lock-free snapshots without taking the publisher lock; `status` takes the `Shared.dbs` lock and must not be used for liveness. `ctl` adds the `gate` command and `--require-gate` assertion.
- The gate is a readiness/Service signal (main container NotReady, removed from Service endpoints); it does not block local writes inside the unmodified app process.

**Real OpenClaw stale WAL tail defect and fix.** SQLite `PASSIVE`/`RESTART` checkpoints do not truncate the WAL; a new generation overwrites only the first N frames and leaves stale frames from the old salt at the tail (the real sample WAL was 1.37 MB with only 5 valid frames). The old implementation computed pending as `wal_size - cursor`, so after the publisher captured the last valid frame it still counted the stale tail as unread, falsely reported `sync_stalled` after the stall window, and made the main container NotReady. Fix: `sidecar/src/wal.rs` adds `unread_wal_bytes` (parses the WAL header and the 24-byte frame header at the cursor; returns 0 when `pgno==0` or the frame salt differs from the WAL header salt) and `WalFollower::unread_bytes` (prefers the held Unix fd, reopens when the path was replaced); `publisher.rs` `pending_wal_bytes` and `control.rs` `DbGate::live_wal_unread` now use that logic and take the max with `pending_wal_hint`. `tests/gate.rs` adds the `gate_ignores_stale_wal_tail_and_detects_reused_frame_slots` regression.

**k3s measurement.** Pod `sqlite-dsvfs-lab/openclaw-sidecar-gate-lab` (node `k3s-103`, IP `10.42.1.11`, `startedAt=2026-12-25T03:10:41Z`, k3s `v1.30.5+k3s1`), OpenClaw `2026.10.9 (8b18b55)`, Node `v24.22.2`. Sidecar built from the working tree after `v0.2.6` (SHA-256 `37d678e74ba234efea87276c9dbaef74ee32da7e55cd7ef3101c71730705b900`, 1,352,384 B, rustc 1.98.0), multi-agent options `--agents-root=/hot/oc-gate-lab/state/agents --durable-root=/pvc/sidecar-gate-lab/durable --control=tcp:0.0.0.0:19091 --gate-listen=0.0.0.0:19090 --sync-stall-timeout-ms=3000 --ttl-ms=30000 --discover-interval-ms=200 --flush-interval-ms=100`; main-container readiness points at `/ready:19090`, sidecar readiness/liveness at `/live:19090`.

| Scenario | Action | Observation |
|---|---|---|
| 1. Database not created yet | Neither the agents directory nor any DB exists; wait 4.5 s (> 3 s window) | `/ready` 200, `/live` 200; `ctl --require-gate ping` pid=1 `gate_open=true` pending 0, `heartbeat_age_ms=16`, `db_count=0`; Pod Ready, restarts=0 |
| 2. Main container has no writes yet | Start the Gateway; it creates 5 codex-home DBs each for main/helper; idle 4.5 s | 10 DBs discovered and all seeded (`seq=1`), `pending=0`, gate open; after idle `/ready` 200, Pod Ready |
| 3. Dynamic subagent DB creation | `openclaw agents add sub2`, then `chat.send` to main/helper/sub2 | Within 3 s it discovers sub2's 5 codex-home DBs (15 total); within 2 s, 3 legacy `openclaw-agent.sqlite` DBs (ids `main`/`helper`/`sub2`) and 3 `thread_history_1.sqlite` DBs appear (21 total, 22 with the sample DB); durable mapping is top-level `<id>` and `.dbs/<relative>`; gate open, pending 0, `/ready` 200 |
| 4. Normal writes | `chat.send` to main; write 2 rows to the `gate-lab` sample | main `seq` 8→16 (`db_size` 684,032→708,608), `gate-lab` `seq` 1→2 (2 commits merged into 1 patch); gate open, pending 0, `/ready` 200 |
| 5. Publication stalled | Rename `durable/gate-lab/patches` and `touch patches`, write `pubstall-1` | Within 2 s `/ready` 503, Pod Ready False, main container ready=false, sidecar ready=true restarts=0, `/live` 200; `ping` `heartbeat_age_ms=12`, `gate_open=false`; `gate-lab` `pending=4136` (`wal_unread=0`, `staged=4136`), `unsynced_ms=4084`, `reason=sync_stalled`, `seq` stays at 2; log `publish_failed ERR_PATCH_WRITE` (`File exists (os error 17)`); after restoring the directory, `/ready` 200, Pod Ready, `seq=3`, pending 0 within 1 s |
| 6. Capture stalled | `ctl pause`, then write `capstall-1` | Within 2 s `/ready` 503, Pod Ready False, main container ready=false, sidecar ready=true restarts=0, `/live` 200; `ping` `heartbeat_age_ms=8`, `gate_open=false`; `gate-lab` `pending=4120` (`wal_unread=4120`, `staged=0`), `unsynced_ms=4113`, `paused=true`, `seq` stays at 3; after `ctl resume`, `/ready` 200, Pod Ready, `seq=4`, pending 0 within 1 s (the synchronous resume reply can still carry the pre-resume pending snapshot; the next tick recovers) |

End state: `status` reported all 22 DBs `reason=ok`, `gate_open=true`, pending 0; Pod Ready 2/2, restarts=0, `startedAt` unchanged throughout; `ctl stop` returned `ok=true`, `flushed=0`, `final_flush_ok=true`, `released=true`, releasing all 22 DBs.

**Restore verification.** After deleting the lab Pod, the same binary restored 4 durable samples inside `openclaw-quarantine-lab` (`recovered_patches=0`, no leftover sidecar), compared snapshot and restored-DB SHA-256, and ran `PRAGMA integrity_check`. Samples were taken from the final durable after Pod deletion: the lab Pod kept running after `ctl stop`, and the sidecar container restarted under `restartPolicy: Always` and kept publishing subsequent OpenClaw writes (including rescanning WAL after restart), so sample `seq`/bytes are slightly above the stop-time values (e.g. `main` 17→18, `helper/logs_2` 18→20, `gate-lab` 4→5):

| durable | restore target | bytes | seq | SHA-256 (snapshot = restored) | `integrity_check` |
|---|---|---:|---:|---|---|
| `gate-lab` | `/hot/restore-check-20261225/gate-lab/agent/openclaw-agent.sqlite` | 8,192 | 5 | `6c37ad50…28a61a7` | ok; `notes` 5 rows: `seed`, `normal-2`, `normal-1`, `pubstall-1`, `capstall-1` |
| `main` | `/hot/restore-check-20261225/main/agent/openclaw-agent.sqlite` | 708,608 | 18 | `7e15ec66…27827d5` | ok |
| `.dbs/sub2/agent/codex-home/state_5.sqlite` | `/hot/restore-check-20261225/sub2/agent/codex-home/state_5.sqlite` | 278,528 | 5 | `662e9796…d553247` | ok |
| `.dbs/helper/agent/codex-home/logs_2.sqlite` | `/hot/restore-check-20261225/helper/agent/codex-home/logs_2.sqlite` | 581,632 | 20 | `9e70a3e8…db1407de` | ok |

Rust verification: 61/61 on Ubuntu 24.04 (rustc 1.98.0), 50/50 on Windows (rustc 1.94.0). New `sidecar/tests/gate.rs` (7) and `sidecar/tests/dynamic_agents.rs` (2) cover zero DB/zero writes, unread WAL past window and flush recovery, staged stall, multi-DB aggregation, stale WAL tail and reused frame slot, fence, ping/live lock isolation, and dynamic subagent DB discovery / missing-local restore and nested codex-home-only scenarios. Archive: [`../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`](../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json); manifest: [`../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`](../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml). Scope: this run did not yet manage OpenClaw's global `state/openclaw.sqlite` (the gap was closed and verified in §25); sustained model-turn load, SIGKILL/grace-period expiry, power loss, and multi-replica writes were not exercised; the lab Pod and test state were deleted afterwards.

## 23. Native bare DB <-> SnapshotApply deployment switch on k3s with a WebSocket e2e (2026-12-26)

**Scope and integration fix.** The native handoff commits `ec53578` (snapshot content identity checks, `durableDbPath` adoption, handoff helpers, `shutdownSignals`) and `7efe09f` (SIGTERM/lease-race test stabilization) were merged onto `main` and validated on the k3s lab. The merge exposed an integration gap with the §20.2 publisher worker: `snapshot-publisher-worker.ts` wrote `state.json` without the new `snapshot` identity, and `applyWorkerSync()` dropped the identity from the in-memory state, so a clean close wrote an alignment marker that the next open rejected with `durable state identity missing` and skipped-restore failed. The worker now computes the identity via `snapshotIdentityForPath()` (caching the page-1 header across flushes), writes it into `state.json`, and both async/sync `applyWorkerSync()` paths refresh `state.snapshot` from the persisted `state.json` after a worker state update.

Driver verification in k3s pod `openclaw-quarantine-lab` (Node `v24.22.2`, SQLite `3.53.4`): `node --test test/*.test.ts` passed **82 tests / 78 pass / 0 fail / 4 skipped** (native `.so` tests), 21,136 ms; targeted `snapshot-apply.test.ts` 14/14 and `snapshot-apply-sync.test.ts` 19/19; `npm run typecheck` clean. Re-running the same suite with the repository's Linux x86_64 `netvfs.so` (44,472 B, sha256 `6dda4664…d30ac991`) mounted and `NETVFS_SO` set gave **82 tests / 81 pass / 0 fail / 1 skipped**, 21,142 ms: the 3 netvfs tests (`inline netvfs integration…`, `netvfs inline group=1…`, `netvfs journal_cache…`) pass. The single remaining skip is `sharded mode against the compiled shardvfs extension`; `shardvfs.c`/`shardvfs.so` is design-only and not implemented in this repository, so that `.so` cannot be supplied yet. The local Windows run (Linux ELF not loadable) has the same 4 skipped tests.

**WebSocket end-to-end setup.** A single-replica `strategy.type: Recreate` Deployment (`native-switch-ws-lab`, `k3s-103`, image `agentteams-harness-openclaw:v1.2.8`, PVC `sqlite-dsvfs-pvc` mounted NFSv4.2 at `/pvc`, emptyDir hot copy at `/hot`) ran a synthetic Node 24 app behind a JSON WebSocket endpoint (ClusterIP Service `ws://native-switch-ws-lab.sqlite-dsvfs-lab.svc.cluster.local:18820`). `MODE=native` opened `/pvc/native-switch-20261226/state/state.db` with `node:sqlite` (`journal_mode=PERSIST`, `synchronous=FULL`); `MODE=snapshot-apply` used `openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/.../state/.snapshot-apply", { durableDbPath: "../state.db", fastLocalPath: true, shutdownSignals: true })`. The probe connected over WebSocket and ran `health`, `chat.send`, and `chat.history`. Reusable harness files: `examples/k8s/native-switch-ws-app.mjs`, `native-switch-ws-probe.mjs`, `native-switch-handoff-check.mjs`.

| Step | Action / observation |
|---|---|
| 1. Native baseline | Native Deployment ready; WS probe `native-1` succeeded (`health.mode=native`, 1 message); native wrote `state.db-journal` 21,032 B beside the 20,480 B `state.db` |
| 2. Switch to SnapshotApply | Applying `MODE=snapshot-apply` to the same Deployment replaced pod `...-dkq8q` with `...-cpz5c`; the app adopted `state.db`, removed `state.db-journal`, wrote `state.json` `seq=0` with `snapshot` identity (`dev/ino/size/mtime_ns/ctime_ns/change_counter/header_sha256`), and restored 20,480 B (`restoreInfo.source=durable`, `patches=0`); WS probe `snapshot-apply-1` returned `["native-1","snapshot-apply-1"]`, state `seq=1` |
| 3. Active-lease guard | Running `native-switch-handoff-check.mjs` while the SnapshotApply pod held the lease returned `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF` (`lease_active=true`) |
| 4. Switch back to native | Old SnapshotApply pod exited through the default SIGTERM handler (flush, lease release, alignment marker); the native mode initContainer handoff check returned `ok=true` (`clean SnapshotApply handoff state`, `lease_active=false`, no durable sidecars); pod `...-rhx89` started, WS probe `native-2` returned 3 messages (`["native-1","snapshot-apply-1","native-2"]`) |
| 5. Re-adopt after native writes | Native pod `...-ph764` had `state.db-journal` 21,032 B; switching back to SnapshotApply replaced it with `...-nkjs2`, which refreshed the snapshot identity (`change_counter` 3→4, new `header_sha256`); WS probe `snapshot-apply-2` returned all 4 messages, `seq=2`, single pruned patch `patch-00000002.dsp` |
| 6. Clean handoff again | Native initContainer check passed with `seq=2`; WS probe `native-3` returned 5 messages (`["native-1","snapshot-apply-1","native-2","snapshot-apply-2","native-3"]`); final `PRAGMA integrity_check=ok`, 5 rows |
| 7. Negative copy checks | On a copy of the state on PVC: clean copy passed; fake pending patch rejected (`1 pending patch(es) with seq > 2`); native-modified snapshot rejected (`durable snapshot content differs from the identity recorded in state.json`); missing identity rejected (`ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING`); opening SnapshotApply with pending patch plus native drift threw `ERR_DURABLE_SNAPSHOT_MODIFIED` |
| 7b. Focused pending-patch WAL check | Added a focused regression test for the identity-neutral bypass case: a killed native writer in WAL mode modifies existing pages with `wal_autocheckpoint=0`, leaving the main DB size, change counter and header hash unchanged while `state.db-wal`/`-shm` carry the commit. The test asserts those identity fields stay unchanged before open, that opening with a pending patch rejects with `ERR_DURABLE_SNAPSHOT_MODIFIED` (`pending_patches=1`), that the native WAL commit is preserved, and that the pending patch remains for manual recovery. Rejection relies on the `recovery.recovered` branch in `resolveDurableSnapshotStartup` (any detected/recovered sidecar refuses pending replay even when `sameSnapshotContentIdentity` is still true), not on the content identity fields alone. k3s `snapshot-apply.test.ts` 14/14 pass; full k3s suite 82 tests / 81 pass / 1 skipped with `NETVFS_SO` |
| 8. Native Pod restart finding | Deleting the native Pod after its own writes made the unconditional initContainer handoff check fail (`Init:CrashLoopBackOff`): first reason `durable snapshot has SQLite sidecar files (-wal/-shm/-journal)` from the PERSIST `-journal`; after native writes the content identity also differs from `state.json` (verified by step 7). Applying SnapshotApply again re-adopted the 5 messages and refreshed the identity, after which the native initContainer check passed again (probe `10-final-native-clean-handoff.json`). Guidance in `docs/migration-runbook.md`, `docs/zh-CN/migration-runbook.md`, and `examples/k8s/snapshot-apply-switch.yaml` now calls for a one-shot pre-switch Job/preflight instead of a permanent initContainer on a long-lived native Deployment |

Scope: synthetic Node 24 WebSocket app over the real k3s Recreate Deployment lifecycle and NFSv4.2 PVC (not real OpenClaw Gateway; embedded real-Gateway SnapshotApply still has the §18.3 multi-handle limitation). No crash/SIGKILL injection was performed in the k3s WebSocket run; crash recovery and identity-conflict behavior were covered by the 82-test driver suite (including the focused killed-native-WAL-writer regression test) plus the pvc-copy negative checks. Archive: [`../examples/k8s/results/native-switch-ws-k3s-20261226.json`](../examples/k8s/results/native-switch-ws-k3s-20261226.json).

## 24. Real OpenClaw image end-to-end: pending patch + identity-neutral native WAL commit (2026-12-26)

**Setup.** A derived image (`sqlite-netvfs-openclaw-lab:e2e-20261226`, image ID `sha256:0ba3b5d3…f5713`) was built from the real OpenClaw base image `higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8@sha256:19253e45…531a3` (OpenClaw `2026.10.9 (8b18b55)`, Node `v24.22.2`, SQLite `3.53.4`, driver `0.2.7`). It ran on the Ubuntu Docker host (`29.6.1`, ext4 bind mount, `docker run --init`) because the Ubuntu k3s containerd lacks the base image and the CentOS k3s worker had only 6.2 GB free for an 8.1 GB image; the base image digest is identical to the k3s lab Pod image. The runner (`examples/openclaw-migration/tools/openclaw_native_handoff_e2e.mjs`) started the real Gateway with `OPENCLAW_STATE_DIR=/work/run/durable-state`, drove SnapshotApply from a separate Node process while the Gateway was stopped (`durableDir=.snapshot-apply`, `durableDbPath=../agents/main/agent/openclaw-agent.sqlite`, `fastLocalPath: true`), and used `openclaw gateway call chat.send|chat.history` over WebSocket. All 54 checks passed; archive: [`../examples/openclaw-migration/results/openclaw-real-image-native-handoff-e2e-20261226.json`](../examples/openclaw-migration/results/openclaw-real-image-native-handoff-e2e-20261226.json).

| Step | Action / observation |
|---|---|
| 1. Native baseline | Gateway reached `[gateway] ready` in 13.5 s; baseline `chat.send` persisted and appeared in `chat.history`. Clean SIGTERM exited 0 in 17.9 s. Durable agent DB: 696,320 B, `change_counter=4`, header `b95f0600…`; clean shutdown left a zero-length `-wal` and 32,768 B `-shm` (OpenClaw clean-close behavior). The user message event was zstd-compressed in `event_zstd`; the runner decodes both `event_json` and `event_zstd`. |
| 2. SnapshotApply takeover | New local path opened with `restoreInfo.source=durable`, `seq=0`, restoring 696,320 B. Inserted a row into `nv_handoff_probe` and `flush()`: `seq=1`, durable DB 700,416 B, `change_counter=5`, header `f2e89c67…`, `patch-00000001.dsp` 20,536 B; close left no durable sidecars. Copied the latest patch to `patch-00000002.dsp` (20,536 B, same sha256 `c933e325…`) to create one pending patch ahead of `seq=1`. |
| 3. Native bypass WAL commit | Native Gateway restarted on the durable state dir, sent a bypass message, and `chat.history` showed baseline + bypass. SIGKILLed the process group after 133 ms. Main DB identity stayed unchanged from ready through send and kill: 700,416 B, `change_counter=5`, header `f2e89c67…`; mtime/ctime were also unchanged from ready to kill, so the bypass chat did not touch the main DB file. Sidecars: `-wal` 251,352 B (61 frames, 5 commit frames, max DB size 171 pages) and `-shm` 32,768 B. A copy of main DB + WAL + SHM passed `integrity_check=ok` and contained baseline, bypass and the probe row. |
| 4. Pending patch rejection | A new local path opening SnapshotApply threw `ERR_DURABLE_SNAPSHOT_MODIFIED` with `pending_patches=1`; the failed open created no local hot DB. Recovery checkpointed the WAL and removed all sidecars; `state.json` and the pending patch were byte-identical before/after. The recovered durable DB passed `integrity_check=ok` and kept baseline, bypass and the probe row. **Key observation:** after checkpoint, the content identity was still unchanged (700,416 B, `change_counter=5`, header `f2e89c67…`); only `mtime_ns`/`ctime_ns` changed (`1798263073087326775` → `1798263096917771777`). Rejection was driven by the `recovery.recovered` branch in `resolveDurableSnapshotStartup`, not by content identity drift. |
| 5. Reconcile without pending | Moved `patch-00000002.dsp` to `.snapshot-apply/quarantine/`. A new local path opened successfully: `restoreInfo.source=durable`, `recovered_patches=0`, `patches=1` (applied `seq=1` retained), `seq` stayed 1. Because content identity was still equal, `state.json` refreshed its snapshot identity from the changed stat fields (`mtime_ns`/`ctime_ns`); `integrity_check=ok`, baseline + bypass + probe row present. |
| 6. Native restart after reconcile | Native Gateway restarted (ready in 15.5 s), `chat.history` showed baseline + bypass before the final write and baseline + bypass + final after it; clean SIGTERM exited 0 in 0.8 s. Durable DB: 724,992 B, `change_counter=6`, header `b5773c36…`; copy `integrity_check=ok`, baseline/bypass/final markers present (counts vary with OpenClaw context events; assertions require ≥1), probe row still 1. `state.json` stayed at `seq=1` with the step-5 snapshot identity; the quarantined pending patch remained. |

**What this confirms for the E scenario.** The real OpenClaw Gateway reproduces the identity-neutral WAL bypass: a data-only WAL commit leaves main DB size, change counter and header hash unchanged, and even checkpointing the WAL changes only mtime/ctime. With a pending patch, SnapshotApply rejects because sidecar recovery ran; after the pending patch is removed, the next open adopts the native commit and refreshes the stat identity. This confirms that the focused regression test in §23 step 7b matches real OpenClaw behavior.

**Scope and limits.** This is a real OpenClaw image and real Gateway, but SnapshotApply runs in a separate Node process while the Gateway is stopped (the embedded Gateway preload limitation in §18.3 still applies). The host is Ubuntu Docker with an ext4 bind mount, not k3s/NFS; the base image digest matches the k3s lab image. The pending patch was constructed by copying the latest applied patch, matching the focused regression test. No model provider is configured: `chat.send` triggers an embedded run that fails with a 403 from the model endpoint, while the user message is persisted before that failure; model generation is out of scope. Clean shutdown leaves a zero-length `-wal` and 32 KiB `-shm`; SIGKILL leaves a non-empty WAL. The container ran with `docker run --init`; without an init process, OpenClaw's spawn-broker cleanup left a zombie and the Gateway exited 1 after writing the clean-close receipt, though the WAL was still truncated. A generic WAL writer that checkpoints and unlinks all sidecars before restart would leave only mtime/ctime drift for data-only commits, which the current pending-patch guard does not treat as a content change; rejection currently relies on sidecar recovery (`recovery.recovered`). Reusable artifacts: `examples/openclaw-migration/tools/openclaw_native_handoff_e2e.mjs`, `examples/openclaw-migration/image/Dockerfile`, and `examples/openclaw-migration/image/README.md`.

## 25. Fresh OpenClaw Pod: empty-durable dynamic seeding, global state DB, and empty-emptyDir restore (2026-12-26)

**Problem reproduction.** A fresh OpenClaw Pod starts with an empty `/hot` and an empty durable PVC, and the sidecar (native init container) starts before the Gateway. The real OpenClaw image first creates the global state DB at `$OPENCLAW_STATE_DIR/state/openclaw.sqlite` (observed ~1.4 MB with a WAL after startup); the legacy agent DB under `agents/main/agent/` and `codex-home/*.sqlite` are created only on the first `chat.send`. The old multi-agent mode scanned only `--agents-root=/hot/state/agents`, so it started with `db_count=0`; after the Gateway wrote the global DB, durable still had no object for it and the PVC lacked a persisted state DB copy. Single-database `run` with empty durable failed with `durable dir ... is not initialized (missing state.json/snapshot.db); run seed first`, and the old code acquired the lease before failing, leaving `leases/claim-1` behind.

**Implementation.**
- Multi-agent mode auto-manages the global state DB: when `--agents-root` is named `agents`, it defaults to `DIR/../state/openclaw.sqlite`, with id `state/openclaw.sqlite` and durable mapping `<durable-root>/.state/openclaw.sqlite`; `--state-db PATH` overrides the path and `--no-state-db` disables it. It shares startup restore, runtime dynamic discovery, first-seed, `status`/`ready` reporting and the aggregate gate with the `agents/` DBs; WAL capture starts from the WAL header.
- Single-database `run` auto-bootstrap: before acquiring the lease it checks durable. When both `state.json`/`snapshot.db` are absent and the local DB (derived by stripping `-wal` from `--wal-path`, or set with `--local-db`) is a valid SQLite file, it copies it to `snapshot.db`, writes `state.json`/`policy.json` and emits `seeded_durable_from_local`, then acquires the lease and captures existing WAL frames. A missing/invalid local DB fails without leaving a lease; a half-present durable directory is never overwritten. Single-database mode requires the local DB to exist at startup and does not wait for a DB created later; multi-agent mode is recommended for fresh Pods.
- Tests: added `sidecar/tests/single_bootstrap.rs` (3) and 2 state-DB cases in `sidecar/tests/dynamic_agents.rs`; `cargo test --locked` passes 66/66 on Ubuntu 24.04 (rustc 1.98.0) and 55/55 on Windows (rustc 1.94.0).

**Real OpenClaw image end-to-end.** Ubuntu Docker 29.6.1 with ext4 bind mounts (not k3s/NFS), real image `higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8` (image ID `sha256:19253e45689e16a36eaa5ca7d1baf672da96feae02d9c7aa9d700c22bda531a3`); the sidecar was a Linux x86_64 release build (1.4 MiB, SHA-256 `9d6ffced7f34217f12355d9447fccffbc6ec9097243b7e96c6246f8732ab719c`) running in a `node:24-bookworm` container; separate Docker containers simulated a Pod sharing `/hot` while the sidecar exclusively owns durable. The runner is `examples/openclaw-migration/tools/openclaw_fresh_pod_sidecar_e2e.mjs`; all 50 assertions passed. Archive: [`../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`](../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json).

| Step | Action and observation |
|---|---|
| 1. Fresh Pod, sidecar first | `/hot` has only the `openclaw.json` config and no SQLite; durable is empty. The sidecar `ready` event reports `state_db=/hot/state/state/openclaw.sqlite`, `db_count=0`; `/ready` and `/live` return 200; the durable root has no objects. |
| 2. Gateway first start, before first chat | The Gateway reaches `[gateway] ready` in 13.0 s. Before any chat message, the sidecar dynamically discovers the global `state/openclaw.sqlite`, seeds and publishes it: `seq=12`, `db_size=1,458,176`; durable `.state/openclaw.sqlite/snapshot.db` matches that size with `PRAGMA integrity_check=ok` and equals `state.json` `db_size`; gate open, pending 0. |
| 3. Baseline chat and dynamic agent DBs | After `chat.send`, `chat.history` contains the baseline marker; the sidecar discovers legacy `main` (`agents/main/agent/openclaw-agent.sqlite`) and 6 nested `codex-home/*.sqlite` databases, 8 managed DBs total (state + main + 6 codex-home). Before Gateway shutdown: state `seq=29`, `db_size=2,842,624`; main `seq=7`, `db_size=684,032`; gate open, pending 0. The Gateway exits cleanly on SIGTERM (exit 0, 21.2 s), `ctl stop` releases every database; durable state/main snapshots both pass `integrity_check=ok`, the main snapshot contains the baseline marker, and no `owner.json` remains. |
| 4. Fresh `/hot` simulating emptyDir loss | Keeping the same durable root, a second sidecar starts before the Gateway: all 8 databases are restored automatically (`restored_missing_local` covers `state/openclaw.sqlite`, `main` and the 6 nested DBs); local state and main SHA-256 match the durable snapshots with `integrity_check=ok`; `/ready` 200, gate open, pending 0. |
| 5. Gateway restart after restore | The Gateway reaches ready in 15.0 s; `chat.history` still contains the baseline marker. After a second message, history contains both baseline and second markers; the sidecar captures new commits, main `seq` advances 7→20 and state `seq` 41; the final durable main snapshot contains both markers (3 hits each) with `integrity_check=ok`, state/main snapshot sizes match `state.json`, gate open, pending 0. The Gateway exits cleanly on SIGTERM (exit 0, 6.2 s), `ctl stop` releases every database, and all 50 assertions pass. |

**Scope and limits.** This used the real OpenClaw image and Gateway on Ubuntu Docker with ext4 bind mounts, not k3s/NFS; the sidecar and Gateway were separate containers sharing bind mounts in a single-replica layout. No model provider was configured, so only user messages and state persistence were verified; model generation is out of scope. Sustained model-turn load, concurrent user sessions, SIGKILL/grace-period expiry, power loss, multi-replica writers and synchronization of config files such as `openclaw.json` were not covered. Single-database auto-bootstrap handles a local DB that exists at startup and does not wait for one created later; a fresh Pod where the sidecar starts first should use multi-agent mode or restart the single-database sidecar after the DB appears. The first seed copies the current main DB file and then captures WAL frames from the header; this real-write run and existing tests cover that path, but concurrent SQLite backup-API-level seeding under an active writer was not separately validated.

## 26. Optional S3 backend: k3s MinIO end-to-end verification (2026-12-29)

**Setup.** Ubuntu k3s control-plane node `extvdiadmin-vmware-virtual-platform` (`10.254.254.105`, Ubuntu 24.04.2, k8s `v1.30.5+k3s1`, Docker 29.6.1). Inside namespace `netvfs-s3-lab`, a single-replica MinIO (`minio/minio:latest` digest `sha256:1dce27c4…be6ad3`, `RELEASE.2024-12-18T13-15-44Z`) used a `local-path` 1 GiB PVC with a ClusterIP Service only. The `s3-lab` Pod ran a Python SQLite writer (WAL + `synchronous=NORMAL`, `wal_autocheckpoint=0`, inserting one ~800 B row every 200 ms) and `netvfs-sidecar`. The sidecar image `netvfs-sidecar:s3` was built with `docker build -t netvfs-sidecar:s3 sidecar` (`rust:1.98-slim-bookworm`, `cargo build --release --locked --features s3`), image ID `sha256:02506943…e3185c`, binary SHA-256 `b0eb09e0d6f3d8a42e6f645ee4ec65e404614469287c3ad9309b21dafd0c4c2e` (11,213,872 B, `netvfs-sidecar 0.1.0`). `/hot` and `/cache` were `emptyDir`; restore verification ran in a separate Pod downloading into `/restore`. Images were imported into node containerd with `docker save` + `k3s ctr -n k8s.io images import`.

**Absorbed work and fixes.** Fast-forwarded 6 commits from `daidaiJ/main` to `8ad25fb` (v0.2.8 + optional S3 backend + k3s MinIO lab manifest/script). The first run showed `s3-lab` starting before the MinIO Pod was scheduled; the sidecar capability probe failed to connect and exited 2 under fail-closed (`ERR_SIDECAR`). Adding a `wait-bucket` init container (`minio/mc` waiting for `mc ls lab/netvfs-s3-lab`) fixed it. The second run failed at `scripts/s3-k3s-check.sh:45` with `timeout: unbound variable` (same-line `local` expansion under `set -u`); splitting the `local` declarations fixed it.

| Step | Action and observation |
|---|---|
| 1. Manifest and readiness | `scripts/s3-k3s-check.sh` parameterized the run as `s3://netvfs-s3-lab/verify-1798504682-215968`; MinIO rollout finished, the bucket-init Job completed, `s3-lab` reached 2/2 Ready, and initial `/ready` returned 200 |
| 2. Initial flush and S3 status | `ctl flush` returned `ok=true`, `seq=3`, `revision=4`, batch `patch_bytes=20536`, `pages=5`; `status` reported `backend=s3`, `gate_open=true`, `state.patch_count=3`, `state.patch_bytes=53408`, `state.db_size=28672`, `upload.patches_uploaded=3`, `state_writes=3`, `failures=0`, `lease.generation=1`, `cache.valid=true` |
| 3. Fault injection (scale MinIO to 0) | The app kept writing; `/ready` returned **503**, and `ctl gate` reported `open=false`, `reason=sync_stalled`, `pending_bytes=69772` (`staged_bytes=53336`, `inflight_bytes=16436`), `unsynced_ms=8777`, `fenced=false`, `seq=3` |
| 4. MinIO recovery and gate reopen | After `scale --replicas=1` and rollout, `/ready` returned **200**; `ctl flush` returned `ok=true`, `seq=8`, `revision=9`, `pages=4`, `patch_bytes=16436`; `status` reported `upload.patches_uploaded=8`, `patch_bytes_uploaded=205288`, `state_writes=8`, `failures=3`, `retries=3`, `lease.renewals=1`, `renew_failures=1`, `cache.size=122880`, closing the outage window |
| 5. Final flush and pod deletion | The app had 112 rows before deletion; `ctl flush` returned `ok=true`, `seq=9`, `revision=10`, `patches_written=9`, `patch_journal_bytes=221724`; then `kubectl delete pod s3-lab --grace-period=0 --force` dropped `/hot` and `/cache` with the `emptyDir`s |
| 6. Fresh-Pod restore from S3 | A separate Pod ran `restore --takeover --integrity-check quick`: `ok=true`, `backend=s3`, `bytes=126976`, `patches_applied=11`, `state.seq=11`, `state.revision=12`; the verify container printed `rows=115 expected_min=112 integrity=ok`, so the restored row count covered the 112 pre-crash rows with `PRAGMA integrity_check=ok`; the script printed `S3 k3s verification PASSED` |

**Scope and cleanup.** Single-database, single-writer, synthetic Python workload covering the capability probe (fail closed when the endpoint is unreachable), empty-remote auto-seed, WAL capture and `state.json` CAS, lease renewal, upload-stall gate 503/recovery, and restore without a local hot DB plus `integrity_check`. The chain reached 11 patches (< 64), so baseline renewal and GC deletion paths were not exercised; real OpenClaw Gateway, 22-DB multi-agent mode, a real managed S3 endpoint, TLS, cross-region latency, power-loss/SIGKILL injection, and concurrent takeover races were not tested. The lab namespace, PVC (and its local-path PV), host Docker/containerd lab images, and `/tmp` scratch files were cleaned up after verification. Archive: [`../examples/k8s/results/s3-minio-k3s-20261229.json`](../examples/k8s/results/s3-minio-k3s-20261229.json).

## Limits

- The NFSv4.2 loopback lab (§1–§11) uses same-host Docker containers; it exercises the kernel NFS server/client and real protocol path, but has no physical network RTT, server restart, or network partition.
- No power-loss injection (`dm-flakey`, VM power cut) was performed; `synchronous=NORMAL` durability under power loss and group commit ordering under power loss remain unverified.
- No RWO block device (Ceph RBD / Longhorn) benchmark; no Litestream sidecar benchmark. The real OpenClaw binary validation (§18) covers Gateway WebSocket `health`/`sessions.list`/`chat.history`, `doctor`/`session-sqlite inspect`, and cold-restart persistence on local XFS and NFSv4.2 PVC; it does not cover sustained concurrent turn load on the model path, power loss, or fault injection. Real Gateway integration through the netvfs SnapshotApply shim still fails under concurrent multi-handle opens (§18.3).
- The k3s validation (§12) is cross-node: the NFSv4.2 server runs in a privileged container on the Ubuntu server node `10.254.254.105`, while the PV is mounted by the CentOS Stream 9 worker `10.254.254.103` and the pod is pinned there, so traffic crosses the physical `10.254.254.0/24` network. It covers the PV/PVC and pod-mount path with the kernel NFS client, a single container NFS server, and a single-writer pod; server restart, network partition, power loss, and external storage remain unverified.
- The shape-B sidecar e2e (§22.2–§22.3) covers one agent DB (421 MB), WS health/sessions/chat.history, a `chat.send` user-message append, patch publication to NFS, byte-identical durable snapshot after Gateway clean close, restore, Gateway cold restart, and a deterministic Node 24 clean-close WAL-unlink drain; the §22.5 multi-agent run covers 22 DBs under `agents/` (including subagent/codex-home DBs dynamically created at runtime), the five-scenario sync gate, the stale-WAL-tail fix, and `integrity_check=ok` on 4 restored samples; the §25 real-image fresh-Pod run covers discovery, empty-durable seed, publication and empty-`/hot` auto-restore for the global `state/openclaw.sqlite` plus dynamic `agents/` DBs (8 DBs, 50/50 assertions). It still does not cover sustained model turns, concurrent user sessions, power loss, multi-replica writers, synchronization of `openclaw.json`, or single-database mode waiting for a local DB created after sidecar start. The pod-deletion e2e (§22.4) used a synthetic Node 24 app and covered the ordinary-container baseline, K8s 1.29+ native sidecar and bounded-drain fallback; SIGKILL/grace-period expiry, power loss and sustained load remain unverified. The sidecar Docker image was not rebuilt or deployed to the cluster this round; §25 ran the mounted Linux release binary with the real OpenClaw image on Ubuntu Docker.
- The S3 k3s validation (§26) covers only a synthetic single-DB writer, one MinIO replica, and an emptyDir layout; it does not cover real OpenClaw/multi-agent databases, a managed S3 endpoint (TLS, ETag quoting, throttling), baseline renewal/GC deletion at chain thresholds, power-loss/SIGKILL injection, or concurrent takeover races. Sidecar memory/CPU limits for S3 write loads are starting points derived from code buffer bounds (see "Write-load limit recommendations" in `sidecar/README.md`).
- All absolute throughput numbers depend on this host/disk and are not capacity planning figures for production storage.
