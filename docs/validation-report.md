# Validation report

**English** | [简体中文](zh-CN/validation-report.md)

All numbers come from the scripts in `scripts/` and raw JSON in `benchmarks/results/`. Two environments:

1. **Latency-injection profile** (single host, `netvfs` injects per-op latency): `sync_us=5000`, `meta_us=1000`, `write_us=10`, `lock_us=200`, `window_us=500`.
2. **Real NFSv4.2 loopback** (Ubuntu host, Docker containers sharing host kernel): `nfs-server` exporting `/export` (`rw,sync,no_subtree_check,fsid=0,no_root_squash,insecure`) + clients mounted with `vers=4.2,hard,timeo=600,retrans=2`, separate netns per client. Same-host loopback, not cross-machine network.

Host: Ubuntu 24.04, kernel 6.17.0-14-generic, 16 vCPU Xeon Gold 5320, 62 GiB RAM, `/dev/sda2` ext4; Python 3.12.3 bundled SQLite 3.45.1; gcc 13.3.0. Prebuilt `netvfs.so` sha256 `6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991` (updated in [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §21; its §20.1 build was `02ea41a190269dca6d8b997dc272bd9ae414c8e918a83cd6ab3dd36c29d521f1`, original build `5908c528…d7fa3bca`).

**Parts.** This page holds §1–§14. §15–§17 (cross-node k3s NFS golden case, NFSv3 PVC, and metrics) are in [`validation-snapshot-apply.md`](validation-snapshot-apply.md); §18–§26 (real OpenClaw, publisher workers, native sidecar e2e, and S3) are in [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md).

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
| H12 | OpenClaw doctor paths | **partially verified (real binary)** | OpenClaw 2026.10.9: `doctor --json` (36 checks, 3 advisory warnings), `doctor --session-sqlite inspect` (421 MB agent DB `integrityCheck=ok`), Gateway WS `health`/`sessions.list`/`chat.history` and cold restart all passed on local XFS and NFSv4.2 PVC ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18); netvfs shim integration with the real Gateway remains blocked by concurrent multi-handle opens |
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
- **Real OpenClaw binary end-to-end**: [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18 now covers `openclaw doctor`, `--session-sqlite inspect`, Gateway WS `health`/`sessions.list`/`chat.history` and cold-restart persistence on both local XFS and NFSv4.2 PVC (H12); sustained concurrent turn load, a snapshot restore drill, and real-gateway netvfs shim multi-handle integration remain open.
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

## Limits

- The NFSv4.2 loopback lab (§1–§11) uses same-host Docker containers; it exercises the kernel NFS server/client and real protocol path, but has no physical network RTT, server restart, or network partition.
- No power-loss injection (`dm-flakey`, VM power cut) was performed; `synchronous=NORMAL` durability under power loss and group commit ordering under power loss remain unverified.
- No RWO block device (Ceph RBD / Longhorn) benchmark; no Litestream sidecar benchmark. The real OpenClaw binary validation ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18) covers Gateway WebSocket `health`/`sessions.list`/`chat.history`, `doctor`/`session-sqlite inspect`, and cold-restart persistence on local XFS and NFSv4.2 PVC; it does not cover sustained concurrent turn load on the model path, power loss, or fault injection. Real Gateway integration through the netvfs SnapshotApply shim still fails under concurrent multi-handle opens ([`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3).
- The k3s validation (§12) is cross-node: the NFSv4.2 server runs in a privileged container on the Ubuntu server node `10.254.254.105`, while the PV is mounted by the CentOS Stream 9 worker `10.254.254.103` and the pod is pinned there, so traffic crosses the physical `10.254.254.0/24` network. It covers the PV/PVC and pod-mount path with the kernel NFS client, a single container NFS server, and a single-writer pod; server restart, network partition, power loss, and external storage remain unverified.
- The shape-B sidecar e2e in [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) (§22.2–§22.3) covers one agent DB (421 MB), WS health/sessions/chat.history, a `chat.send` user-message append, patch publication to NFS, byte-identical durable snapshot after Gateway clean close, restore, Gateway cold restart, and a deterministic Node 24 clean-close WAL-unlink drain; the §22.5 multi-agent run covers 22 DBs under `agents/` (including subagent/codex-home DBs dynamically created at runtime), the five-scenario sync gate, the stale-WAL-tail fix, and `integrity_check=ok` on 4 restored samples; the §25 real-image fresh-Pod run covers discovery, empty-durable seed, publication and empty-`/hot` auto-restore for the global `state/openclaw.sqlite` plus dynamic `agents/` DBs (8 DBs, 50/50 assertions). It still does not cover sustained model turns, concurrent user sessions, power loss, multi-replica writers, synchronization of `openclaw.json`, or single-database mode waiting for a local DB created after sidecar start. The pod-deletion e2e (§22.4) used a synthetic Node 24 app and covered the ordinary-container baseline, K8s 1.29+ native sidecar and bounded-drain fallback; SIGKILL/grace-period expiry, power loss and sustained load remain unverified. The sidecar Docker image was not rebuilt or deployed to the cluster this round; §25 ran the mounted Linux release binary with the real OpenClaw image on Ubuntu Docker.
- The S3 k3s validation in [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) (§26) covers only a synthetic single-DB writer, one MinIO replica, and an emptyDir layout; it does not cover real OpenClaw/multi-agent databases, a managed S3 endpoint (TLS, ETag quoting, throttling), baseline renewal/GC deletion at chain thresholds, power-loss/SIGKILL injection, or concurrent takeover races. Sidecar memory/CPU limits for S3 write loads are starting points derived from code buffer bounds (see "Write-load limit recommendations" in [`sidecar-resource-limits.md`](sidecar-resource-limits.md)).
- All absolute throughput numbers depend on this host/disk and are not capacity planning figures for production storage.
