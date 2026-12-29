# S3 Object Storage Durable Backend: Design Addendum (Litestream Lessons and Defensive Boundaries)

[简体中文](zh-CN/s3-object-store.md) | **English**

> Status (2026-12-29): the optional S3 / S3-compatible durable backend is implemented in `sidecar` behind the non-default `s3` Cargo feature (`cargo build --features s3`); the existing PVC `durableDir` protocol and default sidecar behavior stay unchanged. Sections 1–10 are the design and protocol reference; §11–§14 (OpenDAL evaluation, implementation phases/status, residual risks, and references) are in [`s3-implementation-notes.md`](s3-implementation-notes.md). Related topic docs: k3s MinIO verification lab and measured run in [`s3-k3s-lab.md`](s3-k3s-lab.md); step-by-step record in [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26; sidecar resource sizing in [`sidecar-resource-limits.md`](sidecar-resource-limits.md); follow-up work (including GlideFS-style flattening) in [`roadmap.md`](roadmap.md). Existing PVC behavior is described in [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 and [`sidecar/README.md`](../sidecar/README.md).

**Parts.** This page holds §1–§10 (design, protocol, and acceptance reference). §11–§14 (OpenDAL evaluation, implementation phases and status, residual risks, and references) are in [`s3-implementation-notes.md`](s3-implementation-notes.md).

## 1. Executive summary

- **S3 is an added backend; PVC is kept unchanged.** Applications keep writing a local hot SQLite database (`WAL + synchronous=NORMAL`); `netvfs-sidecar` keeps capturing WAL, restoring local databases, serving the control plane, and exposing the sync gate. The S3 backend replaces only the storage targets and publication/restore protocol behind `durableDir`.
- **S3 cannot mutate pages in place or rename/fsync.** The write path becomes **immutable objects plus a single conditional-write commit point**: each flush uploads an immutable `.dsp` patch object (existing binary format) and then conditionally writes `state.json` with `If-Match` to advance the reference atomically. Restore reads only objects referenced by `state.json` and does not depend on list. Full baseline snapshots, including new full-db images produced after VACUUM or chain resets, are also uploaded as immutable objects.
- **Single writer and fencing.** The root lease object `lease.json` uses S3 conditional writes: `If-None-Match: *` for first acquisition, `If-Match` for renewal and takeover of an expired lease, and release by conditionally writing an already-expired record (working around S3-compatible stores that ignore `If-Match` on `DELETE`). The `If-Match` CAS on `state.json` plus a `lease_generation` write barrier provide **storage-enforced fencing**, which is stronger than the best-effort process supervision documented by Litestream's `s3lease` wrapper.
- **Defensive boundaries.** Fail closed by default: a failed conditional-write capability probe refuses to start the S3 backend. Every object carries SHA-256 and is verified on restore; `.dsp` keeps IEEE CRC-32. Verify `seq` contiguity, sorted page numbers, sizes, and page size. For conditional writes and multipart completion, an **uncertain outcome** (timeout, disconnect, 5xx, ambiguous 412/404) is reconciled by reading the target before deciding; uncertainty is never treated as failure. Restore writes to a temporary file, checks the target and SQLite sidecars, optionally runs `quick_check`/`integrity_check`, then atomically renames. Large-object downloads support resumable range requests. GC deletes only objects that are no longer referenced and are past a grace period. The upload queue is bounded; uncommitted bytes count toward gate pending, and stalled uploads close `/ready`.
- **Object-storage defaults.** In S3 mode `--flush-interval-ms` defaults to 1000 ms (the PVC default remains 100 ms); recommended `max_delta_bytes=1 MiB`, `max_delta_pages=256`, patch-chain threshold 64 patches or 64 MiB or 24 h, and lease TTL 30 s. Snapshot renewal runs in the background and never blocks WAL capture. Cost estimates are in §10.
- **OpenDAL verdict: suitable as an optional S3 adapter, provided it sits under our own storage interface and protocol.** It covers S3/S3-compatible access, conditional writes, range/multipart reads and writes, list, composable retry/timeout/concurrency layers, and a blocking entry point. However, the latest `0.60.0` requires Rust **1.95** (the sidecar MSRV is 1.71), conditional-write APIs arrived in `0.50.1`/`0.51.0` (MSRV 1.75), and the async runtime and dependency tree grow substantially (the current sidecar has 24 unique crates; OpenDAL 0.60 with only S3+blocking+tokio resolves to about 105 crates, and 0.52 to about 127). Its generic retry layer must not decide the final semantics of conditional writes (see [`s3-implementation-notes.md`](s3-implementation-notes.md) §11.2). Isolate it behind a `feature = "s3"` build or a separate crate/binary, pin the version, and keep conditional-write reconciliation, hashing, and retry policy in our own layer. For an S3-only deployment with a thinner dependency goal, compare `object_store`; for the most complete AWS S3 semantics, compare `aws-sdk-s3`.

## 2. Current state and S3 incompatibilities

The current `netvfs-sidecar` durable protocol relies on POSIX file semantics (`sidecar/src/format.rs`, `lease.rs`, `publisher.rs`, `main.rs`):

| Existing PVC mechanism | Location | Problem on S3 | Design for the new backend |
|---|---|---|---|
| `snapshot.db` updated in place with `pwrite` + `set_len` + `fsync` | `apply_pages_to_snapshot` | Objects cannot be modified in place; only whole-object overwrite is possible | Materialized baselines are immutable `snapshots/s-<seq>-<sha>.db`; changes go to immutable patch objects; renew the baseline periodically |
| `patches/patch-NNNNNNNN.dsp` written via temp file + fsync + rename | `atomic_write_file` | No rename or directory fsync; a plain PUT to the same key is last-writer-wins | Immutable keys (seq + SHA-256) created with create-only PUT; visibility is decided by `state.json` CAS |
| `state.json` overwritten by rename as the commit point | `atomic_write_file` | Plain PUT has no CAS | `state.json` uses `If-Match` / `If-None-Match: *` conditional writes; schema 2 embeds base/patch references |
| `owner.json` + `leases/claim-<epoch>` created exclusively with `create_new` | `lease.rs` | No `create_new`; no atomic rename | Root `lease.json` conditional writes + generation; release writes an expired record; epoch skipping is replaced by generation |
| Startup replays pending patches with `seq > state.seq` | `recover_pending_patches` | S3 has no "uploaded but not yet applied" phase; unreferenced objects are invisible | Recovery trusts only `state.json`; uncommitted objects are cleaned up by GC; restart recovers unpublished pages by reconciling the local DB/cache |
| Multi-agent startup walks durable directories to restore missing local DBs | `find_durable_entries` | S3 needs prefix listing (paginated; list consistency may be weaker on compatible stores) | Discover with `list dbs/`, then read each `state.json` to restore; correctness always comes from the pointer, list is only for discovery and GC |
| Synchronous 20 ms tick does file I/O inline | `Publisher::auto_tick` | S3 RTTs, retries, and multipart uploads can block for seconds; blocked capture grows the WAL | Decouple capture and upload: capture keeps ticking; a separate upload worker/queue handles S3; the gate counts queued and uncommitted bytes as pending |
| Restore copies `snapshot.db` directly | `cmd_restore` | Must download base and patches by reference and verify them | Download to a temp file, verify/apply, optional integrity check, atomic rename; target safety checks |
| TS `SnapshotApply` and `DeltaStreamDatabase` treat durableDir as a POSIX directory | `drivers/ts-sqlite` | Out of scope here | Phase 1 supports S3 in the Rust sidecar only; the TS driver keeps the PVC path |

> The S3 backend does not change SQLite behavior on the local hot DB: single writer, `WAL`, and the sidecar passively tails `<db>-wal`. Applications need no extension and no API change.

## 3. Goals and non-goals

**Goals**

- Add an optional S3/S3-compatible durable backend to `netvfs-sidecar` covering `seed`, `run` (single DB and multi-agent), `restore`, the control plane, the sync gate, and `drain`/`stop`.
- Keep PVC behavior, on-disk protocol, and all existing tests unchanged; both backends share WAL capture, `.dsp` codec, lease semantics (external fields), gate semantics, and CLI behavior.
- Avoid silent data corruption under unreliable networks, process crashes, lease expiry/takeover, duplicate requests, and uncertain responses; any commit that cannot be confirmed stays pending or closes the gate.
- State cost, RPO, restore granularity, and S3-compatible boundaries, including what has not yet been verified.

**Non-goals (phase 1)**

- Replacing the PVC durable backend; mounting S3 as POSIX (s3fs/goofs, etc.) to run SQLite.
- Multiple writers, multiple sidecars sharding one prefix, or lease-less concurrent publication.
- Point-in-time recovery (PITR), multilevel patch compaction (L1–L3 analog), or immutable history manifests; phase 1 keeps only the latest committed state plus baseline renewal (evolution path in [`s3-implementation-notes.md`](s3-implementation-notes.md) §12).
- Reading pages directly from S3 through a SQLite VFS (read replicas are the separate path in [`deltastream.md`](deltastream.md) §4).
- S3 support in the TS driver or client-side field encryption / key management beyond SSE.
- Committing to specific S3-backend RPO milliseconds, power-loss durability, or cross-region latency before implementation and measurement.

## 4. Litestream lessons and boundary mapping

Reference: Litestream v0.5.x documentation, `docs/ARCHITECTURE.md`, `docs/PATTERNS.md`, `s3/leaser.go`, `cmd/s3lease/main.go`, `docs/SQLITE_INTERNALS.md`, and `docs/PROVIDER_COMPATIBILITY.md` (consulted 2026-12; sources in [`s3-implementation-notes.md`](s3-implementation-notes.md) §14).

| Litestream mechanism | Boundary / purpose | Adoption in this design |
|---|---|---|
| Immutable LTX files + monotonic TXIDs + contiguous TXID chain; restore planner picks a contiguous chain across levels and fails on gaps | Immutable objects and a verifiable contiguous change chain; partial or skipped restores are rejected | Immutable `.dsp` patch objects named by `seq`; `state.json` lists contiguous patches from `base.seq` to `state.seq`; restore/state parsing fails closed on gaps, duplicates, or out-of-order entries |
| L0 raw batches, timed L1/L2/L3 compaction, L9 full snapshots; retention and restore granularity at file boundaries | Bounds restore read volume and object count; retains historical points | Phase 1 uses an immutable base snapshot plus a bounded patch chain, renewing the base when the chain hits 64 patches / 64 MiB / 24 h from the local cache; L1–L3 compaction and PITR history are phase 2 ([`s3-implementation-notes.md`](s3-implementation-notes.md) §12) |
| `s3lease`: `If-None-Match: *` acquisition, `If-Match` takeover/renewal, release via conditional PUT of an expired record (MinIO ignores `If-Match` on DELETE); default TTL 30 s; inspect `expires_at`, not object presence | Single-writer lease without an external coordinator | Root `lease.json` uses the same conditional-write lease and generation; release writes `expires_at_ms=0`; **additionally**, `state.json` CAS and a `lease_generation` barrier provide storage-enforced fencing |
| Official `s3lease` documented limit: "best-effort process supervision, not storage-enforced fencing"; suspension/SIGKILL/escaped child processes/in-flight uploads during renewal loss can still overlap | Process supervision alone is insufficient | Every publication goes through `state.json` `If-Match` CAS; an old writer that is still uploading can only create unreferenced immutable orphans; the new writer first writes a `lease_generation` barrier so the old ETag is no longer valid |
| Restore: write only when the output does not exist, check `-wal/-shm/-journal` sidecars, `-force` to overwrite, atomic temp-file publication, `-dry-run` plan, `-integrity-check none|quick|full` | Prevent clobbering a live DB; allow pre-restore auditing | S3 `restore` uses the same safety semantics: refuse non-empty targets or targets with sidecars by default, temp file + fsync + rename, `--dry-run`, `--integrity-check quick|full`, `--force` |
| `ResumableReader`: range resume, bounded retries, ~30 s stall timeout, 250 ms initial backoff, premature-EOF detection | Avoid treating a short read as a complete object when idle S3 connections are cut | S3 downloader uses fixed-size range requests and tracks the written offset; reconnects from that offset after timeout/disconnect; accepts only after full SHA-256 and final-size verification |
| WAL capture skips the SQLite lock page (`0x40000000 / page_size + 1`: 262145 for 4K, 131073 for 8K, 65537 for 16K, 32769 for 32K) | The lock page holds transient lock bytes and does not belong in backups/compaction | Patch encoding, baseline snapshot generation, and restore application all skip that page; add tests across page sizes |
| Active long-running read transaction blocks other checkpoints; recommend `wal_autocheckpoint=0`; external checkpoint causing a break starts a new generation + full snapshot | Avoid missing WAL frames; deterministic recovery after chain resets | The sidecar remains a passive tail (no changes to app connections); on first capture and chain reset it uses the existing ReSync approach to page-diff the local main DB against materialized S3 state; docs recommend disabling autocheckpoint for high-write apps, and keep the boundary that overwriting/deleting the local DB loses the unpublished window |
| Error handling rules (`PATTERNS.md`): a DR tool must not log-and-continue in loops; return errors so callers decide retries; atomic temp-file writes; warn when retention is disabled and handed to lifecycle; preserve timestamps with objects | Silent failures are more dangerous than errors | Upload/CAS failures feed counters, events, `status.last_error`, and pending; timeouts close the gate; bounded backoff retries; warn when `--retention=disabled`; keep timestamps in object metadata and `state.updated_at` |
| Provider compatibility (R2 concurrency/signing, B2 signed payload/path-style, DigitalOcean `aws-chunked`, Hetzner quoted ETags, Scaleway Content-Length requirement, MinIO conditional-DELETE difference) | Same API name, different edge behavior | Startup capability probe; explicit endpoint/region/path-style/checksum switches; first validation matrix covers AWS S3, MinIO, and at least one third-party S3-compatible store |

## 5. Architecture, interfaces, and object model

### 5.1 Storage abstraction and code boundaries

Extract a durable-layer interface under `sidecar/src/`. The PVC implementation reuses existing `format.rs` and file logic; the S3 implementation uses the new object protocol:

```rust
// Conceptual interface; exact signatures depend on implementation
trait DurableStore {
    // Object read; range is a half-open (start, end) interval, None means the whole object
    fn get(&self, key: &str, range: Option<(u64, u64)>) -> Result<ObjectData, StoreError>;
    fn stat(&self, key: &str) -> Result<ObjectMeta, StoreError>;
    // Create an immutable object: If-None-Match: *
    fn put_create(&self, key: &str, body: UploadBody, sha256: &str) -> Result<PutResult, StoreError>;
    // Conditional overwrite: If-Match: <etag>
    fn put_if_match(&self, key: &str, body: UploadBody, etag: &str, sha256: &str) -> Result<PutResult, StoreError>;
    // Used only for GC/discovery, returned in pages
    fn list(&self, prefix: &str, token: Option<&str>) -> Result<ListPage, StoreError>;
    fn delete(&self, key: &str) -> Result<(), StoreError>;
}

enum StoreError {
    PreconditionFailed { current_etag: Option<String> },
    NotFound,
    // The request may have committed but no definitive response arrived (timeout, disconnect, 5xx, etc.)
    // This is never equivalent to "the condition failed".
    Ambiguous { cause: String },
    Retryable { cause: String },
    Unsupported { capability: String },
    Permanent { cause: String },
}
```

Key constraints:

- `Ambiguous` must be distinct from `PreconditionFailed`; the upper layer reads the target to reconcile before retrying a conditional write.
- The S3 adapter probes and caches capabilities at startup: conditional PUT (`If-None-Match: *` and `If-Match`), reads, range reads, multipart, and list. Missing required capabilities refuse to start the S3 backend (deploy with PVC instead; never degrade to unconditional writes).
- Uploads use an `UploadBody` (in-memory bytes or a file stream); the backend decides single PUT vs multipart (S3 single PUT ≤ 5 GiB, multipart minimum 5 MiB per part and at most 10,000 parts).
- Shared code keeps `wal.rs` capture and `format.rs` `.dsp` codec/CRC-32. File-specific pieces of `Publisher` (`snapshot_path`, `patches_dir`, `apply_pages_to_snapshot`, `recover_pending_patches`) are replaced by the new state machine; the PVC code path keeps byte-identical output.

### 5.2 Object layout

Single-DB mode (`--s3-url s3://<bucket>/<prefix>`):

```text
<prefix>/
├─ lease.json                                root lease (conditional write)
├─ state.json                                single commit point (schema 2, conditional write)
├─ policy.json                               runtime policy (advisory; last write wins)
├─ snapshots/s-<seq16>-<sha256>.db           immutable full snapshot
└─ patches/p-<seq16>-<sha256>.dsp            immutable page delta (DSDELTA1 + IEEE CRC-32)
```

Multi-agent mode (`--agents-root DIR --s3-root s3://<bucket>/<prefix>`):

```text
<prefix>/
├─ lease.json                                root lease covering every managed DB
├─ policy.json
└─ dbs/
   ├─ main/                                  id=main
   │  ├─ state.json
   │  ├─ policy.json
   │  ├─ snapshots/s-...
   │  └─ patches/p-...
   ├─ helper%2Fagent%2Fcodex-home%2Fstate_5.sqlite/
   └─ state%2Fopenclaw.sqlite/
```

- `db-key` is the UTF-8 percent-encoding of the existing multi-agent `id`: only `[A-Za-z0-9_-]` is kept; every other byte becomes `%XX` (`.` is encoded too, avoiding `.`/`..` and reserved-directory ambiguity). Reject empty, overlong (before encoding, >255 bytes), and control-character IDs; the same id must map stably between local and S3. Example: `helper/agent/codex-home/state_5.sqlite` → `helper%2Fagent%2Fcodex-home%2Fstate_5.sqlite`.
- A `key` in `state.json` is the full object key relative to `<prefix>` (single-DB: `snapshots/...`/`patches/...`; multi-agent: `dbs/<db-key>/snapshots/...`); the §5.3 example shows the multi-agent `main` database. When parsing `state.json`, validate that keys live under this database prefix in `snapshots/` or `patches/`, and reject `..`, absolute paths, and cross-DB/cross-prefix references.
- `policy.json` is advisory input and observability only; load precedence stays default ← durable policy ← CLI (unchanged from the current sidecar).
- S3 is the only new backend in phase 1; PVC keeps `<durableDir>/snapshot.db`, `patches/patch-NNNNNNNN.dsp`, `state.json` (schema 1), `owner.json`, and `leases/claim-<epoch>`.

### 5.3 `state.json` (schema 2)

```json
{
  "schema": 2,
  "backend": "s3",
  "revision": 47,
  "seq": 1202,
  "db_size": 684032,
  "page_size": 4096,
  "updated_at": "2026-12-28T10:00:00Z",
  "lease_generation": 7,
  "base": {
    "seq": 1200,
    "key": "dbs/main/snapshots/s-0000000000001200-a3f1c9e2...db",
    "sha256": "a3f1c9e2...",
    "size": 612352,
    "created_at_ms": 1766912400000
  },
  "patches": [
    {
      "seq": 1201,
      "key": "dbs/main/patches/p-0000000000001201-9c2e41...dsp",
      "sha256": "9c2e41...",
      "size": 8220,
      "pages": 2
    },
    {
      "seq": 1202,
      "key": "dbs/main/patches/p-0000000000001202-54aa07...dsp",
      "sha256": "54aa07...",
      "size": 4116,
      "pages": 1
    }
  ],
  "retired": [
    {
      "key": "dbs/main/snapshots/s-0000000000001000-77bd...db",
      "sha256": "77bd...",
      "size": 604160,
      "eligible_after_ms": 1767003600000
    }
  ]
}
```

- `revision`: increments on every state write (flush, baseline renewal, lease-generation barrier, GC pruning of `retired`). `seq`: committed data-change sequence. `patches[].seq` must be exactly the strictly contiguous sequence `base.seq + 1 ..= seq` (when there are no patches, `seq == base.seq`). Baseline renewal keeps `seq`, changing only `revision`, `base`, and `patches`.
- `lease_generation`: the lease generation that wrote this state. When a new owner takes over, it first performs a data-preserving barrier write per database so the old owner's cached ETag becomes invalid. The lease protocol itself is in §5.4.
- `base.created_at_ms` (optional, added by the implementation): creation time of the base snapshot, used for `snapshot_max_age_ms` renewal; older states without it skip age-based renewal until the next renewal writes a base that includes it.
- Validation rules (enforced on both write and read): `schema == 2`, `backend == "s3"`; `page_size` is a power of two in 512–65536; `db_size` is a multiple of page size; `patches.len()` does not exceed `max_chain_patches`; every `sha256` is 64 lowercase hex chars; `patches[].pages > 0`; serialized state does not exceed the limit (64 KiB); `retired` is bounded (implementation: 128 entries and the 64 KiB serialized cap).
- No interop with PVC `state.json` (schema 1): S3 paths reject schema 1, PVC paths reject schema 2; do not point both backends at the same durable location.

### 5.4 `lease.json`

```json
{
  "schema": 1,
  "token": "sidecar-1234-18f3c0a2...",
  "generation": 7,
  "owner": "pod-hostname:1234",
  "hostname": "pod-hostname",
  "pid": 1234,
  "boot_id": "9b2f...",
  "pid_namespace": "pid:[4026531836]",
  "acquired_at_ms": 1766916000000,
  "expires_at_ms": 1766916030000,
  "ttl_ms": 30000
}
```

- Lease scope: `<prefix>/lease.json` for single DB and for multi-agent `<prefix>/lease.json` (the root lease covers every managed DB, matching the sidecar's single-owner assumption). Writing any database's `state.json` requires holding the root lease.
- Acquire: `GET lease.json`; if absent, `PUT If-None-Match: *`; if present and unexpired, wait or return `ERR_LEASE_HELD`; if expired (`expires_at_ms <= now`), `PUT If-Match: <etag>` with `generation = old + 1`. `--takeover` allows forcing takeover of an unexpired lease (only when the old instance is known stopped).
- Renew: every `max(1s, ttl/3)` (10 s for TTL 30 s), rewrite with `If-Match: <last-etag>` to extend `expires_at_ms`. A token/generation mismatch, expired record, or missing lease → `fenced` (`owner_changed`/`lease_expired`/`owner_missing`), stop publishing immediately, close the gate. Transient renewal I/O errors retry on a short (1 s) interval inside the safety margin; if renewal cannot be confirmed by the safety boundary before expiry (`expires_at - ttl/3`), treat the lease as `lease_uncertain` and stop publishing.
- Release: `PUT If-Match: <last-etag>` writing the same `generation` with `expires_at_ms: 0`; **do not use conditional DELETE** (Litestream measured that MinIO and others ignore `If-Match` on `DELETE`, risking deletion of a successor's lease). The next acquire sees the expired record and takes over with `generation + 1`. The presence of `lease.json` does not imply an active lease; inspect `expires_at_ms` and `token`.
- Fast reclaim of a dead PID in the same process domain (hostname + boot_id + pid_ns) can remain an optional optimization on S3; phase 1 defaults to expiry-based reclaim to avoid mistaken takeover from same-named hosts or PID reuse across Pods. Regardless of fast reclaim, safety comes from the state CAS barrier in §7.

### 5.5 Local cache (`--s3-cache-dir`)

The S3 backend keeps a disposable local materialized cache for ReSync page diffs, generating new baseline snapshots, and avoiding full downloads on every restore:

```text
<cache-dir>/
├─ <db-key>.db             SQLite file materialized from base + committed patches
└─ <db-key>.meta.json      {"state_revision":47,"state_sha256":"...","seq":1202,"db_size":684032,"page_size":4096}
```

- The cache is not the source of truth; S3 `state.json` is. On startup/use, validate meta against the current `state.revision`, `state_sha256` (SHA-256 of `state.json` bytes), file size, and page header; rebuild from base + patches or discard on mismatch.
- Update the cache only after the corresponding `state.json` CAS commits, or by rebuilding from S3. Update `<db-key>.meta.json` with temp file + fsync + rename (the local filesystem still supports the existing atomic write).
- The cache consumes local disk; with multi-agent mode the total is roughly the sum of DB sizes. When exceeding `--cache-size-limit`, evict idle DB caches LRU and rebuild on demand (costing S3 GETs). Never treat cache files as durable data.
- Place `--s3-cache-dir` on `emptyDir` or local SSD. Rebuilding a 421 MB cache downloads the same volume from S3; budget cold Pod startup time accordingly.

## 6. Write path and commit protocol

### 6.1 Threading model

- **Capture side** keeps the existing 20 ms tick and `wal.rs` logic: read new committed frames from `<db>-wal`, validate salt/checksum and commit boundaries, and stage pages. On first start or WAL chain reset/truncation/removal, trigger ReSync. In S3 mode the ReSync baseline is the committed state in the cache; if the cache is invalid, rebuild it first and then diff.
- **Upload side** is a separate worker (one or more threads per process, bounded by `--s3-concurrency`): serial commits per DB (at most one in-flight flush/CAS per DB at a time), concurrency across DBs, byte-bounded queue; when the queue is full, pause new capture for that DB (or close the gate) instead of buffering unbounded memory.
- **Capture never blocks on the network.** Upload failures do not stall the 20 ms tick in an S3 call; failed pages stay staged/queued, and unread WAL plus staged/uncommitted bytes determine gate pending. `--tick-interval-ms` and `--flush-interval-ms` semantics stay, with S3 flush execution in the worker.
- **Global rate control**: optional `--s3-max-requests-per-sec` token bucket and a concurrency cap prevent 22 DBs flushing simultaneously from triggering 429s/throttling. Retries use exponential backoff with jitter (e.g., 250 ms base, 30 s cap, 5–8 attempts) and stay pending while backing off.

### 6.2 Commit protocol for one flush

Let the cached committed state be `S` (`revision=r`, `seq=s`, ETag `E`), and the staged map contain page set `P` with `db_size` update:

1. **Lease check**: local lease state must be valid and not `uncertain`; if already fenced, return `ERR_FENCED`.
2. **Build patch**: `seq' = s + 1`; encode with the existing `encode_delta_segment` (`DSDELTA1`, skipping the lock page; `db_size` from staged or `S.db_size`); compute SHA-256 and size; key = `<db-prefix>/patches/p-<seq':016>-<sha256>.dsp`. A single transaction larger than `max_delta_bytes/max_delta_pages` still enters one patch as a whole at the commit boundary (existing behavior); only a patch exceeding the single-PUT limit (e.g., >5 GiB) uses multipart upload before advancing the pointer (extreme case; memory limit in [`s3-implementation-notes.md`](s3-implementation-notes.md) §13).
3. **Upload immutable patch**: `put_create(key, bytes, sha256)` (`If-None-Match: *`).
   - Success: record the PUT result (the ETag identifies existence, not content integrity).
   - `PreconditionFailed` (key exists): `stat`/`get` and verify size + SHA-256; proceed if equal (idempotent retry), otherwise treat as a permanent error (hash collision/tampering).
   - `Ambiguous`: `stat`/`get` to verify; if present and equal, proceed; if absent, retry upload with backoff; if still unconfirmed, keep staged and report without advancing the pointer.
4. **Conditionally write state (commit point)**: build `S'` with `revision=r+1`, `seq=s+1`, unchanged `base`, appended patch reference, `lease_generation` current generation, moving threshold-reached old references to `retired` when needed (baseline renewal handles that). Send `put_if_match("state.json", S', ETag E, sha256(S'))`.
5. **Handle outcome**:
   - Success: update in-memory `S'` and ETag; update local cache (apply P, update meta, fsync as configured); clear staged; update counters `patches_written/patch_bytes/state_writes` and advance `seq`; schedule baseline renewal/GC check.
   - `PreconditionFailed` / `NotFound` / `Ambiguous`: enter **reconciliation** — `GET state.json` (with retry) and `GET lease.json`:
     - If `state.json` already has `seq'` and its last patch references the same `sha256` with `lease_generation` equal to our generation → treat as committed (lost response path) and finish as success.
     - If `lease.json` `token`/`generation` changed, or the lease expired and was taken over → mark `fenced` (`owner_changed`/`lease_expired`), close the gate, drop staged (or retain for inspection but never submit again), and stop publishing.
     - If `state.json` is still `revision=r`/ETag `E` and the lease still belongs to us → treat as not committed and retry step 4 with backoff (the patch object already exists and is idempotent).
     - Any other change (another owner's barrier or commit) → treat as conflict/stale writer; reread state, rebuild the local cache from the new `state.revision`, and ReSync; never blindly overwrite.
6. **Retries create no duplicate changes**: the same patch object can be retried; the same logical commit for `seq'` is accepted by `state.json` CAS at most once. If staged pages need a new `seq` after a failed CAS, the old patch becomes an orphan cleaned up by GC.

### 6.3 Baseline renewal (compaction)

Triggers (any): `patches.len() >= max_chain_patches` (default 64), `sum(patch.size) >= max_chain_bytes` (default 64 MiB), or `base.created_at_ms` older than `snapshot_max_age_ms` (default 24 h; states without the field fall back to chain limits only). The upload worker runs it serially without blocking capture:

1. Confirm the local cache matches the current `state.revision` (otherwise rebuild from S3 first); the cache file is the full materialized committed view (`seq` unchanged).
2. Optionally run SQLite `quick_check` on a copy (or skip per config); verify page size, file size, and `db_size`.
3. Stream-upload a multipart object `snapshots/s-<seq:016>-<sha256>.db` (verify size; `If-None-Match: *`; abort multipart upload on failure/interruption). `stat` to verify size after completion; compute and record SHA-256 while streaming.
4. `put_if_match("state.json", S_snap, E)`: `base = new snapshot ref`, `patches = []`, `seq` unchanged, `revision = r+1`, append old base and old patches to `retired` with `eligible_after_ms = now + gc_grace_ms`; `lease_generation` current. Success makes the new baseline visible and puts old references into grace; on failure follow the reconciliation in §6.2 step 5 (read state first when uncertain; an unreferenced new base is an orphan).
5. Baseline renewal does not change SQLite data; WAL pages arriving during renewal remain staged and flush as `seq+1` after the renewal commits. If renewal occupies the worker for a while, capture continues reading WAL and the gate reflects pending.

> Difference from PVC: PVC keeps single-file `snapshot.db` updated in place with zero compaction. S3 uses an immutable base plus patch chain plus periodic new base to achieve the same restore semantics and bounded chain length. Litestream's L1–L3 multilevel compaction is deferred: with patches ≤1 MiB and a chain ≤64 MiB, extra restore bytes are bounded, avoiding multilevel metadata and verification complexity first.

### 6.4 Seed, reset, and conflicts

- `seed --s3-url ... --snapshot FILE`: acquire the root lease first (or confirm no active lease; wait/fail if held). If `state.json` exists, refuse to overwrite (`--force` creates a new base at `seq=0`, moves old refs to `retired`, and warns). Stream-upload the base snapshot (warn on a non-empty source `-wal` as today); `put_create("state.json", S0)` with `base.seq=0`, `patches=[]`, `revision=1`, current `lease_generation`; write `policy.json`; release lease.
- First `run`: with no prefix `state.json` and an existing local hot DB, auto-seed per existing single-bootstrap/multi-agent behavior (upload the current main DB as base, `seq=0`) and capture from the WAL head; if local is absent and no remote state exists, follow existing behavior (single mode fails/waits; multi-agent keeps discovering).
- Local DB rebuild/conflict: if a local DB appears while the sidecar runs, the corresponding S3 `state.json` already exists, and this DB was not seeded/restored by this process (for example list missed it, or the `emptyDir` was cleared and the app created a fresh DB), **never** publish the fresh/empty DB as the latest state over the remote one. Emit `ERR_DB_CONFLICT` / `discover_failed`, warn and skip, requiring the operator to restore or explicitly resolve. AWS S3 strong consistency reduces this risk but does not eliminate it; this check is the defense.

## 7. Lease, fencing, and consistency boundaries

These are the boundaries that must be implemented and covered by tests.

1. **Conditional writes must exist.** Startup probes `If-None-Match: *` creation, `If-Match` update, plain read/write/delete, range, list, and multipart (if >5 GiB or streaming multipart is used). Probe failure exits with a clear error and never falls back to unconditional writes/overwrites; the PVC backend is unaffected.
2. **Single writer never relies on lease clocks alone.** The lease decides who should write; actual write ordering comes from `state.json` `If-Match` CAS. Every state write carries an incremented `revision` and current `lease_generation`. After takeover, the new owner performs a data-preserving, new-generation barrier write per DB (or on its first flush) so the old owner's cached ETag is invalidated. All later CAS attempts by the old owner fail; patches/bases it already uploaded are immutable and unreferenced, so they take no effect.
3. **Lease release and expiry semantics.** Release uses `PUT If-Match` with `expires_at_ms=0`, avoiding conditional DELETE; object presence does not mean held. Renewal failures/`412`/`404`/token or generation mismatch → `fenced`; reaching `expires_at` or `uncertain` → stop commits, close the gate, await operator/restart. `--takeover` is an explicit dangerous action, never automatic.
4. **Reconcile uncertain outcomes.** For any `Ambiguous` outcome on `state.json`/`lease.json` conditional writes (timeout, connection reset, 5xx, unparseable response), reread the object and determine whether it already reflects this request; retry only after confirming no commit. Never let a generic retry layer replay conditional writes without reconciliation (see [`s3-implementation-notes.md`](s3-implementation-notes.md) §11.2). Apply the same rule to `CompleteMultipartUpload`: `HEAD`/`GET` the target and verify size + SHA-256 before deciding to retry.
5. **Content integrity.** Every snapshot and patch records a 64-hex SHA-256 and size in `state.json`; compute on write and recompute/compare on read/restore. `.dsp` also verifies IEEE CRC-32, `DELTA_MAGIC`/version/page_size/page_count/db_size, strictly ascending page numbers, and exact length. The ETag is never treated as a content hash (semantics differ for multipart, SSE-KMS, etc.) nor as the sole integrity evidence. Provider checksum headers (when available) are additional transport-layer verification.
6. **Contiguity and fail closed.** `base.seq + 1..=seq` in `state.json` must match `patches[].seq` strictly. Restore fails immediately on gaps, duplicates, out-of-order entries, page-size mismatch, final size ≠ `db_size`, hash/CRC mismatch, invalid SQLite header, or object key escaping the prefix, leaving the original target untouched.
7. **SQLite lock page.** For any page size, the lock page number is `0x40000000 / page_size + 1` (4K: 262145, 8K: 131073, 16K: 65537, 32K: 32769). Skip it when encoding patches, reading pages for baseline renewal, and applying patches during restore; it holds transient lock bytes rather than user data. Tests cover the page-number calculation for every supported page size and a sparse >1 GiB database page-iteration test (optional integration case).
8. **WAL chain resets and local DB boundaries.** The sidecar does not hold a long SQLite read transaction to prevent checkpoints, so the app or other connections may checkpoint/truncate/reuse/delete the WAL (same as current shape B). On first capture and every chain reset, the S3 backend page-diffs the local hot main DB against the committed state in the cache and publishes unpublished pages as new patches. If the local DB was deleted or reset, the committed S3 state is the only recoverable baseline; local writes after the last committed state are lost (RPO semantics identical to existing shape B). Recommend `wal_autocheckpoint=0` and controlled checkpointing for high-write apps, matching Litestream.
9. **Gate and observability.** `pending_bytes` = unread WAL bytes + staged estimated bytes + queued/in-flight uncommitted bytes + `resync_pending` estimate; only a successful CAS returns it to zero. Upload failures are never silent: they feed `counters.upload_errors`, `status.last_error`, and stderr events; sustained failure past `--sync-stall-timeout-ms` closes the gate. `ping`, `gate`, and HTTP `/ready`/`/live` read only an in-memory snapshot, never S3 and never the publisher lock.
10. **Concurrency and backpressure.** Serial commits per DB; global concurrency and request-rate limits configurable; byte-bounded queue; when full, pause capture (leaving WAL unread bytes visible to the gate) or apply policy to stop local writes (the sidecar cannot stop app writes; it can only remove traffic via readiness). Never buffer pages without bound; never hold control-plane replies during network stalls.
11. **GC/retention reference protection.** Delete only `retired` objects with `eligible_after_ms <= now` that the current `state.json` no longer references. Delete orphan objects only when server-side `Last-Modified` is older than `orphan_grace_ms` (default 24 h) and they are not referenced by current/retired state. GC reads current state first; deletion/list failures are retried and never affect correctness. Always keep at least one complete base and its referenced patches. With `retention=disabled`, stop active deletion and print a warning; bucket lifecycle policies take over (otherwise storage grows without bound).
12. **Security.** Credentials come only from environment/config file/instance roles (e.g., IRSA), never logged or written into state/objects. Verify TLS certificates (support custom CA bundles); support path-style and custom endpoints. Recommend bucket Block Public Access, SSE (SSE-S3/SSE-KMS), and least-privilege prefix permissions (`GetObject`/`PutObject`/`DeleteObject`/`ListBucket`/`AbortMultipartUpload`). Keep secrets out of object keys; prevent `db-key` traversal (§5.2). When bucket versioning/Object Lock is enabled, verify combination with conditional writes and ensure lifecycle never deletes current references.

## 8. Read path: seed, restore, and cold start

### 8.1 Restore flow (`restore` and multi-agent startup auto-restore)

1. Read `state.json` (one GET; parse and apply §5.3 validation). On failure, do not fall back to guessing or assembling from directory listings; error out and leave the target untouched.
2. Optional `--dry-run`: print the base and seq-ordered patch plan (seq, key, size, sha256, pages, updated_at) without downloading content.
3. Target safety checks: refuse by default when the target exists and is non-empty, or when `<target>-wal`/`<target>-shm`/`<target>-journal` exist; `--force` allows overwrite and sidecar cleanup. Check target parent writability and free space before download (estimate from `state.db_size` + chain bytes).
4. Write a temp file in the target directory `<target>.restore-<pid>.tmp` (`create_new`); download base and patches:
   - Range reads with resume: 4–8 MiB chunks, ~30 s idle/stall timeout, bounded retries (3–5, 250 ms initial backoff), resume from the written offset; any short read or premature EOF must resume or fail, never be accepted as a complete object.
   - `--s3-concurrency` may prefetch later patches in parallel; apply strictly in seq order.
   - Verify size and SHA-256 for every object; base also verifies SQLite header and `page_size`.
5. Apply patches in seq order: decode and verify CRC/fields/sorted pages/page size; `seek + write` into the temp file; skip `pgno == lockPgno`; truncate to each patch's `db_size` (supporting VACUUM shrink); verify final size equals `state.db_size` and is page-aligned.
6. Optional `--integrity-check quick|full`: run `PRAGMA quick_check` or `PRAGMA integrity_check` on the temp file with embedded SQLite; failure prevents publication.
7. `fsync` temp file → `rename` to target (same-directory atomic) → remove leftover target `-wal`/`-shm` → `fsync` target directory. On any failure delete the temp file and leave no partial target (`--force` overwrite keeps the old file until rename succeeds).
8. Restore granularity: each `state.json` commit (each flush or baseline renewal) is a restore point; `seq`/`revision` are the boundaries, and half a patch is never applied. Phase 1 restores only the latest committed state, with no PITR replay.

**Lease and online restore**: by default `restore` acquires the root lease like current PVC behavior (waits/fails if a live writer holds it), avoiding races with publication/GC and matching the normal "stop app before restore" flow. Optional `--online` (later capability) reads `state.json` once and downloads immutable objects without holding the lease, relying on `gc_grace_ms` exceeding restore duration; use the leased mode whenever that grace cannot be guaranteed. Multi-agent startup auto-restore runs while this sidecar already holds the root lease.

### 8.2 Seed

- Flow and guards in §6.4. `seed` must confirm there is no active lease (wait or fail), or acquire the lease, seed, and release. If the prefix already has `state.json`, refuse unless `--force` with a warning.

### 8.3 Multi-agent startup restore

- At startup, list `<prefix>/dbs/` (paginate with `IsTruncated`/continuation token) to find the persistent database set; restore each DB missing locally with §8.1. If list fails or is inconsistent, never delete or overwrite remote objects; DBs with existing local files still open from state.
- Restore concurrency is bounded by `--s3-concurrency`. Large-DB (e.g., 421 MB) download time counts toward startup and readiness budget. The sidecar may serve `/live` 200 before restore completes, while `/ready` reflects not-ready (or keep the existing startup order and expose the control plane only after initialization); never report ready falsely.
- Runtime discovery conflict defense is in §6.4.

## 9. Multi-agent, gate, control plane, and deployment

- Proposed CLI additions (final names can be settled in implementation):
  - Single DB: `--s3-url s3://bucket/prefix` (mutually exclusive with `--durable-dir`).
  - Multi-agent: `--s3-root s3://bucket/prefix` (mutually exclusive with `--durable-root`).
  - Common: `--s3-endpoint URL`, `--s3-region`, `--s3-force-path-style` / `--s3-virtual-host-style`, `--s3-cache-dir DIR`, `--s3-connect-timeout-ms`, `--s3-request-timeout-ms`, `--s3-max-retries`, `--s3-concurrency`, `--s3-part-size-mb`, `--s3-storage-class`, `--s3-sse`/`--s3-kms-key-id`, `--s3-ca-bundle`; credentials via environment/instance role/`AWS_PROFILE`, never plaintext CLI secrets.
  - Policy: S3 mode defaults `--flush-interval-ms 1000`, `--max-pages 256`, `--max-bytes 1048576`, `--max-chain-patches 64`, `--max-chain-bytes 67108864`, `--snapshot-max-age-ms 86400000`, `--gc-grace-ms 3600000`, `--orphan-grace-ms 86400000`, `--ttl-ms 30000`; explicit CLI values override S3 defaults, with the same precedence as `policy.json`.
- Control-plane commands and JSON shapes stay compatible: `status|ping|gate|flush|pause|resume|stop|drain`.
  - `status` adds `backend` (`fs`/`s3`, no credentials), `state.revision`/`state.seq`/`lease_generation`, `upload` (queued bytes, in-flight, last success/failure, retry count, last error code/message, last ETag digest), `cache` (path, valid flag, size), and a `gc` summary. Per-DB fields in multi-agent mode match, and aggregate gate rules stay unchanged.
  - `ping`/`gate`/HTTP probes keep reading the lock-free in-memory snapshot. `flush` requests queue drain + CAS completion (client timeout must cover S3 retries). `stop`/`drain` complete final drain + flush + lease release within budget; on timeout return `final_flush_ok=false` and handle the lease per rules without falsely reporting committed.
- Gate: per-DB pending includes unread WAL + staged + queued/in-flight uncommitted + `resync_pending`; upload failure, lease `fenced`/`uncertain`, or exceeding `--sync-stall-timeout-ms` closes `/ready`; zero-DB/zero-write stays open as today.
- Kubernetes deployment: the `durable` PVC is no longer needed. Use `emptyDir` for `/hot` (local hot DB), `/cache` (local cache, preferably node-local disk co-located with `/hot`), and the control socket. Mount ServiceAccount/cloud credentials (e.g., IRSA) and allow egress to the endpoint. `terminationGracePeriodSeconds` ≥ drain + finish budget + worst-case in-flight multipart completion. The image must include the S3 build feature (or separate binary); a failed startup probe should CrashLoop with clear logs. Main-container readiness continues to point at sidecar `/ready`.

## 10. S3 compatibility, cost, and data guarantees

### 10.1 S3-compatible matrix and probing

| Provider/category | Known differences (from Litestream compatibility docs and public references; verify before rollout) | Handling in this design |
|---|---|---|
| AWS S3 | Conditional writes (`If-None-Match: *`/`If-Match`) supported; strong read-after-write/list consistency; default checksum behavior may trigger `aws-chunked` | Baseline target; enable/tune checksum per provider; object keys avoid special characters |
| MinIO | Conditional PUT works; **ignores `If-Match` on `DELETE`**; usually requires path-style | Release lease via conditional PUT of expired record; probe `If-Match` PUT; path-style configurable (default on) |
| Cloudflare R2 | Custom endpoint/region `auto`; multipart concurrency ≤2 recommended; optional checksum/trailer compatibility issues | Adjustable concurrency; checksum behavior via probe/config; do not rely on arbitrary `If-None-Match` ETag |
| Backblaze B2 | Requires signed payload and path-style; Object Lock buckets require Content-MD5 (single-part) | Config switches + capability probe; phase 1 does not rely on Object Lock |
| DigitalOcean Spaces / Hetzner / Scaleway / Garage / OSS/COS, etc. | Differences in `aws-chunked`, signed fields, quoted ETags, Content-Length, region, etc. | Explicit endpoint/region/path-style; normalize ETags (strip quotes) and verify per provider before `If-Match`; probe each provider |
| S3-compatible stores without conditional writes | Cannot safely implement lease and commit-point CAS | **Fail closed**: refuse to start the S3 backend; keep the PVC backend |

The startup probe uses a dedicated random probe key under this prefix (deleted afterward) and verifies: `put_create` succeeds first and returns a recognizable `PreconditionFailed` second; `put_if_match` fails with the wrong ETag and succeeds with the right one; `stat`/range read return correct data; list works (warn only, not correctness-blocking). Probe failure must not leave the final URL misconfigured.

### 10.2 Request volume, cost, and latency

Each S3 flush needs at least 2 PUTs (patch object + `state.json` CAS); lease renewal is one PUT per `ttl/3`; no writes produce no flush; restore issues GETs by object count and size. Using AWS S3 Standard PUT pricing of about $0.005/1000 requests as an example (prices vary by region/class; use the actual bill):

| Scenario | Request estimate | Monthly PUT cost order |
|---|---|---|
| One active DB, 1 s flush (2 PUT/flush) | 172,800 PUT/day | ~$26/month |
| One active DB, 5 s flush | 34,560 PUT/day | ~$5.2/month |
| One DB lease renewal (30 s TTL, 10 s renew) | 8,640 PUT/day | ~$1.3/month |
| 22 DBs all flushing every 1 s | 3,801,600 PUT/day | ~$570/month |
| 22 DBs all flushing every 5 s | 760,320 PUT/day | ~$114/month |

- This explains raising the S3 flush default from 100 ms to 1 s: a 100 ms flush costs about 10× the per-DB PUTs of 1 s and does not reduce S3 PUT latency. In real OpenClaw multi-agent workloads, only a few DBs are dirty at a time (`state/openclaw.sqlite` and the active agent); idle DBs produce no flush. Still observe the actual dirty-DB count and set flush intervals/rate limits against the budget.
- Baseline renewal uploads a full DB each time (e.g., 421 MB) with multipart PUT/GET/storage cost; chain thresholds and `snapshot_max_age_ms` trade restore time against request cost. Phase 1 restore reads the whole base plus the chain; no extra requests from Litestream-style multilevel compaction.
- Latency: same-region S3 PUTs are typically tens to hundreds of milliseconds (provider/network dependent), which is why the capture tick and upload thread must be decoupled. Publish latency feeds the RPO upper bound (not yet measured). Cross-region/public network/proxy magnifies it; prefer same-region endpoints/VPC endpoints.

### 10.3 Data guarantees and RPO (design targets, not measured)

- Committed means the `state.json` CAS succeeded; from then on, objects visible to restore (immutable, SHA-256 verified) survive S3 even if the sidecar/node crashes immediately. Staged/WAL pages before CAS can be lost on Pod deletion or node loss; under backlog, the loss window can exceed one flush interval depending on WAL/local-DB retention and upload throughput.
- Local `WAL + synchronous=NORMAL` power-loss boundaries remain as in `docs/data-guarantees.md`; the S3 backend does not change local SQLite commit semantics. S3 provider durability/consistency is governed by its SLA; S3-compatible implementations need separate validation.
- Do not promise S3-backend RPO milliseconds before validation. Acceptance should measure the `commit -> state CAS return` tail under real workload on the target provider/region, upload-stall recovery, and gate behavior in a 22-DB multi-agent scenario.
