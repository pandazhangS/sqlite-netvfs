# S3 Object Storage Durable Backend: OpenDAL evaluation, implementation notes, and references (§11–§14)

[简体中文](zh-CN/s3-implementation-notes.md) | **English**

Part 2 of the S3 durable backend design. §1–§10 (current state, goals, architecture and object model, write and read paths, lease and fencing, compatibility, cost, and data guarantees) are in [`s3-object-store.md`](s3-object-store.md); section numbers follow that page.

## 11. OpenDAL evaluation

### 11.1 Requirements checklist

| Requirement | Priority | Notes |
|---|---|---|
| S3 and common S3-compatible stores (custom endpoint/region, path-style, TLS/custom CA) | Must | Deployment may not be AWS |
| Conditional object PUT: `If-None-Match: *` and `If-Match: <etag>`, returning the new ETag | Must | Foundation of lease and `state.json` CAS; read-then-unconditional-write emulation is unacceptable |
| GET/HEAD/stat, range reads, streaming/multipart upload, paginated list, delete | Must | Restore, resume, snapshot upload, GC, discovery |
| Explicit distinction between condition failure, not found, retryable, and uncertain outcome | Must | Decides retry/reconcile/gate closure (OpenDAL ErrorKind needs mapping) |
| Configurable timeout, retry, concurrency limit, error classes, logging/metrics | Must | Async networking and k8s resource bounds |
| Checksum/integrity hooks (or allow app-level SHA-256) | Must | End-to-end per-object verification |
| Credential chain (env, profile, instance role/IRSA/STS AssumeRole) and SSE options | Desired | Production deployment and security |
| Blocking entry point or controllable runtime | Desired | Current sidecar loop is synchronous; worker isolation needed |
| Acceptable MSRV, dependency count, and binary size | Hard constraint to decide | Current `rust-version = "1.71"`, 24 unique normal crates |
| Other backends (GCS/Azure/OSS/COS…) | Desired, not required | Reuse for future object stores |

### 11.2 OpenDAL capabilities and fit

Public versions and docs as of 2026-12-28:

- **Capability coverage**: `services-s3` covers S3 and S3-compatible stores; config includes `endpoint`, `region`, `profile`, access/secret/session tokens, STS `role_arn`/`external_id`, container credentials, SSE (S3/KMS/C), `default_storage_class`, `enable_virtual_host_style`, ListObjects V1/V2 compatibility, `checksum_algorithm` (`crc32c`/`md5`), etc. Write uses `write_with(...).if_not_exists()` and `.if_match(etag)`; `Capability` reports support and conditions return `Unsupported` when undeclared — it never silently ignores conditions (the conditional-operations spec explicitly forbids emulating conditional mutations with `stat` + unconditional write). Reads support range/reader; writes support a concurrent multipart Writer; list is paginated; Retry/Timeout/ConcurrentLimit/Logging/Metrics layers exist; 0.60 offers a `blocking` feature, though blocking APIs still capture and keep a Tokio runtime alive.
- **Error mapping**: OpenDAL distinguishes `ConditionNotMatch`, `NotFound`, `RateLimited`, `Unsupported`, `ConfigInvalid`, etc.; 0.59 adds `Conflict`. The adapter still maps S3 protocol details (429/5xx/timeout/disconnect) onto the [`s3-object-store.md`](s3-object-store.md) §5.1 `Ambiguous`/`Retryable`/`Permanent` categories; `ConditionNotMatch` must never be taken as definitive failure without reconciliation (below).
- **S3 conditional-write boundary**: S3 itself supports `If-None-Match: *` only and no arbitrary-ETag `If-None-Match` (OpenDAL issue #7889). Use `if_not_exists` for creation, `if_match(current_etag)` for takeover/renewal/state updates. Conditional-write support differs across S3-family backends (GCS/Azure use different primitives), so capability probing is mandatory.
- **OpenDAL's retry/uncertainty risk**: issue #8584 (reported against `0.59.5`/main on 2026-11-21, closed 2026-11-26) states that when an S3 conditional write/delete or `CompleteMultipartUpload` commits on attempt 1 but the response is lost, a generic `RetryLayer` replays it and receives `412`/`404 NoSuchUpload`, returning a false `ConditionNotMatch`/`NotFound`. Therefore, even with a library claiming conditional support, **our protocol layer must read `state.json`/`lease.json` to reconcile on any condition failure or opaque error**, and preferably disable generic automatic retries on conditional writes in favor of our own reconciled backoff retries. Verify whether the pinned version includes the fix via changelog and tests; do not assume.
- **Versions/MSRV**: current crates.io latest `opendal 0.60.0` (2026-12-08) requires **Rust 1.95**; `0.59.x` 1.91; `0.57/0.56` 1.85; `0.54` 1.82; `0.53` 1.80; `0.52` 1.75. Per changelog, write `if_none_match` arrived in `0.50.1` and write `if_match` in `0.51.0`; the minimum usable version for this design is therefore at least 0.51/0.52 (MSRV 1.75). Earlier 0.45.x has MSRV 1.67 but lacks write conditions and cannot meet lease/CAS needs. 0.59 made breaking changes to `Metadata`/raw options; 0.60 split into core/service/transport/executor/layer crates and changed defaults (`default-features=false` requires explicitly selecting `services-s3`, `blocking`/`executors-tokio`, HTTP transport, etc.). Pin the version, commit `Cargo.lock`, and record the feature combination.
- **Dependency/build footprint**: measured locally with `cargo tree` on 2026-12-28 (`default-features=false`, only `services-s3` + `blocking` + `tokio/rt-multi-thread`): OpenDAL `0.60.0` resolves about **105 unique normal crates** (`Cargo.lock` 125 packages); `0.52.0` about **127**; the current sidecar has **24** (`Cargo.lock` 44 packages). This pulls in Tokio, reqwest/hyper, rustls or native-tls, quick-xml/XML, signing (reqsign), futures, etc. Binary size, build time, offline vendoring, and supply-chain audit cost were not measured this round, but the direction and scale are clear. Default features and TLS choices change these numbers (defaults may pull unused services/transports).
- **License**: OpenDAL is Apache-2.0, compatible with the repository's MIT project (retain NOTICE/license text).

### 11.3 Verdict and alternatives

**Verdict: OpenDAL fits this scenario as an optional S3/S3-compatible transport and object adapter; it is not a replacement for the commit protocol or retry/consistency semantics.** Recommended usage:

1. **Isolate the build.** Provide S3 as a Cargo feature (e.g., `s3`) or a separate workspace crate/binary. Keep the default PVC sidecar at MSRV 1.71 and 24 crates. The S3 build declares its own minimum Rust version (1.95 for 0.60.x; 1.75 if pinned to 0.52.x) and gets separate CI. Whether the S3 build may raise MSRV is a product decision; if disallowed, do not force OpenDAL 0.5x+ in.
2. **Pin versions and features.** Choose a version that includes the latest conditional-write fixes (prefer 0.60.x; if MSRV must stay lower, pin 0.52.x and mitigate #8584-class issues in our layer), use `default-features=false`, and select exactly `services-s3`, `blocking` or a dedicated Tokio runtime, and required transport features.
3. **Own protocol layer.** Use OpenDAL only to implement `get/stat/put/create/conditional put/list/delete/range/multipart`. Lease state machine, `state.json` CAS reconciliation, SHA-256, `.dsp` validation, retry classification (`Ambiguous` reconciliation in particular), rate limiting/queues, and GC stay in this project. Do not hand conditional writes to a generic `RetryLayer` for automatic replay.
4. **Synchronize.** Create a dedicated Tokio runtime in the upload worker (or keep a runtime alive for `blocking` APIs); expose synchronous interfaces to capture/control paths. Configure connect/request timeouts and retry caps so the worker never hangs forever.
5. **Probe and test compatibility.** Probe conditional writes at startup; validate against MinIO, AWS S3 (if reachable), and at least one third-party S3-compatible store (ETag quoting, checksum/`aws-chunked`, path-style, aborted multipart, list pagination).

**Alternatives (if OpenDAL's MSRV/dependencies do not fit the decision):**

| Option | Version/MSRV (2026-12-28) | Fit | Main cost/limits |
|---|---|---|---|
| `object_store` (Apache Arrow) | 0.14.3, MSRV 1.95, MIT/Apache-2.0 | Object-store abstraction for S3/GCS/Azure/memory; first-class `PutMode::Create` / `Update(UpdateVersion)`; range/multipart/list/retry | Also requires newer Rust (0.14.2 needs 1.85); fewer services than OpenDAL; still needs our conditional reconciliation and protocol layer |
| `aws-sdk-s3` (official) | 1.167.0, MSRV 1.94.1, Apache-2.0 | Most complete S3 semantics (conditional writes, checksums, multipart, credential chain, S3 Express, etc.) and real-world S3-compatible experience | Largest dependency and build footprint, AWS-centric; MSRV still far above 1.71; best in a separate S3 binary |
| Lighter clients such as `rust-s3` | Verify per version | Smaller footprint | Conditional writes, retries, multipart, and consistency behavior need independent verification; not recommended for the lease/CAS core without it |
| Hand-rolled SigV4 + HTTP | — | Fewest dependencies | Must implement signing, TLS, retries, multipart, range/resume, checksums, XML/error classification; highest risk for a DR path; not recommended |

If the team decides "S3 only and no async/multi-service abstraction", `object_store` is more focused than OpenDAL; if the most complete AWS S3 coverage is required, an `aws-sdk-s3`-based separate binary is safer; if multiple backends (OSS/COS/OBS/GCS/Azure) are clearly planned, OpenDAL's abstraction pays off. **Across all three, the protocol and defensive boundaries in [`s3-object-store.md`](s3-object-store.md) §5–§8 stay the same.**

## 12. Implementation phases, code touchpoints, and validation plan

### 12.1 Phases

| Phase | Scope | Suggested exit criteria |
|---|---|---|
| P0 selection spike | Verify OpenDAL candidate versions against MinIO (local/container) and at least one real S3-compatible store: conditional writes, ETag, range/multipart, list, error classes, MSRV/dependencies/binary size; prototype minimal `object_store` for comparison | Record conditional-write/multipart/throttling results and dependency/binary measurements; confirm pinned version and features; nothing merged into the release path |
| P1 storage abstraction + lease | Extract `DurableStore`/error classes; wrap existing logic in `FsStore` keeping the 75 existing tests byte-identical; implement S3 adapter + capability probe + `lease.json` + fake-store unit tests | `cargo test --locked` passes (PVC); S3 lease/conditional/lost-response simulation tests pass; default build MSRV/dependency count unchanged |
| P2 single-DB S3 publish/restore | `state.json` schema 2, patch upload, CAS commit, outcome reconciliation, cache/ReSync, baseline renewal, `seed`/`run`/`restore`/`ctl`/gate, GC/retired; MinIO end-to-end | `seed → writes → flush → crash/restart → restore` passes; `integrity_check=ok`; inject lost CAS response/412 followed by 404/multipart abort/disconnect/disk full; gate closes on stall and reopens after recovery |
| P3 multi-agent + deployment | Multi-agent discovery/restore/conflict defense, root lease, dynamic new-DB seed, status/counters/events, S3 flags/defaults, Docker/K8s example and docs update | Multi-agent (including dynamic DBs) 22-DB shape end-to-end on MinIO; missing local DB auto-restore; list-miss/fresh-local-DB conflict refuses overwrite; resource/request-budget test |
| P4 optional extensions | Intermediate merged patches (L1 analog), immutable history manifests/PITR, `restore --online`, chunked snapshot objects, on-demand read VFS | Separate design review and data; does not block P1–P3 |

### 12.2 Code touchpoints

- Add `sidecar/src/store/mod.rs` (`DurableStore`, errors, key encoding, capability probe interface), `fs.rs` (adapter over existing `format.rs`), `s3.rs` (OpenDAL/alternative adapter), `s3_lease.rs`, `s3_state.rs` (schema 2 validation/serialization), `s3_publisher.rs`, `gc.rs`, `cache.rs`.
- Refactor `sidecar/src/publisher.rs` to separate WAL capture/staging from durable commit; the PVC path keeps calling existing functions; the new S3 publisher uses the same `wal.rs`/`format.rs` encoding.
- Refactor `sidecar/src/main.rs`: add S3 CLI flags and exclusivity checks; extend `AgentDbDescriptor.durable_dir: PathBuf` to a location enum (FS directory / S3 prefix + db-key); adapt multi-agent discovery/restore/seed; dispatch `cmd_seed`/`cmd_restore` by backend; feed S3 state to the control plane/gate.
- `sidecar/src/control.rs`: extend `Shared`/`status_json` with backend, upload queue, cache, and GC summaries; keep `ping`/`gate` lock-free with no I/O; make `stop`/`drain` await upload-queue completion.
- Keep `sidecar/src/wal.rs` parse semantics unchanged (aside from shared lock-page-skip helpers); keep `sidecar/src/downgrade.rs`; keep TS/PVC protocols unchanged.

### 12.3 Tests and validation checklist

- **Contract tests**: run the same suite against `FsStore` (regression of existing semantics) and `S3Store` (MinIO): `put_create`/`put_if_match`/`get`/range/stat/paginated list/delete/multipart abort/unsupported capability must return `Unsupported`.
- **Fault injection (fake store and proxy)**: inject timeout, connection reset, 5xx, 412, 404, duplicate response, latency/throttling before/after commit; verify [`s3-object-store.md`](s3-object-store.md) §6.2/§7 reconciliation branches, orphan cleanup, lease barrier, fenced stop, gate closure; simulate old/new writer races.
- **Restore**: seq gaps, duplicate/out-of-order seq, hash/CRC failure, page-size mismatch, truncated objects, missing objects, key escape, non-empty target/sidecars/`--force`, `--dry-run`, `quick_check`/`integrity_check`, large-file range resume, VACUUM shrink (`db_size` decrease).
- **SQLite boundaries**: lock-page number unit tests for 4K/8K/16K/32K; >1 GiB sparse DB page-iteration skip (optional integration); ReSync after WAL chain reset/truncation/reuse/removal (reuse existing `tests/resync.rs` scenarios against the S3 fake object store).
- **Multi-agent**: dynamic new-DB seed, startup batch restore of missing local DBs, fresh-local-DB conflict refusal when list missed the remote state, aggregate gate.
- **End-to-end (MinIO and at least one real S3-compatible store)**: `seed`, `run`, concurrent commits, `ctl flush`, `sigterm`/`drain`/`stop`, cold restart, `restore` and `PRAGMA integrity_check`; record request counts, uploaded bytes, flush latency, restore time, and gate timeline; compare object count/cost against the same PVC workload. Large-DB case (e.g., 421 MB OpenClaw agent DB) verifies multipart upload/restore and memory peak.
- **Regression**: all existing sidecar tests (75 on Linux, etc.) and TS driver tests keep passing on PVC; default build (without `s3` feature) keeps MSRV 1.71 and `cargo test --locked`; add a separate CI job for the S3 build declaring its Rust version and MinIO service.

### 12.4 Implementation status and deviations (this revision)

The optional S3 backend is implemented in `sidecar` behind the non-default Cargo feature `s3` (`cargo check/build --features s3`). The default build stays on Rust 1.71 and does not pull in OpenDAL, tokio, sha2, or reqwest. The S3 feature pins OpenDAL `=0.52.0` (`default-features = false`, `services-s3`, `executors-tokio`) and therefore requires Rust 1.75+; the Dockerfile and release workflow build with `--features s3`, and CI runs `cargo check --locked --features s3`.

- **Module layout**: `store.rs` (`DurableStore`, error classes, `MemoryStore`), `s3_store.rs` (OpenDAL adapter and capability/conditional-write probe), `s3_state.rs` (schema 2, keys, validation), `s3_io.rs` (verified downloads, range reads, cache materialization), `s3_lease.rs` (conditional root lease + renewal thread), `s3_restore.rs` (`seed`/`restore`), `s3_gc.rs` (reference-protected GC), `s3_publisher.rs` (capture/publish/worker), and `managed.rs` (facade over the PVC `Publisher` and `S3Publisher`).
- **Schema/policy extensions**: `S3BaseRef.created_at_ms` is optional (`#[serde(default)]`); baseline age renewal uses it when present so renewal is tied to base age instead of unrelated state writes. `S3Policy` adds `gc_interval_ms` (default 60 s, `--gc-interval-ms 0` disables periodic GC). `retired` is bounded to 128 entries and 64 KiB of `state.json`; entries dropped by the bound become unreferenced objects for the orphan pass.
- **GC ordering and guard**: the state CAS that removes eligible `retired` references happens before their object deletes; if that CAS fails, the orphan pass is skipped for the round so a stale reference set is never used. GC also verifies remote root-lease ownership before running, not only the local lease cache.
- **Lease renewal**: transient renew failures retry on a 1 s interval instead of waiting a full `ttl/3`; lease `OwnerChanged`/`Expired`/`Missing` and local safety-margin expiry still fence or set `uncertain`. Conditional write `Ok` responses without an ETag read back the object to obtain the committed ETag.
- **Conflict/reload and drain**: `state.json` CAS conflicts trigger a cache reload plus local DB ReSync; `drain` caps repeated unstable-resync loops with `ERR_RESYNC`. `restore` overwrites a zero-byte target on Windows even without `--force` (non-empty targets still require `--force`).
- **CLI implemented**: `seed`/`run`/`restore` accept `--s3-url`, multi-agent `run` accepts `--s3-root`, plus `--s3-endpoint`, `--s3-region`, `--s3-force-path-style`/`--s3-virtual-host-style`, `--s3-cache-dir`, `--s3-connect-timeout-ms`, `--s3-request-timeout-ms`, `--s3-max-retries`, `--s3-concurrency`, `--s3-part-size-mb`, `--s3-storage-class`, `--s3-sse`, `--s3-kms-key-id`, `--s3-checksum-algorithm`, `--s3-ca-bundle`, and the S3 policy flags (`--max-chain-patches`, `--max-chain-bytes`, `--snapshot-max-age-ms`, `--gc-grace-ms`, `--orphan-grace-ms`, `--gc-interval-ms`). In single-DB mode `run` auto-seeds an empty remote prefix from an existing local DB; the multi-agent loop auto-restores missing local DBs and refuses to overwrite remote state for a newly discovered local DB.
- **Not yet implemented in this revision**: `--s3-max-requests-per-sec` global token bucket / process-wide request concurrency cap (each DB has one serial upload worker; `--s3-concurrency` bounds multipart upload concurrency), parallel patch prefetch during restore, `restore --online`, optional `quick_check` before baseline renewal (size/header/SHA-256 are verified), and a restore free-space precheck (follow-up scope and acceptance: [`roadmap.md`](roadmap.md) §3–§5). Snapshot multipart upload uses a precheck and same-content multipart overwrite because OpenDAL 0.52 does not expose an `If-None-Match` on multipart completion; patch and state/lease writes still use conditional PUTs.

## 13. Residual risks and open questions

- **MSRV/dependency footprint**: this revision isolates the S3 build behind `--features s3` and pins OpenDAL 0.52 (Rust 1.75+); the default build stays at Rust 1.71 and 24 normal crates. Binary size/build time/supply-chain review for the S3 artifact remain to be measured in CI.
- **Uncertain conditional writes**: retest OpenDAL #8584 and similar issues on the pinned version; even after a library fix, protocol-layer reconciliation stays mandatory. Uncertain `CompleteMultipartUpload` outcomes and 409/412 differences across S3-compatible stores need per-provider verification.
- **Uneven S3-compatible conditional support**: unsupported providers must fail closed; document the support matrix and never assume compatibility just from configuring an endpoint.
- **Performance and RPO unmeasured**: same-region PUT latency, cross-region/proxy, 22-DB concurrency, baseline renewal occupancy, 421 MB restore time, cache rebuild time; no RPO millisecond promise before implementation. Backlog can make the loss window exceed the flush interval.
- **Passive WAL capture inherent window**: same as existing shape B; the sidecar does not prevent app checkpoints; chain resets rely on ReSync, and local DB deletion/overwrite falls back to the last S3 commit. Deployment docs must state the recommendations (`wal_autocheckpoint=0`, sidecar starts first/exits last, `terminationGracePeriodSeconds`).
- **Local cache capacity/consistency**: multi-agent cache total can approach the sum of DB sizes; rebuild cost; cache-vs-state version validation must be strictly tested.
- **Oversized transactions/objects**: existing behavior encodes a single transaction exceeding `max_delta_bytes/max_delta_pages` as one patch, risking a memory peak; the S3 single-PUT 5 GiB/multipart constraints and memory limits need explicit caps, streaming encoding, or failure handling in P2.
- **Phase 1 restores latest state only**: no PITR or multilevel retention. If time-point recovery is required, P4 should introduce Litestream-style immutable manifests/TXID levels and retention; restore granularity, GC, and cost models must then be redesigned.
- **List consistency and discovery**: AWS S3 is strongly consistent; other providers may be weaker. Correctness never depends on list, but multi-agent startup restore and dynamic discovery need conflict protection; missed DBs still require operator/explicit action.
- **Encryption/compliance**: phase 1 relies on S3 SSE and bucket policies; client-side encryption, key rotation, and Object Lock/compliance retention are not designed.
- **TS driver/shape A**: phase 1 S3 support lives in the Rust sidecar; supporting S3 in TS `SnapshotApplyDatabase` or embedded shape A needs separate async publication and cross-language protocol implementation, not a direct reuse of PVC file APIs.

## 14. References

**Litestream (consulted 2026-12)**

- How it works (LTX/TXID, compaction levels, restore continuity, VFS read replicas): https://litestream.io/how-it-works/
- Tips & Caveats (WAL, `wal_autocheckpoint=0`, data loss window, boundaries): https://litestream.io/tips/
- Command: restore (safety guards, `-dry-run`, `-integrity-check`, follow/`-txid`, restore granularity): https://litestream.io/reference/restore/
- Architecture (replicas, lease, compaction/retention summary): https://github.com/benbjohnson/litestream/blob/main/docs/ARCHITECTURE.md
- Code Patterns (error handling, atomic files, conditional-write/release patterns): https://github.com/benbjohnson/litestream/blob/main/docs/PATTERNS.md
- SQLite internals (WAL, lock page, checkpoints, `busy_timeout`): https://github.com/benbjohnson/litestream/blob/main/docs/SQLITE_INTERNALS.md
- Provider compatibility (S3-compatible differences): https://github.com/benbjohnson/litestream/blob/main/docs/PROVIDER_COMPATIBILITY.md
- S3 leaser implementation and `s3lease` best-effort statement: https://github.com/benbjohnson/litestream/blob/v0.5.11/s3/leaser.go , https://github.com/benbjohnson/litestream/blob/main/cmd/s3lease/main.go
- Litestream Revamped (CASAAS, generations, VFS direction): https://fly.io/blog/litestream-revamped/
- S3 conditional writes announcement: https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes/

**OpenDAL (consulted 2026-12)**

- S3 service docs (capabilities, conditional write, checksum): https://opendal.apache.org/docs/rust/opendal/services/struct.S3.html
- Conditional operations spec (capability checks, atomicity, error semantics): https://opendal.apache.org/docs/specifications/conditional-operations/
- Getting started / blocking and runtime: https://opendal.apache.org/docs/core/getting-started/
- Versions, MSRV, features (crates.io API, 2026-12-28): https://crates.io/crates/opendal
- Issue #7889 (inconsistent S3-family conditional writes; S3 only wildcard If-None-Match): https://github.com/apache/opendal/issues/7889
- Issue #8584 (uncertain retries causing false ConditionNotMatch/NotFound; 0.59.5/main): https://github.com/apache/opendal/issues/8584
- Changelog (write `if_none_match` 0.50.1, `if_match` 0.51.0, conditional DELETE 0.59, etc.): https://github.com/apache/opendal/blob/main/CHANGELOG.md

**Alternatives and current state**

- `object_store` (version/MSRV/license and `PutMode`): https://crates.io/crates/object_store , https://docs.rs/object_store/latest/object_store/enum.PutMode.html
- `aws-sdk-s3` (version/MSRV/license): https://crates.io/crates/aws-sdk-s3
- Existing shape B and durable protocol: [`sidecar/README.md`](../sidecar/README.md), [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3, [`data-guarantees.md`](data-guarantees.md)
- Incremental stream and read-replica direction: [`deltastream.md`](deltastream.md) §4 (Litestream VFS/LTX read replicas as a separate read path)
