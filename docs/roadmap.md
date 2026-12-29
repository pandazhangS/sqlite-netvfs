# Follow-up roadmap

[简体中文](zh-CN/roadmap.md) | **English**

> Status (2026-12-29): follow-up work after the optional S3 durable backend (`8ad25fb`, v0.2.8+) and its k3s MinIO verification (`validation-openclaw-sidecar.md` §26). Items here are plans, not implemented features; each needs its own design review before touching the default PVC protocol.

## 1. Topic map

| Topic | Status | Detail | Related docs |
|---|---|---|---|
| S3 incremental fragmentation and GlideFS-style flattening | Proposed; not implemented | §2 | [`s3-object-store.md`](s3-object-store.md) §6.2–§6.3, §13 |
| S3 request budget and restore throughput | Not implemented | §3 | [`s3-object-store.md`](s3-object-store.md) §12.4 |
| Retention and PITR | Phase 4 | §4 | [`s3-object-store.md`](s3-object-store.md) §12.1 P4 |
| Chunked snapshots and on-demand read VFS | Phase 4 | §5 | [`s3-object-store.md`](s3-object-store.md) §12.1 P4 |
| Shape B resource calibration | Starting estimates only | §6 | [`sidecar-resource-limits.md`](sidecar-resource-limits.md) |
| Embedded shape A / handle broker | Not implemented | §7 | [`extension-capabilities.md`](extension-capabilities.md) §3 |

**Landed baseline (context).** The optional S3 / S3-compatible durable backend is implemented behind the non-default `s3` Cargo feature: immutable `.dsp` patch objects, immutable full snapshots, `state.json` conditional-write commit point, root `lease.json`, generation fencing, reference-protected GC, local cache/ReSync, multi-agent guards. Design: [`s3-object-store.md`](s3-object-store.md). It was checked end to end on k3s MinIO on 2026-12-29 (probe, auto-seed, flush/CAS commit, MinIO outage + gate 503, recovery, force-deleted Pod, fresh-Pod restore + `integrity_check=ok`): lab and measured results in [`s3-k3s-lab.md`](s3-k3s-lab.md), step-by-step data in [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26, range and cleanup in [`../examples/k8s/results/s3-minio-k3s-20261229.json`](../examples/k8s/results/s3-minio-k3s-20261229.json). The lab added a `wait-bucket` init container to `examples/k8s/s3-minio-k3s.yaml` and split the `wait_gate` `local` declarations so `scripts/s3-k3s-check.sh` runs under `set -u`.

## 2. S3 incremental fragmentation and GlideFS-style flattening

### 2.1 Problem: flat per-flush patch chain

The current S3 write path is a flat chain of per-flush `.dsp` objects plus periodic full-base renewal (`s3-object-store.md` §6.2–§6.3):

- Every flush uploads one patch object holding complete 4 KiB pages for each changed page. Rewriting the same hot pages across patches duplicates the same page bytes in multiple objects until they are retired.
- `state.json` bounds the chain at 64 patches / 64 MiB / 24 h by default. Reaching any bound uploads a complete new snapshot of the database (multipart), so a 421 MB database re-uploads all 421 MB even when only a few pages changed.
- Restore downloads the base plus every patch in the chain; object count and chain depth grow with write rate, and a long chain raises both restore time and GET cost.
- Dead/superseded page payloads inside delta patches remain until the whole base is renewed; GC only removes objects that are no longer referenced.
- Renewal is coupled to the whole chain: a single hot chunk can force a full-database baseline upload even when the rest of the database is cold.

### 2.2 Reference: GlideFS pack accumulation and compaction ("flattening")

GlideFS (beyondoss/glidefs, `ARCHITECTURE.md`, consulted 2026-12-29) handles S3 object immutability with accumulating packs scoped to fixed chunks plus inline compaction:

| GlideFS mechanism | What it does |
|---|---|
| Chunk-scoped packs | Each flush uploads one pack per dirty chunk (128 MiB data chunk; blocks 128 KiB) and appends its ID to a manifest (`chunk_idx -> [pack_id, ...]`, newest last) |
| Append-only accumulation | Overwriting a block adds a new pack; the old pack stays referenced until compaction removes it |
| Inline compaction ("flatten") | After a flush, if a chunk has more than `DEFAULT_COMPACTION_THRESHOLD` (16) packs or more than 50% dead entries, merge the delta packs into one base pack: newest entry wins per offset, superseded/empty entries are dropped, live blocks are fetched with range reads, and a single new pack is streamed to S3 |
| Manifest CAS | A single conditional-write manifest swap replaces the old pack IDs; old packs become unreferenced and are deleted by GC after a grace period |
| Self-describing packs | Each pack carries a footer index so range reads can fetch live blocks without downloading the whole pack; content uses BLAKE3 hashes and zstd compression |

### 2.3 Proposed direction for sqlite-netvfs (not implemented)

Add an optional S3 storage shape with GlideFS-style flattening while keeping the existing flat patch chain as the compatibility format:

1. Split the SQLite page space into fixed logical chunks (candidate 256 KiB–4 MiB, tunable; must skip the SQLite lock page). Store immutable chunk packs with a small footer index (`pgno -> offset/length/hash`) and keep a manifest-style `state.json` mapping each chunk to its pack list, plus the existing `revision`/`seq`/lease-generation CAS fields.
2. Each flush appends one delta pack per dirty chunk instead of a global patch object. Repeated overwrites accumulate as separate packs; no full-database rewrite on the normal path.
3. Flatten/compact a chunk when its pack count exceeds a threshold (borrow GlideFS's 16 default) or its dead-entry ratio exceeds 50%: merge newest-wins live pages from the chunk's packs (range/partial reads using the footer index), stream one base pack, and CAS the manifest; old packs enter `retired` and GC removes them after the grace period. A chunk with no live pages needs no upload.
4. Bound restore cost by chunk count and live packs per chunk instead of a global 64 MiB chain; consider zstd compression and page-hash dedup in packs as a second step, borrowing GlideFS's block dedup/compression only after the flattening path is verified.
5. Keep the existing guarantees: immutable objects with SHA-256, `.dsp`/pack checksum validation, conditionally written `state.json` as the only commit point, generation fencing, fail-closed capability probe, GC grace periods, and no change to the default PVC `durableDir` protocol. Existing `snapshots/` + `patches/` state (schema 2) stays readable; the new shape should be a separate schema and opt-in flag.

### 2.4 Acceptance criteria and experiments

- Compare uploaded bytes per write, object count, restore GET count/time and base-renewal frequency against the current chain on an overwrite-heavy workload and a 421 MB-class database.
- Validate page-size variants, VACUUM shrink (`db_size` decrease), WAL chain reset/ReSync, torn/CRC failures, conditional-write conflicts and GC races; keep `PRAGMA integrity_check=ok` after restore.
- Measure the per-chunk rewrite saving directly: hot-page overwrite workload where the current chain duplicates the same page bytes in every patch and triggers whole-base renewal.

### 2.5 Open decisions

- Chunk size (trade-off: range-read locality vs pack count/object count).
- Whether flattening runs inline after flush like GlideFS or on the existing upload worker.
- How pack compression/dedup interacts with page verification.
- Separate design review and data required before replacing or complementing the current S3 schema; the current per-flush patch chain remains the default S3 format until then.

## 3. S3 request budget and restore throughput

From `s3-object-store.md` §12.4 ("Not yet implemented in this revision"):

- **Global request budget**: `--s3-max-requests-per-sec` token bucket and a process-wide request concurrency cap. Each DB currently has one serial upload worker; `--s3-concurrency` only bounds multipart upload concurrency, so 22 DBs flushing at once can still burst requests.
- **Restore throughput**: parallel patch prefetch during restore (apply still strictly in seq order), bounded by `--s3-concurrency`.
- **Baseline renewal**: optional `quick_check` before renewal (size/header/SHA-256 are verified today).
- **Restore precheck**: free-space check before download.
- **Cache limits**: `--s3-cache-dir` has no `--cache-size-limit` LRU eviction today; design capacity/eviction before multi-agent caches approach the sum of DB sizes (design intent in `s3-object-store.md` §5.5).

## 4. Retention and PITR

From `s3-object-store.md` §12.1 P4:

- Immutable history manifests and time-point restore.
- `restore --online` without holding the root lease (relying on `gc_grace_ms` exceeding restore duration).
- Separate design review; phase 1 restores only the latest committed state.

## 5. Chunked snapshots and on-demand read VFS

- Chunked snapshot objects and a page-on-demand reader to avoid whole-file cold restore.
- Read replicas from S3 through a SQLite VFS remain the separate path in [`deltastream.md`](deltastream.md) §4.
- Builds on the chunk layout in §2 only if that shape is accepted; separate design review otherwise.

## 6. Shape B resource calibration

- Publish measured RSS/CPU profiles per write-load class instead of the current code-bound estimates in [`sidecar-resource-limits.md`](sidecar-resource-limits.md) ("Write-load limit recommendations").
- Cover S3 baseline-renewal peaks (whole 421 MB-class upload per renewal, 1 MiB read buffer, 8 MiB parts, 4 concurrent) and 22-DB multi-agent concurrency.
- Validate `kubectl top pod` calibration on PVC and S3 deployments; record results in `validation-report.md`.
- Update the topic tables in `sidecar-resource-limits.md` (and reference them from `sidecar/README.md` where the deployment manifests live).

## 7. Embedded shape A / handle broker

- Multi-handle single-writer coordination for embedded shape A remains a prerequisite for real Gateway integration ([`extension-capabilities.md`](extension-capabilities.md) §3).
- S3 in the TS driver (`SnapshotApplyDatabase` / `SnapshotApplySyncDatabase`) or embedded shape A needs separate async publication and cross-language protocol work; phase 1 S3 support lives in the Rust sidecar (`s3-object-store.md` §13).

## 8. References

- GlideFS architecture (pack accumulation vs compaction, manifest CAS, GC): https://github.com/beyondoss/glidefs/blob/main/ARCHITECTURE.md (consulted 2026-12-29).
- S3 backend design and residual risks: [`s3-object-store.md`](s3-object-store.md).
- k3s MinIO lab and measured run: [`s3-k3s-lab.md`](s3-k3s-lab.md).
- Validation records: [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26; raw archive [`../examples/k8s/results/s3-minio-k3s-20261229.json`](../examples/k8s/results/s3-minio-k3s-20261229.json).
