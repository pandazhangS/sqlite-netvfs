# Follow-up roadmap

[简体中文](zh-CN/roadmap.md) | **English**

> Status (2026-12-29): this page tracks follow-up work after the optional S3 durable backend (`8ad25fb`, v0.2.8+) and its k3s MinIO verification (`validation-report.md` §26). Items here are plans, not implemented features; each needs its own design review before touching the default PVC protocol.

## 1. Landed baseline

- Optional S3 / S3-compatible durable backend behind the non-default `s3` Cargo feature: immutable `.dsp` patch objects, immutable full snapshots, `state.json` conditional-write commit point, root `lease.json`, generation fencing, reference-protected GC, local cache/ReSync, multi-agent guards. Design: [`s3-object-store.md`](s3-object-store.md).
- k3s MinIO lab checked end to end on 2026-12-29 (probe, auto-seed, flush/CAS commit, MinIO outage + gate 503, recovery, force-deleted Pod, fresh-Pod restore + `integrity_check=ok`); see [`validation-report.md`](validation-report.md) §26.
- Lab manifest `examples/k8s/s3-minio-k3s.yaml` now waits for the bucket through a `wait-bucket` init container; `scripts/s3-k3s-check.sh` runs under `set -u`.

## 2. Next: S3 incremental fragmentation and GlideFS-style flattening

**Problem.** The current S3 write path is a flat chain of per-flush `.dsp` objects plus periodic full-base renewal (`s3-object-store.md` §6.2–§6.3):

- Every flush uploads one patch object holding complete 4 KiB pages for each changed page. Rewriting the same hot pages across patches duplicates the same page bytes in multiple objects until they are retired.
- `state.json` bounds the chain at 64 patches / 64 MiB / 24 h by default. Reaching any bound uploads a complete new snapshot of the database (multipart), so a 421 MB database re-uploads all 421 MB even when only a few pages changed.
- Restore downloads the base plus every patch in the chain; object count and chain depth grow with write rate, and a long chain raises both restore time and GET cost.
- Dead/superseded page payloads inside delta patches remain until the whole base is renewed; GC only removes objects that are no longer referenced.

**Reference: GlideFS pack accumulation and compaction ("flattening").** GlideFS (beyondoss/glidefs, `ARCHITECTURE.md`, consulted 2026-12-29) handles S3 object immutability with accumulating packs scoped to fixed chunks plus inline compaction:

| GlideFS mechanism | What it does |
|---|---|
| Chunk-scoped packs | Each flush uploads one pack per dirty chunk (128 MiB data chunk; blocks 128 KiB) and appends its ID to a manifest (`chunk_idx -> [pack_id, ...]`, newest last) |
| Append-only accumulation | Overwriting a block adds a new pack; the old pack stays referenced until compaction removes it |
| Inline compaction ("flatten") | After a flush, if a chunk has more than `DEFAULT_COMPACTION_THRESHOLD` (16) packs or more than 50% dead entries, merge the delta packs into one base pack: newest entry wins per offset, superseded/empty entries are dropped, live blocks are fetched with range reads, and a single new pack is streamed to S3 |
| Manifest CAS | A single conditional-write manifest swap replaces the old pack IDs; old packs become unreferenced and are deleted by GC after a grace period |
| Self-describing packs | Each pack carries a footer index so range reads can fetch live blocks without downloading the whole pack; content uses BLAKE3 hashes and zstd compression |

**Proposed direction for sqlite-netvfs (not implemented).** Add an optional S3 storage shape with GlideFS-style flattening while keeping the existing flat patch chain as the compatibility format:

1. Split the SQLite page space into fixed logical chunks (candidate 256 KiB–4 MiB, tunable; must skip the SQLite lock page). Store immutable chunk packs with a small footer index (`pgno -> offset/length/hash`) and keep a manifest-style `state.json` mapping each chunk to its pack list, plus the existing `revision`/`seq`/lease-generation CAS fields.
2. Each flush appends one delta pack per dirty chunk instead of a global patch object. Repeated overwrites accumulate as separate packs; no full-database rewrite on the normal path.
3. Flatten/compact a chunk when its pack count exceeds a threshold (borrow GlideFS's 16 default) or its dead-entry ratio exceeds 50%: merge newest-wins live pages from the chunk's packs (range/partial reads using the footer index), stream one base pack, and CAS the manifest; old packs enter `retired` and GC removes them after the grace period. A chunk with no live pages needs no upload.
4. Bound restore cost by chunk count and live packs per chunk instead of a global 64 MiB chain; consider zstd compression and page-hash dedup in packs as a second step, borrowing GlideFS's block dedup/compression only after the flattening path is verified.
5. Keep the existing guarantees: immutable objects with SHA-256, `.dsp`/pack checksum validation, conditionally written `state.json` as the only commit point, generation fencing, fail-closed capability probe, GC grace periods, and no change to the default PVC `durableDir` protocol. Existing `snapshots/` + `patches/` state (schema 2) stays readable; the new shape should be a separate schema and opt-in flag.

**Acceptance and open questions.**

- Compare uploaded bytes per write, object count, restore GET count/time and base-renewal frequency against the current chain on an overwrite-heavy workload and a 421 MB-class database.
- Validate page-size variants, VACUUM shrink (`db_size` decrease), WAL chain reset/ReSync, torn/CRC failures, conditional-write conflicts and GC races; keep `PRAGMA integrity_check=ok` after restore.
- Decide chunk size (trade-off: range-read locality vs pack count/object count), whether flattening runs inline after flush like GlideFS or on the existing upload worker, and how pack compression/dedup interacts with page verification.
- Separate design review and data required before replacing or complementing the current S3 schema; the current per-flush patch chain remains the default S3 format until then.

## 3. Other follow-up candidates

- **S3 request budget and restore throughput** (`s3-object-store.md` §12.4): `--s3-max-requests-per-sec` global token bucket / process-wide concurrency cap, parallel patch prefetch during restore, optional `quick_check` before baseline renewal, restore free-space precheck.
- **Retention and PITR** (`s3-object-store.md` §12.1 P4): immutable history manifests, time-point restore, `restore --online`.
- **Chunked snapshots and on-demand read VFS**: chunked snapshot objects and a page-on-demand reader to avoid whole-file cold restore.
- **Shape B resource calibration**: publish measured RSS/CPU profiles per write-load class (see the sidecar README limit recommendations) instead of the current code-bound estimates.
- **Embedded shape A / handle broker** (`extension-capabilities.md` §3): multi-handle single-writer coordination remains the prerequisite for real Gateway integration.

## 4. References

- GlideFS architecture (pack accumulation vs compaction, manifest CAS, GC): https://github.com/beyondoss/glidefs/blob/main/ARCHITECTURE.md (consulted 2026-12-29).
- S3 backend design and residual risks: [`s3-object-store.md`](s3-object-store.md).
- Validation records: [`validation-report.md`](validation-report.md) §26.
