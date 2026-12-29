# Sidecar resource sizing: default declarations and write-load limit recommendations

[简体中文](zh-CN/sidecar-resource-limits.md) | **English**

> Scope (2026-12-29): Kubernetes resource starting values for the shape B sidecar, for PVC and optional S3 modes. These are **starting points derived from code buffer bounds and the lab environment, not measured RSS**; calibrate with `kubectl top pod` on the target workload before production. The Kubernetes manifest itself and other operational guidance stay in [`../sidecar/README.md`](../sidecar/README.md). Related docs: [`s3-object-store.md`](s3-object-store.md) (S3 protocol), [`s3-k3s-lab.md`](s3-k3s-lab.md) (k3s MinIO verification), [`roadmap.md`](roadmap.md) §6 (measured calibration follow-up).

## 1. Default resource declarations

Typical starting values for the default policy (`max_delta_bytes=1 MiB`, `max_delta_pages=256`, 20 ms tick, 100 ms flush):

| Resource | Request | Limit | Rationale |
|---|---|---|---|
| CPU | `50m` | `500m` | mostly idle; bursts are page coalescing + patch encode + NFS `fsync` during flush |
| Memory | `64Mi` | `256Mi` | binary ~1.4 MiB (S3 build ~11 MiB), staged frames/pages bounded per flush; scale the limit with `--max-bytes` (keep ≥ 4× `max_delta_bytes` + 64 MiB when raising to 16 MiB) |
| Ephemeral storage | — | `4Mi` (memory emptyDir for socket) | sidecar writes no local data besides the control socket |
| PVC capacity | — | ≥ 2.2× live DB size | steady state ≈ live DB size + latest patch; `seed` writes a temp copy during copy, so allow ~2× during seeding (421 MB DB → ~843 MB transient) |

## 2. Write-load limit recommendations

The values below are starting points (Request / Limit) derived from code buffer bounds and this lab environment, **not measured RSS**; calibrate with `kubectl top pod` on the target workload before production. Assumes 4 KiB pages, default policy `max_delta_bytes=1 MiB`, `max_delta_pages=256`, `--tick-interval-ms=20`; PVC uses `--flush-interval-ms=100` and S3 `--flush-interval-ms=1000` unless noted.

| Write load | Typical profile and suggested sidecar flags | CPU Request / Limit | Memory Request / Limit | Rationale |
|---|---|---|---|---|
| Idle / low | < 1 commit/s; ≤ 2 active DBs; small transactions; default `max_delta_bytes=1 MiB` | `50m` / `250m` | `64Mi` / `192Mi` | Binary ~11 MiB (S3 build; PVC release ~1.4 MiB); capture + encode peaks at ~2–3× `max_delta_bytes` per DB, plus tokio (2 threads) and HTTP client headroom for S3 |
| Moderate | 1–50 commits/s; 3–8 active DBs; ordinary transactions; default 1 MiB | `100m` / `500m` | `96Mi` / `384Mi` | Per-DB staging + encode + in-flight/retry peaks at ~3–4× `max_delta_bytes`; S3 baseline renewal streams multipart at default 8 MiB × 4 concurrent, reserving ~32–64 MiB extra |
| High / bulk | 50–500 commits/s or sustained bulk writes; ≤ 8 active DBs; suggested `--max-bytes 4MiB --max-pages 1024` (8–16MiB for large transactions); S3 keeps `--flush-interval-ms 1000`, `--s3-part-size-mb 8`, `--s3-concurrency 2–4` | `250m` / `1000m` (PVC can use `128m` / `512m`) | `256Mi` / `768Mi` (for 16MiB deltas budget ≥ 4×16MiB + 64MiB base + S3 renewal headroom; 512Mi–1GiB recommended) | With raised `--max-bytes`, estimate “process base (~64 MiB S3, ~16 MiB PVC) + active DBs × 4 × `max_delta_bytes` + S3 renewal headroom (~64 MiB)”; CPU bursts come from WAL parsing, page merging, SHA-256 and PVC `fsync` |
| Multi-agent (22-DB OpenClaw shape) | `--agents-root`/`--s3-root`; usually 2–4 active DBs, occasionally all 22 writing; default 1 MiB | `100m` / `1000m` | PVC `192Mi` / `768Mi`; S3 `256Mi` / `1Gi` | Each DB has its own upload worker and staged map; S3 shares one store / tokio runtime (2 threads). Budget from active DBs × per-DB peak + base memory; with 22 DBs active at default settings, buffering is ~22×4MiB ≈ 88MiB plus S3 renewal headroom |

## 3. S3-specific storage, renewal, and request limits

- Extra S3 storage: `--s3-cache-dir` holds about the sum of managed DB sizes; a rebuild writes a same-directory temp file (`<cache>.db.rebuild-*`) so one DB can momentarily use 2×. Reserve ephemeral-storage for `2 × Σ active DB sizes + 128Mi` on local SSD/`emptyDir`. `restore` also needs ~1× DB size of temporary file space on the target volume (owned by the restore container/volume, not the sidecar).
- S3 renewal peak: a 421 MB-class DB uploads the whole file per renewal (1 MiB read buffer, 8 MiB parts, 4 concurrent), so a single-DB memory limit of ≥ 512Mi is recommended. Each DB's worker is independent today, so simultaneous renewals add up; stagger `--snapshot-max-age-ms`/`--max-chain-patches` or raise the limit for the peak.
- Ephemeral storage: PVC mode only needs the control socket's `4Mi` memory `emptyDir`; S3 mode follows the cache note above.
- S3 mode runs one serial upload worker per DB; `--s3-concurrency` bounds multipart upload concurrency only and is not a global request rate limit. The global request budget (`--s3-max-requests-per-sec` in the roadmap) is not implemented yet.

## 4. Calibration

The tables are code-bound starting points. Measured RSS/CPU profiles per write-load class and `kubectl top pod` calibration on PVC and S3 are tracked in [`roadmap.md`](roadmap.md) §6; update these tables when that data lands.
