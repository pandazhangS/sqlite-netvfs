# S3 durable backend: k3s MinIO verification lab

[简体中文](zh-CN/s3-k3s-lab.md) | **English**

> Status (2026-12-29): lab run and measured record. Design and protocol: [`s3-object-store.md`](s3-object-store.md). Step-by-step results: [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26; raw data: [`../examples/k8s/results/s3-minio-k3s-20261229.json`](../examples/k8s/results/s3-minio-k3s-20261229.json). Follow-up work: [`roadmap.md`](roadmap.md).

## 1. Purpose

The goal is to exercise the full S3 protocol (probe, seed, WAL capture, conditional state CAS, lease renewal, upload-stall gate closure/recovery, crash without a hot DB, restore + `integrity_check`) on a real k3s cluster without a cloud bill.

## 2. Recommended lab (in-cluster MinIO on k3s)

- **Topology**: one MinIO replica (`minio/minio`, pinned tag/digest for repeatability) on the k3s default `local-path` StorageClass with a **1 GiB PVC**; ClusterIP Service only (no Ingress/LoadBalancer); one lab Pod containing a tiny Python SQLite writer + `netvfs-sidecar` built with `--features s3`. `/hot` (hot DB + WAL) and `/cache` are `emptyDir`, so deleting the Pod simulates losing ephemeral local storage. **Incremental cost**: about 128 MiB requested / 256 MiB memory limit, 50m CPU request, and 1 GiB local disk; no managed service or egress charges.
- **Manifest and driver**: [`examples/k8s/s3-minio-k3s.yaml`](../examples/k8s/s3-minio-k3s.yaml) and [`scripts/s3-k3s-check.sh`](../scripts/s3-k3s-check.sh) implement the lab. Build and import the image on the node first:
  ```bash
  docker build -t netvfs-sidecar:s3 sidecar
  docker save netvfs-sidecar:s3 | sudo k3s ctr images import -
  scripts/s3-k3s-check.sh            # CLEANUP=1 ... deletes the namespace at the end
  ```
- **What the script verifies**: the sidecar startup probe fails closed on an incompatible endpoint; the remote prefix is empty so single-DB `run` auto-seeds from `/hot/app.db`; continuous WAL commits flush to S3 (`ctl flush` + `status.backend == "s3"`); scaling MinIO to replicas 0 keeps the app writing until the gate returns HTTP **503** after `--sync-stall-timeout-ms`; scaling MinIO back to 1 lets lease renewal and retrying uploads recover, reopening `/ready` **200** and advancing `seq`; finally it records the row count, flushes, force-deletes the Pod (ephemeral `/hot` and `/cache` gone), and runs a fresh Pod that executes `restore --integrity-check quick --takeover` and verifies the restored row count and `integrity_check=ok`.
- **Practical notes**: the lab uses plaintext credentials and in-cluster HTTP intentionally (disposable namespace); pin the MinIO image tag/digest if the cluster cannot tolerate Docker Hub `latest` drift; give the node/k3s containerd the lab image or a local registry; set `--s3-region us-east-1` for MinIO signing; expect the outage phase to take ~10–40 s (stall timeout + retry backoff). Use `kubectl -n netvfs-s3-lab logs pod/s3-lab -c sidecar` and `ctl status` to inspect upload/gc/lease counters and gate timelines. For multi-agent verification, reuse the same MinIO with `--s3-root` and a multi-DB writer; the request/object model is the same.
- **Optional real-provider smoke test (near-zero cost)**: Cloudflare R2's free tier (at the time of writing: 10 GB-month storage, 1M Class A operations, 10M Class B operations per month, no egress fee — verify current terms) is a good second endpoint. Create a private bucket, pass `--s3-endpoint https://<account-id>.r2.cloudflarestorage.com --s3-region auto` and credentials via environment/Secret, and keep the **startup probe** enabled: if R2 or any S3-compatible store does not pass `If-None-Match`/`If-Match` capability checks, the sidecar refuses to start rather than falling back. Keep `--flush-interval-ms` at 1000 or higher, watch `status.upload`/`status.lease` counters, and size the baseline renewal threshold against the free request quota; the normal flush path costs ~2 PUTs per flush plus one lease renewal per `ttl/3`. MinIO in-cluster remains the zero-cost default; R2 is the optional check that validates a real managed endpoint (TLS, ETag quoting, checksum behavior).

## 3. Measured run (2026-12-29, single database on k3s)

- **Environment and image**: `scripts/s3-k3s-check.sh` passed on the Ubuntu k3s control-plane node `extvdiadmin-vmware-virtual-platform` (k8s `v1.30.5+k3s1`, Docker 29.6.1) with `netvfs-sidecar:s3` (image `sha256:02506943…e3185c`, binary SHA-256 `b0eb09e0…0c4c2e`, 11,213,872 B).
- **Lab fixes**: two fixes were needed: a `wait-bucket` init container (`minio/mc`) on `s3-lab` so the sidecar starts only after the bucket is reachable (otherwise the probe connection failure exits 2 under fail closed), and splitting the `wait_gate` `local` declarations for `set -u`.
- **Results**: initial `ctl flush` reached `seq=3`, `state.patch_count=3`, `upload.patches_uploaded=3`, `cache.valid=true`; scaling MinIO to 0 returned `/ready` **503** with gate `sync_stalled`, `pending_bytes=69772`, `staged_bytes=53336`, `inflight_bytes=16436`; after recovery `/ready` returned **200**, `ctl flush` reached `seq=8`, `upload.failures=3`/`retries=3`, `lease.renewals=1`; 112 rows existed before the force-deleted Pod, and a fresh-Pod `restore --integrity-check quick --takeover` returned `ok=true`, `bytes=126976`, `patches_applied=11`, `state.seq=11`, `rows=115 expected_min=112 integrity=ok`.
- **Scope**: single database, single writer, synthetic Python workload. It covered the capability probe (fail closed when the endpoint is unreachable), empty-remote auto-seed, WAL capture and `state.json` CAS, lease renewal, upload-stall gate 503/recovery, and restore without a local hot DB plus `integrity_check`. It did not cover baseline renewal or GC deletion (the chain reached 11 patches < 64), a real OpenClaw Gateway, 22-DB multi-agent mode, a managed S3 endpoint, TLS, cross-region latency, power-loss/SIGKILL injection, or concurrent takeover races.
- **Cleanup**: the lab namespace, PVC (the local-path PV is deleted with the PVC), host Docker/containerd lab images, and `/tmp` scratch files were removed after verification.

Full step-by-step data: [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §26 and [`../examples/k8s/results/s3-minio-k3s-20261229.json`](../examples/k8s/results/s3-minio-k3s-20261229.json).
