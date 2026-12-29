# Reproducing the NFSv4.2 lab (single host, Docker)

**English** | [简体中文](zh-CN/nfs-lab.md)

Our real-NFS measurements used an NFSv4.2 server and clients built from privileged containers on one Ubuntu host (no root on the host, no external NFS server). The containers share the host kernel; `nfs`/`nfsd` modules are loaded from the host `/lib/modules`, and each client container has its own network namespace, so two clients behave as two independent NFS clients.

> Scope: this page reproduces the original single-host loopback lab. Cross-node k3s NFSv4.2/NFSv3 PVC validation (including real OpenClaw Gateway and Rust sidecar runs) is in [`validation-report.md`](validation-report.md) §12, [`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16, and [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22; deployment manifests are in [`pvc-guide.md`](pvc-guide.md) and [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md).

## 1. Build the image

```bash
mkdir -p ~/nfs-lab && cd ~/nfs-lab
cat > Dockerfile <<'EOF'
FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    nfs-kernel-server nfs-common python3 kmod procps iproute2 \
 && rm -rf /var/lib/apt/lists/*
EOF
docker build -t sqlite-nfs-lab:1 .
```

## 2. Start server + two clients

```bash
export LAB_ROOT=$HOME/sqlite-verify          # adjust to where the repo lives on the host
mkdir -p "$LAB_ROOT/nfs-export" "$LAB_ROOT/results"
cp /path/to/sqlite-netvfs/netvfs.so "$LAB_ROOT/netvfs.so"
cp -r /path/to/sqlite-netvfs/scripts "$LAB_ROOT/nfs-scripts"
cp /path/to/sqlite-netvfs/examples/openclaw-migration/tools/*.py "$LAB_ROOT/nfs-scripts/" 2>/dev/null || true

docker network create nfsnet 2>/dev/null || true

docker rm -f nfs-server >/dev/null 2>&1 || true
docker run -d --name nfs-server --privileged --network nfsnet \
  -v "$LAB_ROOT/nfs-export:/export" sqlite-nfs-lab:1 bash -c '
    mkdir -p /proc/fs/nfsd /run/sendsigs.omit.d /var/lib/nfs/rpc_pipefs /var/lib/nfs/v4recovery
    mount -t nfsd nfsd /proc/fs/nfsd 2>/dev/null || true
    echo "/export *(rw,sync,no_subtree_check,fsid=0,no_root_squash,insecure)" > /etc/exports
    service rpcbind start >/dev/null 2>&1 || true
    service nfs-kernel-server start
    sleep infinity'

for i in 1 2; do
  docker rm -f "nfs-client-$i" >/dev/null 2>&1 || true
  docker run -d --name "nfs-client-$i" --privileged --network nfsnet \
    -v "$LAB_ROOT:/work" sqlite-nfs-lab:1 bash -c '
      mkdir -p /mnt/nfs
      mount -t nfs4 -o vers=4.2,hard,timeo=600,retrans=2 nfs-server:/ /mnt/nfs && sleep infinity'
done

sleep 2
docker exec nfs-client-1 sh -c 'grep /mnt/nfs /proc/mounts'
```

Notes:

- If `modprobe nfs`/`nfsd` fails in a container, mount host `/lib/modules:/lib/modules:ro` (the containers above need the module files to match `uname -r`).
- `sync` in `/etc/exports` forces server-side stable writes before ACK, which is what we want for durability/crash tests.
- Mount option variants: create a temporary client with `vers=4.1` or `noac` to compare (see `docs/validation-report.md` §7).

## 3. Run the suites

The scripts accept env overrides (`NETVFS_SO`, `NETVFS_RESULTS`, `NFS_BASE`), with defaults matching `/work/netvfs.so`, `/work/results`, `/mnt/nfs` inside the client container.

```bash
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_bench.py raw
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_bench.py single
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_bench.py multi
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_crash.py
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_quick.py v42 3

# Two-client race/guard test (uses container names nfs-client-1/2 and ~/sqlite-verify/results)
bash "$LAB_ROOT/nfs-scripts/run_nfs_race.sh"
```

Warning: the two-client test intentionally writes the same database from two containers (DELETE, WAL, and EXCLUSIVE cases) to demonstrate failure modes. Use disposable test files only.

## 4. Clean up

```bash
docker rm -f nfs-server nfs-client-1 nfs-client-2 nfs-client-41 nfs-client-noac 2>/dev/null
docker network rm nfsnet
```

The `nfs`/`nfsd` kernel modules remain loaded on the host until reboot; that is harmless. If your environment requires unloading, do so with the usual `rmmod` procedure when the exports are no longer mounted.

## 5. What this lab does and does not reproduce

- Exercises the kernel NFSv4 server and client, file locking, attribute caching, and `sync` export semantics over a real NFS protocol path.
- Runs on one host and one backing ext4 filesystem; there is no physical network RTT, packet loss, NFS server restart, or cross-machine failover. Treat its numbers as relative evidence, and use a production-like NFS/CephFS endpoint for final acceptance.
