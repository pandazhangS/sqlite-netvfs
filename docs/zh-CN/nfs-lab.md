# 复现 NFSv4.2 实验环境（单主机，Docker）

[English](../nfs-lab.md) | **简体中文**

我们的真实 NFS 测量使用一台 Ubuntu 主机上的特权容器搭建 NFSv4.2 服务端与客户端（宿主机无 root、无外部 NFS 服务器）。容器共享宿主机内核，`nfs`/`nfsd` 模块来自宿主机 `/lib/modules`；每个客户端容器拥有独立网络命名空间，因此两个客户端表现为两个独立的 NFS 客户端。

> 范围：本页复现最初的单主机回环实验环境。跨节点 k3s NFSv4.2/NFSv3 PVC 验证（含真实 OpenClaw Gateway 与 Rust sidecar）见 [`validation-report.md`](validation-report.md) §12、[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 与 [`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §22；部署清单见 [`pvc-guide.md`](pvc-guide.md) 与 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)。

## 1. 构建镜像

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

## 2. 启动服务端 + 两个客户端

```bash
export LAB_ROOT=$HOME/sqlite-verify          # 按需调整为主机上仓库所在位置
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

说明：

- 如果容器内 `modprobe nfs`/`nfsd` 失败，挂载宿主机 `/lib/modules:/lib/modules:ro`（容器需要与 `uname -r` 匹配的模块文件）。
- `/etc/exports` 中的 `sync` 强制服务端在 ACK 前完成稳定写，这正是持久性/崩溃测试需要的语义。
- 挂载参数变体：临时创建一个带 `vers=4.1` 或 `noac` 的客户端做对比（见 `validation-report.md` §7）。

## 3. 运行测试套件

脚本支持环境变量覆盖（`NETVFS_SO`、`NETVFS_RESULTS`、`NFS_BASE`），默认值对应客户端容器内的 `/work/netvfs.so`、`/work/results`、`/mnt/nfs`。

```bash
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_bench.py raw
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_bench.py single
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_bench.py multi
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_crash.py
docker exec nfs-client-1 python3 /work/nfs-scripts/nfs_quick.py v42 3

# 双客户端竞争/保护测试（使用容器名 nfs-client-1/2 与 ~/sqlite-verify/results）
bash "$LAB_ROOT/nfs-scripts/run_nfs_race.sh"
```

警告：双客户端测试会故意从两个容器写同一个数据库（DELETE、WAL、EXCLUSIVE 三种情况）来展示失败模式。只使用一次性测试文件。

## 4. 清理

```bash
docker rm -f nfs-server nfs-client-1 nfs-client-2 nfs-client-41 nfs-client-noac 2>/dev/null
docker network rm nfsnet
```

`nfs`/`nfsd` 内核模块会保留在宿主机上直到重启，无害。若环境要求卸载，请在所有导出不再挂载后按常规 `rmmod` 流程处理。

## 5. 本环境能复现与不能复现的内容

- 覆盖内核 NFSv4 服务端/客户端、文件锁、属性缓存与 `sync` 导出语义，走真实 NFS 协议路径。
- 运行在单主机、单块后端 ext4 上；没有物理网络 RTT、丢包、NFS 服务端重启或跨机故障切换。其数字只应作为相对证据，最终验收请使用接近生产的 NFS/CephFS 端点。
