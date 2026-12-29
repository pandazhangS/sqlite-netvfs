# 迁移 / 切换 / 回滚手册

[English](../migration-runbook.md) | **简体中文**

当你改变 SQLite 访问网络存储 PVC 的方式，或在本地盘、PVC、不同页大小之间迁移现有数据库时，按本清单执行。分两种情况：

- **配置切换**：数据库文件不变；只改 journal/synchronous/locking/扩展/批处理。
- **存储迁移**：把数据库文件搬到新的 PVC/文件系统（可能用新 `page_size` 重建）。

增量发布（TS `SnapshotApply` 门面或形态 B Rust `netvfs-sidecar`）增加第三种场景：live 库放在 Pod 本地热盘，把 `snapshot.db` + 页 patch 发布到 PVC。其 seed/run/restore/回滚步骤已并入下方阶段 2–4；部署 schema 与 Pod 前提见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 与 §4。

两种情况都要保留经过验证的备份和回滚点。

## 阶段 0 — 预检

```bash
# 数据库实际位于哪里？
findmnt -T /data/app.db -o TARGET,SOURCE,FSTYPE,OPTIONS
stat -f -c 'f_type=0x%t f_bsize=%S' /data/app.db
mount | grep -Ei 'nfs|cifs|smb|fuse|ceph'

# SQLite 版本/运行时与扩展支持（netvfs 要求 ENABLE_LOAD_EXTENSION）
python3 - <<'PY'
import sqlite3
c = sqlite3.connect(":memory:")
print("sqlite", sqlite3.sqlite_version, "load_ext", hasattr(c, "enable_load_extension"))
PY

# 现有数据库：大小、journal 模式、quick/integrity 检查、旁文件
python3 examples/openclaw-migration/tools/openclaw_preflight.py /data/app.db --full

# 空闲空间：>= 2× 数据库大小 + 快照留存；形态 B 的 seed 还需要约 2× 临时空间
# （421 MB 库 → 约 843 MB），因为会在 durableDir 写临时副本
df -h /data /backup
```

记录：

- 存储类型与挂载参数（`vers`、`hard/soft`、`timeo/retrans`、缓存、`noac`、`nolock`）。
- 单写者证明：K8s `replicas: 1` + `strategy: Recreate`；运行时没有 CronJob/doctor/CLI 写入；新 Pod 启动前先排空旧 Pod。
- 基线指标：commit p50/p95/p99、TPS、busy/IO 错误、旁文件/journal 峰值、磁盘字节数；若已接入 netvfs，记录 `netvfs_stats()` 的每事务 `syncs`/`opens`/`deletes`/`write_bytes`。
- 增量同步方案：形态 A 嵌入式门面（单属主门面）或形态 B Rust sidecar + 普通 SQLite 应用；`localPath` 在 `emptyDir`、`durableDir` 在 PVC，租约 TTL / tick / flush 间隔，sidecar 终止方式（K8s 1.29+ 原生 sidecar，或普通容器配 `--drain-timeout-ms` / `--drain-quiet-ms` / `--finish-timeout-ms` + `preStop: ctl drain`），恢复顺序（停应用 → 确认 sidecar 已停或 `ctl stop` → `restore` → 启应用），RPO 目标。
- 回滚方案：备份路径、sha256、恢复命令、允许的维护窗口、验收阈值。

注意：250 ms 全量快照的本地热库方案，RPO 按“快照间隔 + 快照拷贝耗时”估算（实测 250 ms 等待 + 均值 43.5 ms / 最大 56.6 ms，最坏观测 ≤307 ms）。增量发布（SnapshotApply / Rust sidecar）的 RPO = 最后已发布 patch + 最多一个 flush 窗口（默认 100 ms）+ tick，并配合 pending patch 重放；sidecar 停机期间已从 WAL checkpoint/unlink 的帧无法恢复。

## 阶段 1 — 预发验证

1. 把生产快照复制到目标文件系统/配置（一致性副本的制作见阶段 2）。
2. 在目标运行时验证扩展：
   ```bash
   sha256sum netvfs.so
   # 仓库内构建：          6dda4664430be5157f9d8073512c8e1b6e5e8c2e50a5d3c4221ca736d30ac991
   # v0.2.5 发布资产：     c0df435acf2c890f93e01e8c2741a3a0cb05632fc5e569c2cc5c2cf6d71bea5e
   # Release CI 重建会因 build-id 不同；release 安装以随附 SHA256SUMS 为准
   sha256sum sidecar/netvfs-sidecar
   # 形态 B v0.2.5 发布资产 netvfs-sidecar-0.1.0-linux-x86_64：
   # c0f629876841562516d3a5b721992acf4d287a007f177ad07e30d83e86379781
   # v0.2.6 及之后：以各 release 随附的 SHA256SUMS 为准
   make test && make test-vfs-features
   ```
3. 在目标存储上实测，不要只依赖注入延迟：
   - `scripts/bench.py` — 没有真实端点时的模拟矩阵；
   - `scripts/nfs_bench.py` / `scripts/nfs_quick.py` — 在挂载了 `/mnt/nfs` 的 NFS 客户端容器内运行（见 `nfs-lab.md`）；
   - `scripts/crash.py`、`scripts/crash_multi.py`、`scripts/nfs_crash.py` — 进程崩溃恢复；
   - `scripts/snapshot.py` — 本地热库 + 在线快照原型；
   - `node bench/incremental-sync-stability.ts --out bench/results/incremental-stability-local.json` — 7 个场景 × 2 种增量实现；
   - `cd sidecar && cargo test` 与 `node sidecar/test/node-interop.ts` — Rust sidecar 协议、恢复、WAL unlink 与 Node 互通。
4. 根据数据从 `pvc-guide.md` 选择 PRAGMA/批处理；记录选定配置和预期数值。
5. 对 OpenClaw，还要运行 `examples/openclaw-migration/README.md` 中对应版本的检查（`openclaw doctor --full-integrity-check`、`--session-sqlite inspect --session-sqlite-all-agents`，以及 `examples/openclaw-migration/tools/openclaw_gateway_ws_probe.mjs` 覆盖 `health`/`sessions.list`/`chat.history` 与冷重启）。

## 阶段 2 — 数据迁移（搬迁文件/存储时）

1. **停写**：停止应用/Gateway 与所有写入者（缩到 0 / 停服务；停掉 CLI/doctor/cron）。确认没有打开的句柄：
   ```bash
   fuser -v /data/app.db /data/app.db-wal /data/app.db-shm 2>/dev/null || true
   ```
2. **干净的关闭状态**：
   ```sql
   PRAGMA wal_checkpoint(TRUNCATE);   -- 如果是 WAL
   PRAGMA integrity_check;            -- 拷贝前必须返回 ok
   ```
3. **一致性备份 / 目标副本**：
   - 单文件备份：
     ```sql
     VACUUM INTO '/backup/app-YYYYMMDD.db';
     ```
     `VACUUM INTO` 要求 SQLite ≥3.27，可在 live 连接上执行，生成不带旁文件的单文件。对目标执行 `PRAGMA integrity_check`。
   - 离线 backup-API 拷贝（推荐用于批量迁移）：
     ```bash
     python3 examples/openclaw-migration/tools/openclaw_migrate.py \
       --src /data --dst /mnt/new-pvc/data --full-integrity
     ```
     该工具执行 checkpoint、校验、用在线 backup API 写入目标临时文件、设为干净的单文件 journal 模式、`fsync`、原子 rename、对目录 `fsync`、再次校验完整性与逐表行数，并写 sha256 manifest。
   - **不要**手工复制 `-wal`/`-shm`，也不要跳过 checkpoint/backup 直接复制 live 数据库。
4. **修改页大小**（仅当压测证明值得）：新建空目标库，在创建 schema **之前**设置 `PRAGMA page_size=...`，再用 `VACUUM INTO` 或 backup API 迁移。不要在已有 WAL 库上原地改页大小。
5. **在目标文件系统上原子发布**：
   - 写入同目录临时路径，
   - `fsync` 临时文件，
   - `rename` 到最终文件名，
   - `fsync` 所在目录，
   - 确认没有残留的目标 `-wal`/`-shm`/`-journal` 旁文件。
6. **增量发布接入（形态 A / 形态 B）**：
   - **形态 B（推荐用于真实 OpenClaw 等普通 SQLite 应用）**：停止应用并 checkpoint；在 PVC 上创建 `durableDir`，用一致性快照 seed：
     `netvfs-sidecar seed --snapshot /hot/.../db --durable-dir /pvc/.../durable --page-size 4096`
     （`seed` 需要约 2× 库大小的临时空间，且源 `-wal` 非空会告警，所以先 checkpoint。）部署应用（只挂 `/hot`，绝不挂 PVC）与 sidecar（挂 `/pvc`，运行 `netvfs-sidecar run --durable-dir /pvc/.../durable --wal-path /hot/.../db-wal --control unix:/var/run/nv/sidecar.sock --ttl-ms 10000 --tick-interval-ms 20 --flush-interval-ms 100`）。启动应用前等待 `netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock --expect-unfenced status` 成功；sidecar 必须在 SQLite checkpoint 或 unlink WAL 前运行。优先使用 K8s 1.29+ 原生 sidecar（在应用之后终止）；普通容器配置 `run --drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` 并用相同预算的 `preStop: ctl ... drain`，且 `terminationGracePeriodSeconds` 大于 drain + finish + 余量。`ctl stop` 会同步执行最终排空/flush 与租约释放；恢复顺序为停应用 → 确认 sidecar 已停或 `ctl stop` → `restore` → 启应用。多库应用（如 OpenClaw）使用多 agent 模式（`run --agents-root /hot/state/agents --durable-root /pvc/agent-durable`；默认同时管理全局 `state/openclaw.sqlite`，映射到 `<durable-root>/.state/openclaw.sqlite`，可用 `--state-db`/`--no-state-db` 调整）：启动时自动恢复本地缺失的 durable 库，并对新发现的本地库自动 seed，所以 `/hot` 与 durable 均为空的全新 Pod 无需预先 `seed`。单库 `run` 在本地库于启动时已存在时也会自动 bootstrap 空 durable（`--local-db` 可覆盖路径）；本地库在运行期才出现时请重启 sidecar 或改用多 agent 模式。
   - **形态 A（嵌入式 TS 门面）**：用 `openOpenClawSnapshotApplyDatabaseSync` / `SnapshotApplyDatabase` 对空 `durableDir` 打开本地热库（bootstrap 写 `snapshot.db` 与 `state.json{seq:0}`），或用驱动 seed durable 后重开。所有数据库访问必须经单一属主门面；真实 OpenClaw 会由多个 worker 线程/子进程打开，应使用形态 B（嵌入式形态 A 失败见[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.3）。
   - 部署 `replicas: 1` + `strategy: Recreate`，每个 `durableDir` 单租约属主。首次发布后校验 `state.json.seq` 推进、`patches/` 只留最新 patch、`snapshot.db` 的 `PRAGMA integrity_check` 返回 `ok`。
7. **校验目标**：
   ```sql
   PRAGMA integrity_check;  -- ok
   PRAGMA quick_check;      -- ok
   PRAGMA journal_mode;     -- 与计划一致
   PRAGMA page_size;
   -- 对比源库的表行数 / 关键聚合值
   ```
   然后用应用对目标做一次写/读/删冒烟测试。

## 阶段 3 — 切换

1. 停旧实例，启动新实例（仅单写者）。
2. 前 10–30 分钟观察：
   - 应用：commit p50/p95/p99、TPS、重试/错误（`SQLITE_BUSY`、`SQLITE_IOERR`）；
   - netvfs（若启用）：每事务的 `netvfs_stats()` 增量（`syncs`、`sync_fsync`、`sync_syncfs`、`opens`、`deletes`、`write_bytes`），与阶段 0/1 预期对比；
   - 增量同步（若启用）：发布者状态（`ctl status` / `stats()`）：`fenced` 为 false、`state.seq` 推进、`staged_*` 清零、租约续期、`patches/` 只留最新 patch、`state.json` 年龄、sidecar/worker 日志（`publish_failed`、`renew_failed`）、定期对 `snapshot.db` 做 `PRAGMA quick_check`；对 `ERR_FENCED`、`ERR_SYNC_STALE`、`SQLITE_IOERR_DATA` 告警；
   - 系统：磁盘空间、NFS/RBD 延迟、journal/WAL 峰值、checkpoint 耗时、快照任务成功与滞后；
   - 数据：读写冒烟，可选对快照副本执行 `PRAGMA integrity_check`。
3. 上线规则：
   - RWX/NFS：绝不让 replicas >1，也不要对同一数据库用 RollingUpdate。
   - RWO：新节点挂载前必须完全 fencing/停止旧节点；确认卷已卸载。
   - 增量同步：绝不对同一 `durableDir` 运行两个发布者（门面 + sidecar，或两个 Pod）；形态 B 应用不得挂载 PVC；`terminationGracePeriodSeconds` 必须大于 drain 超时 + 收尾预算 + 余量；使用 K8s 1.29+ 原生 sidecar 顺序，普通容器则用 `preStop: ctl drain` 并配 `--drain-timeout-ms` / `--drain-quiet-ms` / `--finish-timeout-ms`（仅 `ctl stop` 可能与应用的优雅关闭写入竞争）。
   - 任一验收阈值失败（完整性错误、错误率上升、p99 退化、快照失败）→ 回滚。

### 原生裸库 ↔ SnapshotApply 部署切换

`SnapshotApply` 边车模式使用 `durableDbPath: "../state.db"` 直接接管原生 `/pvc/state/state.db`，sidecar 元数据写入 `/pvc/state/.snapshot-apply`。切换约束：

- **单副本 + Recreate**：同一 Deployment 始终 `replicas: 1`、`strategy.type: Recreate`，旧 Pod 完全退出后才允许新 Pod 写入；原生与 SnapshotApply 不能同时运行（原生进程不读取 `owner.json`）。切换代码路径时改同一 Deployment 模板并 apply，或先把旧 Deployment 缩到 0 并等待 Pod 彻底终止。
- **干净退出**：`openOpenClawSnapshotApplyDatabaseSync` 默认开启 `shutdownSignals`，收到 `SIGTERM`/`SIGINT` 时同步 `close()`：冲刷剩余 patch、更新 `state.json`、写对齐标记并释放租约；设置 `terminationGracePeriodSeconds`（示例 30s）留出时间。自定义启动流程时确保退出前显式调用 `close()`。
- **切回原生前校验**：在 apply 原生 Deployment 之前，用一次性 Job 或其他 preflight 运行 `assertCleanSnapshotApplyHandoff({ durableDir: "/pvc/state/.snapshot-apply", durableDbPath: "../state.db" })`。存在 pending patch、活跃租约、SQLite sidecar（`-wal`/`-shm`/`-journal`），或快照内容身份与 `state.json` 不一致时都会抛 `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`；此时不要启动原生，先重启 SnapshotApply 完成恢复或从备份恢复。不要把该检查放进长期运行的原生 Pod 模板：原生写入会改变快照内容身份，PERSIST/WAL 连接还可能留下 `-journal`/`-wal` sidecar，无条件 initContainer 会阻塞后续原生 Pod 重启。
- **崩溃与冲突**：SnapshotApply 带 pending patch 重启时，如果快照内容身份与 `state.json` 记录不一致，或检测/恢复了 SQLite sidecar（`-wal`/`-shm`/`-journal`），会抛 `ERR_DURABLE_SNAPSHOT_MODIFIED` 并拒绝重放。这覆盖了不改变主库大小、change counter 与头部哈希的纯数据 WAL 提交；无 pending patch 时正常刷新身份（包括 WAL 恢复后的 mtime/ctime stat 变化）并接管原生写入。`examples/k8s/snapshot-apply-switch.yaml` 给出最小 Deployment 模板。

## 阶段 4 — 回滚

1. 停止新实例（防止双写）。
2. 用阶段 0/2 的备份恢复到原位置：临时文件 + `fsync` + 原子 `rename` + 目录 `fsync`；恢复单文件快照时删除残留旁文件。
   - **仅配置切换**：回退 PRAGMA/配置/扩展加载并重启。
   - **存储迁移**：如需保留切换后写入新库的数据，先恢复这部分；否则接受迁移窗口内的数据丢失。
   - **增量发布回滚**：停止应用，再停止发布者（形态 B 用 `ctl stop`，同步完成排空/flush 与租约释放；形态 A 用 `close()`），避免发布仍在进行。重放 pending patch 并恢复/校验 `snapshot.db`（形态 B 用 `netvfs-sidecar restore --durable-dir /pvc/.../durable --target /hot/.../db`，然后 `PRAGMA integrity_check`）。`snapshot.db` 本身就是普通 SQLite 文件：停止写者并重放 pending patch 后可直接作为回滚/旧形态数据库。删除残留 `-wal`/`-shm`；若回退到 NFS 上直连 live SQLite，改为 `journal_mode=DELETE` 并删除陈旧 `-shm`（见[`validation-openclaw-sidecar.md`](validation-openclaw-sidecar.md) §18.2）。尚未发布到 durable 的写入会丢失（flush 窗口）。
3. 启动旧配置，执行 `PRAGMA integrity_check`、行数/聚合对比、业务冒烟测试。
4. 记录实际观测到的 RPO/RTO 与回滚原因。

## 阶段 5 — 稳态验证

- 监控：commit 延迟、busy/IO 错误、`netvfs_stats()` 每事务 sync 次数/写放大、journal/WAL 峰值、checkpoint 耗时、快照年龄/大小、空闲空间；增量发布者的 `state.json.seq` 推进速度、`patches/` 留存、租约续期、`snapshot.db` 完整性、sidecar/worker 事件，以及启用 `page_checksum=1` 时的 `page_checks` 计数。
- 定期检查：低峰时在快照副本上执行 `PRAGMA integrity_check`；定期做恢复演练（形态 B：停应用 → `restore` → 启应用；形态 A：`close()`/重开恢复路径）。
- 变更纪律：`page_size` 只能通过迁移修改；修改 `journal_mode`/`synchronous`/`locking_mode`/`group`/`window_us` 需要预发压测 + 崩溃测试；修改发布者 flush/tick/租约/`max_delta_bytes` 或启用 `page_checksum` 需要预发压测、崩溃测试（pending patch 重放、正常关闭 WAL unlink）与恢复演练；任何多写者改动都必须先证明 fencing。
