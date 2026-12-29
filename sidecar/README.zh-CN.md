# netvfs-sidecar（Rust 发布 sidecar）

sqlite-netvfs SnapshotApply 增量同步的原生发布 sidecar（[`docs/zh-CN/incremental-sync-pod-integration.md`](../docs/zh-CN/incremental-sync-pod-integration.md) §1.3 的形态 B）。它不依赖 Node.js，写出的磁盘协议与 TypeScript 驱动（`drivers/ts-sqlite/src/deltastream/`）逐字节一致：

- 应用继续写本地热 SQLite 库（`WAL`，通常放 `emptyDir`）；
- sidecar 独占租约与 PVC 上的 `durableDir`，tail `<db>-wal`，把增量应用到 `snapshot.db` 并推进 `state.json`；
- sidecar 在应用运行期间不改动本地热库，应用不需要包装器或 N-API addon；
- 单库模式用 `--durable-dir/--wal-path`，durable 为空且本地热库存在时启动自动 bootstrap（`--local-db` 可覆盖推导路径）；OpenClaw 多 agent 模式用 `--agents-root/--durable-root`，运行期递归发现新库（含 subagent 动态创建的库），并自动管理全局 `state/openclaw.sqlite`（映射到 `<durable-root>/.state/openclaw.sqlite`；`--state-db` 覆盖、`--no-state-db` 关闭），自动 seed、恢复缺失本地库，并对全部受管库聚合出同步门禁；
- `--gate-listen` 提供 HTTP `/ready`（200/503）与 `/live`（始终 200），供主容器 readiness 与 sidecar liveness 使用；`ctl ping`/`ctl gate` 不取 publisher 锁；
- `downgrade` 子命令（内嵌 SQLite，无需 Python）离线把 SQLite 库或整个数据目录从 WAL 转回 rollback `DELETE` 模式，用于降级回 NFS 默认的 OpenClaw 部署；
- 可选 S3 / S3-compatible durable 后端已在非默认 Cargo feature `s3`（`--features s3`）下实现；上述 PVC `durableDir` 协议仍为默认。设计、防御边界、实现说明与 k3s MinIO 验证实验见 [`../docs/zh-CN/s3-object-store.md`](../docs/zh-CN/s3-object-store.md)、[`../examples/k8s/s3-minio-k3s.yaml`](../examples/k8s/s3-minio-k3s.yaml) 与 [`../scripts/s3-k3s-check.sh`](../scripts/s3-k3s-check.sh)。

英文说明见 [`README.md`](README.md)。

## Rust 版本与构建

| 项目 | 取值 |
|---|---|
| Edition | 2021 |
| MSRV | 默认构建为 `Cargo.toml` 中 `rust-version = "1.71"`（依赖链 `serde_json` → `zmij` 要求 1.71；`Cargo.lock` 为 v3 格式）；可选 `s3` feature 固定 OpenDAL `=0.52.0`，要求 Rust 1.75+ |
| 已验证工具链 | `rustc 1.71.0`（默认/MSRV，Ubuntu 24.04 + vendored 依赖）、`rustc 1.94.0`（本地 Windows；默认与 `--features s3` 均通过编译检查）、`rustc 1.98.0`（远程 Ubuntu 24.04） |
| 依赖 | 默认：`serde 1` + `serde_json 1` + `rusqlite 0.31`（`bundled`，内嵌 SQLite amalgamation，供 `downgrade` 使用；提交 `Cargo.lock`）；`--features s3` 额外引入 OpenDAL 0.52（`services-s3` + `executors-tokio`，不用默认特性）、tokio、sha2 与 reqwest（rustls） |
| Release 二进制 | `netvfs-sidecar 0.1.0`，Ubuntu 24.04 x86_64 glibc（≥ 2.34）；内嵌 bundled SQLite 后体积大于早期未内嵌时的约 1.1 MiB。Release `v0.2.5` 及之后以 `netvfs-sidecar-0.1.0-linux-x86_64` 资产发布（发布流程先跑 `cargo test --locked` 再构建；release 构建启用 `--features s3`）；也可用 `cargo build --release` 或 `docker build` 本地构建（构建阶段需要 C 编译器，`rust:1.98-slim-bookworm` 已包含）。 |

```bash
cd sidecar
cargo test                 # Windows 64 项，Linux 75 项（unix socket/SIGTERM 测试仅 cfg(unix)）
cargo build --release      # target/release/netvfs-sidecar（仅 PVC 默认配置）
cargo build --release --features s3   # 包含可选 S3 durable 后端
cargo check --locked --features s3    # CI 的 S3 feature 编译检查
docker build -t netvfs-sidecar:0.1.0 .   # rust:1.98-slim-bookworm 构建阶段（--features s3）→ debian:bookworm-slim 运行
cd .. && node sidecar/test/node-interop.ts   # 需先执行 cargo build（debug 二进制）
```

Node 24 互通结果：`{"ok":true,"flow":"sidecar-node-interop","seq":5,"db_size":16384,"page_size":4096,"patch_files":["patch-00000005.dsp"],"lease_released":true,"checkpoints_verified":5}`。

测试构成：`tests/golden.rs`（7，跨语言 fixtures，`testdata/` 由 TS 实现生成）、`tests/lease.rs`（7 Windows / 8 Linux）、`tests/publisher.rs`（14）、`tests/control_tcp.rs`（2）、`tests/control_unix.rs`（0 Windows / 2 Linux）、`tests/restore.rs`（2）、`tests/ctl_cli.rs`（6 Windows / 7 Linux）、`tests/shutdown.rs`（0 Windows / 5 Linux：`ctl stop` 最终 flush 并释放租约、SIGTERM 最终 flush、SIGTERM + drain-timeout、`ctl drain` quiet 与 timeout）、`tests/wal_unlink.rs`（0 Windows / 2 Linux）、`tests/gate.rs`（7：零库/零写入保持 open、WAL 未读与 flush 后恢复、发布停滞计 staged、多库聚合、stale WAL 尾帧与复用帧槽、fence、ping/live 锁隔离）、`tests/dynamic_agents.rs`（4：多 agent 动态发现与缺失本地库恢复、仅 codex-home 嵌套库、全新 OpenClaw `state/openclaw.sqlite` 自动发现与恢复、`--state-db`/`--no-state-db` 与启动 seed）、`tests/single_bootstrap.rs`（3：空 durable 从本地库自动 bootstrap、缺失本地库失败且不遗留租约、`--local-db` 覆盖）、`tests/resync.rs`（5：WAL 链重置/截断/删除后的 ReSync、VACUUM 收缩、缺失/空库跳过、直接页 diff）、`tests/downgrade.rs`（4：WAL 库 checkpoint 后转 DELETE 并保留行、目录递归/跳过非 SQLite/`--dry-run`、非法与缺失路径、CLI JSON 与退出码），另加 3 项库单元测试。

Dockerfile 在 `rust:1.98-slim-bookworm` 中执行 `cargo build --release --locked --features s3`（镜像包含 S3 后端），运行镜像为 `debian:bookworm-slim`，只包含 `/usr/local/bin/netvfs-sidecar`；`ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]`，Kubernetes `args` 直接写子命令（`run`、`ctl` 等）。`.dockerignore` 排除 `target/`、测试与 fixtures。

## 可选 S3 durable 后端

用 `--features s3` 构建（要求 Rust 1.75+；默认构建保持 Rust 1.71）后启用 `seed`/`run`/`restore --s3-url` 与多 agent `run --s3-root`。S3 模式保存不可变 `.dsp` patch/快照对象、条件写提交点 `state.json` 与条件写根 `lease.json`。启动时探测 `If-None-Match: *`、`If-Match`、range 读取与 list 能力；不满足条件写的端点会 fail closed 拒绝启动。凭据来自环境变量或 workload identity（`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN` 等；不使用命令行明文）。S3 参数见 `netvfs-sidecar --help`，协议与防御边界见 [`../docs/zh-CN/s3-object-store.md`](../docs/zh-CN/s3-object-store.md)，低成本 k3s MinIO 验证实验见 [`../examples/k8s/s3-minio-k3s.yaml`](../examples/k8s/s3-minio-k3s.yaml) 与 [`../scripts/s3-k3s-check.sh`](../scripts/s3-k3s-check.sh)。

## 磁盘协议（与 TS 驱动逐字节兼容）

```text
durableDir/
├─ snapshot.db                 物化 SQLite 快照（单文件）
├─ patches/patch-NNNNNNNN.dsp  页增量，每次发布后只保留最新 1 个
├─ state.json                  {"seq", "db_size", "page_size", "updated_at"}
├─ policy.json                 {"schema":1, "updated_at", "reason", "policy":{...}}
├─ owner.json                  租约属主（token, epoch, hostname, pid, boot_id, pid_ns, 时间）
└─ leases/claim-<epoch>        独占创建的纪元声明（token + 换行，fsync）
```

- **`.dsp` 布局**：32 字节头（`DSDELTA1`、u32 LE version=1、page_size、page_count、reserved=0、u64 LE db_size），按 pgno 升序的 `u32 LE pgno + page[page_size]`，末尾 u32 LE **CRC-32（IEEE 802.3 / zlib）**，覆盖前面所有字节。注意这是 IEEE CRC-32，与 `netvfs.so` 页校验使用的 CRC32C 不是同一个算法。
- **发布顺序**：`verifyFence` → 原子写 `patch-NNNNNNNN.dsp` → 应用到 `snapshot.db`（`pwrite`、`set_len(db_size)`、`fsync`）→ 原子写 `state.json`（字段序 `seq, db_size, page_size, updated_at`）→ 清理旧 patch（保留最新 1 个）→ 清空 staged。原子写 = 临时文件 + fsync + rename + 父目录 fsync。
- **租约**：`owner.json` + `leases/claim-<epoch>`；`epoch` 跳过所有已存在的 claim/manifest/rev/owner epoch。同一进程域（hostname + boot_id + pid_ns）内死 PID 立即回收；跨域需等租约到期（`--wait-lease-ms` 默认 `ttl + 2000`）或用 `--takeover` 接管。续期间隔 `max(200, ttl/3)` ms；只有 token + epoch 都匹配才删除 `owner.json`。fence 原因：`owner_missing`、`owner_changed`、`lease_expired`。
- **WAL 捕获与 ReSync**：复刻 TS `captureWalChanges`——pending 帧跨提交保留，只有完整提交帧进入发布集，limits 在提交边界检查，salt 变化重置链（`chain_resets`），硬扫描上限 16,000,000 帧。启动（首次 capture）以及检测到 WAL 链重置/截断/消失（包括 checkpoint 后 WAL 被复用或删除）时，sidecar 会把本地热库主文件与 `snapshot.db` 做页级 diff（`resync`），把 checkpoint 进主库但侧车尚未发布的页补进发布集，并用本地库的真实文件大小推进 `db_size`（允许 VACUUM 收缩）。若扫描期间本地库发生变化（`mtime`/大小/头页变化），本轮放弃并在下一次 tick 重试，`resync_pending` 会计入 pending 字节与 gate。计数：`resyncs`、`resync_pages`。
- **进程正常退出时 WAL 被删除（Node/SQLite 关闭）**：Unix 上 sidecar 在两次 tick 之间保持 `-wal` 文件描述符打开。最后一个 SQLite 连接关闭时会把 WAL checkpoint 进主库并 unlink `-wal`；sidecar 发现路径消失或 inode（`dev`/`ino`）变化后，先把已打开但已 unlink 的 inode 中剩余已提交帧全部读出并暂存，再释放该 fd；随后同路径新建的 WAL 因 salt 不同按 chain reset 处理。非 Unix 平台仍每次 tick 重新 open，两次 tick 之间被提交又删除的帧由下一次捕获的 WAL 重置检测触发主库页级 ReSync 补齐。
- **恢复**：`run`（及 `restore`）开始前把 `seq > state.seq` 的 `patch-NNNNNNNN.dsp` 重放到 `snapshot.db` 并清理旧 patch。
- **策略**：`DEFAULT ← 持久化 policy.json ← CLI 参数`。`local_storage_limit_bytes` 为协议兼容而持久化并在 `policy.json`/`status` 中展示，sidecar 本身不强制执行（本地卷由应用侧负责）。

## CLI

```text
netvfs-sidecar seed --durable-dir DIR --snapshot FILE [--page-size N] [--flush-interval-ms N --max-pages N --max-bytes N --local-limit N]

netvfs-sidecar run --durable-dir DIR --wal-path FILE [options]
  --snapshot-path FILE --patches-dir DIR --state-path FILE
  --local-db FILE           durable 为空时用于 bootstrap 的本地热库（默认由
                            --wal-path 去掉 -wal 推导；复制后继续捕获 WAL 帧）
  --control ADDR            默认 tcp:127.0.0.1:0（或 unix:/path）
  --ttl-ms N                默认 10000（最小 1000）
  --wait-lease-ms N         默认 ttl + 2000
  --lease-token TOKEN --takeover --no-recover
  --tick-interval-ms N      默认 20（最小 5） --no-auto
  --drain-timeout-ms N      Unix SIGTERM/SIGINT 后继续发布的上限 ms，供应用写完；
                            0 = 只做最终 flush（默认 0）
  --drain-quiet-ms N        WAL 缺失/0 字节且 N ms 无活动后提前结束排空（默认 1000）
  --finish-timeout-ms N     排空后最终 flush/回复/租约释放的收尾预算（默认 5000）
  --flush-interval-ms N --max-pages N --max-bytes N --local-limit N
  --sync-stall-timeout-ms N   staged/未读 WAL 字节连续未同步超过 N ms 后关闭门禁（默认 30000）
  --gate-listen ADDR          提供 GET /ready（200/503）与 GET /live（200）HTTP 服务

netvfs-sidecar run --agents-root DIR --durable-root DIR [options]
  OpenClaw 多 agent 模式：递归发现 DIR 下所有 .sqlite/.db（含运行期由
  subagent 动态创建的库），并管理全局 state/openclaw.sqlite（默认当 DIR
  名为 agents 时为 DIR/../state/openclaw.sqlite），首次发现自动 seed，
  启动时恢复缺失本地库，门禁聚合所有受管库；支持上面的选项，但不支持
  --durable-dir、--wal-path、--snapshot-path、--patches-dir、--state-path。
  --discover-interval-ms N  控制动态发现间隔（默认 100，最小 5）
  --state-db PATH           指定全局 state DB（默认自动推导）
  --no-state-db             关闭全局 state DB 管理

netvfs-sidecar restore --durable-dir DIR --target FILE [--ttl-ms N --wait-lease-ms N --lease-token TOKEN --takeover --no-recover]

netvfs-sidecar ctl --control ADDR [--timeout-ms N] [--expect-unfenced]
  [--require-gate] [--drain-timeout-ms N --drain-quiet-ms N --finish-timeout-ms N]
  [COMMAND]                 COMMAND: status | ping | gate | flush | pause | resume | stop | drain

netvfs-sidecar downgrade PATH [PATH ...] [--dry-run] [--full-integrity]
  降级命令：把 SQLite 文件或目录树（递归扫描 *.db/*.sqlite/*.sqlite3，按
  SQLite 文件头过滤）转回 rollback journal_mode=DELETE。先停 sidecar 与所有
  写者。每个库依次 checkpoint/TRUNCATE WAL、切 PRAGMA journal_mode=DELETE、
  执行 quick_check（--full-integrity 用 integrity_check）、删除空的
  -wal/-shm/-journal、fsync 并校验文件头读写版本为 (1, 1)。输出单个 JSON
  报告；--dry-run 只报告当前 journal_mode、头版本与旁文件，不改文件。
```

典型流程：

```bash
# 0. 先 checkpoint 数据库（无写入进程），再 seed 到 durableDir
netvfs-sidecar seed --snapshot /hot/state/agents/main/agent/openclaw-agent.sqlite \
  --durable-dir /pvc/agent-durable --page-size 4096

# 1. 启动 sidecar（独立容器或 exec），再启动应用
netvfs-sidecar run --durable-dir /pvc/agent-durable \
  --wal-path /hot/state/agents/main/agent/openclaw-agent.sqlite-wal \
  --control unix:/var/run/nv/sidecar.sock --ttl-ms 10000 --flush-interval-ms 100

# 1b. OpenClaw 多 agent 模式（推荐：覆盖全局 state、main/helper/subagent 动态建库）
netvfs-sidecar run --agents-root /hot/state/agents --durable-root /pvc/agent-durable \
  --control unix:/var/run/nv/sidecar.sock --gate-listen 0.0.0.0:19090 \
  --sync-stall-timeout-ms 30000 --discover-interval-ms 200
# 全局 state DB 自动映射到 /pvc/agent-durable/.state/openclaw.sqlite；
# 可用 --state-db PATH 覆盖，--no-state-db 关闭

# 2. 观测与控制
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock --expect-unfenced status
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock --require-gate ping
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock gate
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock flush
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock stop   # 最终排空/flush + 释放租约
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock --drain-timeout-ms=12000 \
  --drain-quiet-ms=1000 --finish-timeout-ms=5000 drain            # 有界等待应用关闭

# 3. 冷恢复（先停应用）
netvfs-sidecar restore --durable-dir /pvc/agent-durable \
  --target /hot/state/agents/main/agent/openclaw-agent.sqlite
```

`seed` 在源库有非空 `-wal` 时会告警（缺页）；先 checkpoint。单库 `run` 在 durable 尚无 `state.json`/`snapshot.db` 且本地库存在（默认由 `--wal-path` 去掉 `-wal` 推导，可用 `--local-db` 覆盖）时，会在获取租约前自动复制本地库为 `snapshot.db` 并输出 `seeded_durable_from_local` 事件；本地库缺失或不合法时直接失败且不遗留租约，durable 只有其中一个文件时拒绝覆盖。单库模式要求本地库在启动时已存在；若 sidecar 先于应用启动，请使用多 agent 模式，或在本地库写出后重启单库 sidecar。`restore` 校验快照大小与 `state.json` 一致、文件头是 SQLite，原子复制到 `--target`，删除 `<target>-wal` 与 `<target>-shm`，并释放租约。`ctl` 发送一行 JSON 命令并打印回复：`ok=true` 退出 0（带 `--expect-unfenced` 时还要求 `fenced!=true`，带 `--require-gate` 时还要求 `gate_open=true`），回复失败退出 1，用法/传输错误退出 2。

`stop` 与 `drain` 只在 sidecar 排空并 flush 全部已提交 WAL 帧且释放租约后才回复；回复包含 `flushed`、`final_flush_ok`、`released`、`fenced`、`state`，以及可选的 `last`/`error`。`drain` 会持续发布，直到 `--drain-timeout-ms` 到期，或 WAL 缺失/为空且连续 `--drain-quiet-ms` 无变化，然后收尾。对 `ctl drain`，请求默认 `--drain-timeout-ms=15000`、`--drain-quiet-ms=1000`；`--finish-timeout-ms` 会加到客户端等待时间上（默认客户端超时 = drain + finish + 2000 ms），服务端的收尾预算来自 `run`。最终 flush 会执行到底，不会被预算中途截断；硬边界是 `terminationGracePeriodSeconds`。Unix 上 SIGTERM/SIGINT 触发同样的收尾；`run` 的 `--drain-timeout-ms`（默认 0）可让信号路径先继续发布一段时间。

## 控制面

`tcp:host:port`（默认 `127.0.0.1:0` 随机端口，stdout 打印 `control_listening tcp:127.0.0.1:<port>`）或 `unix:/path`（Linux）上的按行 JSON 协议。命令：`status`、`ping`、`gate`、`flush`、`pause`、`resume`、`stop`、`drain`，每个请求返回一行 JSON。`run` 在 stderr 输出事件 JSON（`ready`、`recovered`、`publish_failed`、`renew_failed`、`signal`、`drain_complete`、`stopped`；单库自动 bootstrap 另有 `seeded_durable_from_local`；多 agent 模式另有 `seeded_new_agent_db`、`db_added`、`restored_missing_local`、`discover_failed`，`ready` 与 `status` 的库列表包含全局 `state/openclaw.sqlite`）。`status` 包含 `state`（`seq`、`db_size`、`page_size`、`updated_at`）、`fenced`/`fenced_reason`、`paused`、`draining`、`staged_*`、`counters`、`policy`、`wal_bytes`、`lease`（`epoch`、`expires_at_ms`、`ttl_ms`）与 `now_ms`；多 agent 模式另有 `db_count`、`databases[]`（每库含 `id`、`wal_path`、`durable_dir`、`state`、`gate`）与聚合 `gate`。单库时 `status` 同时把唯一库的字段提升到顶层以兼容旧调用方。`ping` 返回 `pid`、`heartbeat_age_ms`、`gate_open` 与完整 `gate`；`gate` 只返回门禁快照。`drain_complete` 含 `reason`（`quiet` 或 `timeout`）、`seq`、`wal_bytes`、`elapsed_ms`；`stopped` 含 `seq`、`fenced`、`flushed`、`final_flush_ok`、`released` 与 `counters`（多 agent 时为每库 `databases[]`）。

## 同步门禁（gate）

`--gate-listen ADDR` 启动一个只读 HTTP 服务：`GET /ready` 在门禁开启时返回 200、关闭时返回 503（JSON 含 `gate`），`GET /live` 始终返回 200（进程存活）。`ping`、`gate` 与 HTTP 探针读取无锁快照，不获取 publisher 锁，可在 NFS `fsync` 或发布阻塞时立即响应；`status` 会取 `Shared.dbs` 锁并刷新每库状态，适合人工排查，不适合做 liveness。

- **pending 定义**：每库 `pending_bytes = wal_unread_bytes + staged_bytes`。`wal_unread_bytes` 从捕获游标读取 WAL 帧头：帧 `pgno == 0` 或帧 salt 与 WAL 头 salt 不一致时视为 stale 尾帧，返回 0；否则返回 `wal_size - cursor`。`pending_wal_hint` 是 publisher 最近一次 tick 的捕获值，取两者最大值。`staged_bytes` 是已捕获但尚未发布到 `snapshot.db` 的页估算字节。SQLite `PASSIVE`/`RESTART` checkpoint 后 WAL 文件不截断，尾部会残留旧 salt 的 stale 帧；门禁不把这些帧算作未读数据。
- **窗口**：每库在 `pending_bytes > 0` 时记录 `unsynced_since_ms`，持续超过 `--sync-stall-timeout-ms`（默认 30000）后该库 `reason=sync_stalled` 且 `open=false`。`pending_bytes` 归零后计时清零并恢复 open。`fenced` 的库始终关闭。
- **聚合**：任一库关闭则聚合门禁关闭；聚合 `reason` 优先级为 `stopping`（收到 stop/drain）> `fenced` > `sync_stalled` > `pending` > `ok`。没有任何受管库或所有库 `pending_bytes == 0` 时保持 open（库尚未创建、空闲不误报）。
- **语义边界**：门禁是给 Kubernetes readiness/Service 端点用的同步就绪信号，让主容器 NotReady、从 Service 摘流量；它不会阻塞未修改应用进程内的本地写入。主容器 readiness 指向 sidecar 的 `/ready`，sidecar 自己的 liveness/readiness 用 `/live`（或 `ctl --require-gate ping`），不要用会取锁的 `status`。

## 多 agent 模式（OpenClaw）

`run --agents-root DIR --durable-root DIR` 面向 OpenClaw 的 `agents/` 目录（例如 `OPENCLAW_STATE_DIR/agents`）：

- **发现**：启动时与每 `--discover-interval-ms`（默认 100，最小 5）递归扫描 `DIR` 下深度 ≤ 8 的 `*.sqlite`/`*.db` 文件，校验 SQLite 文件头（`SQLite format 3\0`）后纳入管理。运行期新出现的库（如全新 Pod 启动时创建的全局 `state/openclaw.sqlite`、`openclaw agents add <id>` 热加载创建的 `codex-home/*.sqlite`，或首次 `chat.send` 创建的 `openclaw-agent.sqlite`/`thread_history_1.sqlite`）会在下一次扫描时自动 seed 并加入聚合门禁。
- **durable 映射**：legacy 布局 `agents/<id>/agent/openclaw-agent.sqlite` → id `<id>`、`<durable-root>/<id>`；其它嵌套路径（如 `agents/helper/agent/codex-home/state_5.sqlite`）→ id 为相对路径、`<durable-root>/.dbs/<relative-path>`；全局 `state/openclaw.sqlite` → id `state/openclaw.sqlite`、`<durable-root>/.state/openclaw.sqlite`。当 `--agents-root` 目录名为 `agents` 时自动管理 `DIR/../state/openclaw.sqlite`；可用 `--state-db PATH` 指定其它路径，或用 `--no-state-db` 关闭。
- **启动恢复**：遍历 durable 顶层 legacy 目录、`.dbs` 递归项与 `.state/openclaw.sqlite`；本地对应库不存在时自动从 durable 重放未完成 patch 并恢复（`restored_missing_local`），随后再打开本地库。`emptyDir` 重建后的 Pod 启动即自动恢复所有已持久化库（含全局 state 库）。
- **首次 seed**：本地库存在但 durable 尚无 `state.json`/`snapshot.db` 时复制当前主库文件为 `snapshot.db`（`seq=0`），随后从 WAL 头开始捕获仍在 WAL 中的已提交帧；durable 只有其中一个文件时视为不完整并报错/跳过。
- **范围**：多 agent 模式现在同时管理 `agents/` 下的库与全局 `state/openclaw.sqlite`；`openclaw.json` 等配置文件不在同步范围内。全局 state 在全新 Pod（`/hot` 与 durable 均为空、sidecar 先启动）下的发现、seed、发布和恢复已由 §25 的真实 OpenClaw 镜像端到端验证；旧部署可加 `--no-state-db` 保持原有范围。

## Kubernetes 部署（形态 B）

- `replicas: 1` + `Recreate`；只有 sidecar 挂载 PVC，应用与 sidecar 共享 `/hot` `emptyDir`；禁止第二个写者（驱动 facade、sidecar、doctor、CLI）访问同一 `durableDir`。
- OpenClaw 推荐用多 agent 模式（`--agents-root=/hot/state/agents --durable-root=/pvc/agent-durable`），覆盖 main/helper/subagent 动态创建的库；启动时自动恢复缺失的本地库，运行期自动 seed 新库。完整清单见 [`../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`](../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml)。
- **探针**：主容器 readiness 指向 sidecar 的 `--gate-listen` `/ready`（门禁关闭返回 503，主容器 NotReady、Pod 从 Service 摘流量）；sidecar 自身的 readiness/liveness 用 `/live`（始终 200），或用 `ctl --require-gate ping`。`status` 会取 publisher 锁，不要用于 liveness。门禁只影响探针/流量，不阻塞应用进程内的本地写入。
- 优先使用 Kubernetes 1.29+ 原生 sidecar（`initContainers` 且 `restartPolicy: Always`）。原生 sidecar 在所有主容器结束后才终止，因此应用会先完成优雅关闭期间的写入，sidecar 随后收到 SIGTERM；Unix 上 SIGTERM/SIGINT 会执行最终 WAL 排空、flush 与租约释放。
- 普通容器会同时收到 SIGTERM。仅在 `preStop` 调 `ctl stop` 可能让 sidecar 在应用仍处于优雅关闭写入期时提前退出，这些 WAL 帧会随 `emptyDir` 丢失（验证报告 §22.4 已复现）。普通容器需给 `run` 配 `--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000`，并在 `preStop` 用相同预算调 `ctl ... drain`；`terminationGracePeriodSeconds` 必须大于 drain 超时 + 收尾预算 + 余量（例如 30 s）。`ctl stop` 现在无论是 `preStop` 还是手动调用都会同步完成最终排空/flush 与租约释放；完全不调用时租约在 `ttl`（默认 10 s）后过期。
- 生产环境建议等 sidecar 监听并就绪后再放量给应用（或接受 sidecar 启动前应用写入的 WAL 在 sidecar 启动后被补采）。
- 恢复顺序：停应用 → 确认 sidecar 已停或调用 `ctl stop`（同步完成最终排空/flush 与租约释放）→ `restore` → 启动应用。Pod 重启后 `/hot` 为空：多 agent 模式启动时自动恢复 durable 中已有的库；单库模式用 `restore`，或用可信快照重新 `seed`（新的 `seed` 会令 `seq=0` 并覆盖 `snapshot.db`）。

```yaml
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 30          # ≥ 租约 ttl(10s) + flush 余量
      initContainers:
        - name: netvfs-sidecar                   # K8s 1.29+ 原生 sidecar：先启动、最后终止
          image: registry.example/netvfs-sidecar:0.1.0
          restartPolicy: Always
          args:
            - run
            - --agents-root=/hot/state/agents
            - --durable-root=/pvc/agent-durable
            - --control=unix:/var/run/nv/sidecar.sock
            - --gate-listen=0.0.0.0:19090
            - --sync-stall-timeout-ms=30000
            - --ttl-ms=10000
            - --tick-interval-ms=20
            - --discover-interval-ms=200
            - --flush-interval-ms=100
          ports:
            - { name: gate, containerPort: 19090 }
          resources:
            requests: { cpu: 50m, memory: 64Mi }   # 典型起始值，见下表
            limits: { cpu: "500m", memory: 256Mi }
          volumeMounts:
            - { name: hot, mountPath: /hot }
            - { name: hot-ctl, mountPath: /var/run/nv }
            - { name: durable, mountPath: /pvc }
          readinessProbe:
            httpGet: { path: /live, port: 19090 }
            periodSeconds: 2
            failureThreshold: 3
          livenessProbe:
            httpGet: { path: /live, port: 19090 }
            periodSeconds: 10
            failureThreshold: 3
      containers:
        - name: app
          command: ["openclaw", "gateway", "run", "--allow-unconfigured"]
          env:
            - { name: HOME, value: /hot/home }
            - { name: OPENCLAW_STATE_DIR, value: /hot/state }
          volumeMounts:
            - { name: hot, mountPath: /hot }
          readinessProbe:                        # 指向 sidecar 同步门禁；不要打开 durableDir
            httpGet: { path: /ready, port: 19090 }
            periodSeconds: 1
            timeoutSeconds: 2
            failureThreshold: 1
            successThreshold: 1
      volumes:
        - name: hot
          emptyDir: { sizeLimit: 2Gi }         # ≥ 本地库 + -wal/-shm 余量
        - name: hot-ctl
          emptyDir: { medium: Memory, sizeLimit: 4Mi }
        - name: durable
          persistentVolumeClaim: { claimName: openclaw-durable-pvc }
```

普通容器 fallback（沿用同样的 volumes 与探针，把 `netvfs-sidecar` 放回 `containers`）：

```yaml
      terminationGracePeriodSeconds: 30          # > drain-timeout + 收尾预算 + 余量
      containers:
        - name: app
          # ...
        - name: netvfs-sidecar
          args:
            - run
            - --agents-root=/hot/state/agents
            - --durable-root=/pvc/agent-durable
            - --control=unix:/var/run/nv/sidecar.sock
            - --gate-listen=0.0.0.0:19090
            - --sync-stall-timeout-ms=30000
            - --ttl-ms=10000 --tick-interval-ms=20 --discover-interval-ms=200 --flush-interval-ms=100
            - --drain-timeout-ms=12000           # > 实测 OpenClaw 关闭窗口（约 10.5 s）
            - --drain-quiet-ms=1000
            - --finish-timeout-ms=5000
          lifecycle:
            preStop:
              exec:
                command:
                  - /usr/local/bin/netvfs-sidecar
                  - ctl
                  - --control=unix:/var/run/nv/sidecar.sock
                  - --drain-timeout-ms=12000
                  - --drain-quiet-ms=1000
                  - --finish-timeout-ms=5000
                  - --timeout-ms=20000
                  - drain
```

资源声明典型值（默认策略 `max_delta_bytes=1 MiB`、`max_delta_pages=256`、20 ms tick、100 ms flush 的起始值）：

| 资源 | Request | Limit | 取值依据 |
|---|---|---|---|
| CPU | `50m` | `500m` | 大部分时间空闲；突发来自页合并、patch 编码与 flush 时的 NFS `fsync` |
| 内存 | `64Mi` | `256Mi` | 默认二进制约 1.4 MiB（S3 构建约 11 MiB），staged 帧/页按 flush 有界；上调 `--max-bytes` 时按 ≥ 4× `max_delta_bytes` + 64 MiB 估算（例如 16 MiB delta 配 512 MiB 限制） |
| 临时存储 | — | `4Mi`（socket 用内存 emptyDir） | sidecar 除控制 socket 外不写本地数据 |
| PVC 容量 | — | ≥ 实时库大小 × 2.2 | 稳态 ≈ 实时库 + 最新 patch；`seed` 复制时会在同目录写临时副本，需约 2× 瞬时空间（421 MB 库 → 约 843 MB 峰值） |

### 不同写负载下的 limit 推荐值

以下为起跑值（Request / Limit），按代码中的缓冲上界与本次验证环境推导，**不是 RSS 实测**；上线前用 `kubectl top pod` 在目标负载上校准。假设 4 KiB 页、默认策略 `max_delta_bytes=1 MiB`、`max_delta_pages=256`、`--tick-interval-ms=20`；未另注时 PVC `--flush-interval-ms=100`、S3 `--flush-interval-ms=1000`。

| 写负载档位 | 典型特征与建议 sidecar 参数 | CPU Request / Limit | 内存 Request / Limit | 取值依据 |
|---|---|---|---|---|
| 空闲 / 低频 | < 1 次提交/秒；≤ 2 个活跃库；小事务；默认 `max_delta_bytes=1 MiB` | `50m` / `250m` | `64Mi` / `192Mi` | 二进制约 11 MiB（S3 构建；PVC release 约 1.4 MiB）；采集/编码瞬时约 2–3× `max_delta_bytes`/库，S3 另加 tokio（2 线程）与 HTTP 客户端余量 |
| 中频 | 1–50 次提交/秒；3–8 个活跃库；普通事务；默认 1 MiB | `100m` / `500m` | `96Mi` / `384Mi` | 每库 stage + 编码 + 在途/重试峰值约 3–4× `max_delta_bytes`；S3 整库续期时多段上传默认 8 MiB × 4 并发，额外预留约 32–64 MiB |
| 高频 / 批量写 | 50–500 次提交/秒或持续 bulk 写；≤ 8 个活跃库；建议 `--max-bytes 4MiB --max-pages 1024`（大事务可到 8–16MiB）；S3 保持 `--flush-interval-ms 1000`，`--s3-part-size-mb 8`、`--s3-concurrency 2–4` | `250m` / `1000m`（PVC 可 `128m` / `512m`） | `256Mi` / `768Mi`（单库 16MiB 时按 ≥ 4×16MiB + 64MiB 基础 + S3 续期余量，建议 512Mi–1GiB） | 上调 `--max-bytes` 后按“进程基础（S3 约 64 MiB，PVC 约 16 MiB）+ 活跃库数 × 4 × `max_delta_bytes` + S3 续期余量（约 64 MiB）”估算；CPU 突发来自 WAL 解析、页合并、SHA-256 与 PVC `fsync` |
| 多 agent（22 库 OpenClaw 形态） | `--agents-root`/`--s3-root`；通常 2–4 个库活跃、偶发 22 库同时写；默认 1 MiB | `100m` / `1000m` | PVC `192Mi` / `768Mi`；S3 `256Mi` / `1Gi` | 每库独立 upload worker 与 staged map；S3 共享一个 store / tokio runtime（2 线程）。按活跃库数 × 每库峰值 + 基础内存估算；默认 22 库同时活跃时约 22×4MiB ≈ 88MiB 缓冲，另加 S3 续期余量 |

- S3 额外资源：`--s3-cache-dir` 缓存约等于受管库大小之和；重建时同目录临时文件（`<cache>.db.rebuild-*`）会让单库瞬时 2×；ephemeral-storage 按 `2 × Σ活跃库大小 + 128Mi` 预留并放在本地 SSD/`emptyDir`。`restore` 还需在目标卷上预留约 1× 库大小的临时文件空间（由 restore 容器/卷承担，不在 sidecar 内）。
- S3 续期峰值：421 MB 级库每次续期上传整库（1 MiB 读块、8 MiB part、4 并发），单库内存 limit 建议 ≥ 512Mi；当前每个库的 worker 独立，多个库同时续期会叠加，请错开 `--snapshot-max-age-ms`/`--max-chain-patches` 或按峰值提高 limit。
- 临时存储：PVC 模式只需控制 socket 的 `4Mi` 内存 `emptyDir`；S3 模式见上条。
- S3 模式每库一个串行 upload worker，`--s3-concurrency` 只控制多段上传并发，不是全局请求限速；全局请求预算（roadmap 中的 `--s3-max-requests-per-sec`）尚未实现。

## 本仓库验证

- Rust 测试：GitHub Actions `ci.yml` 的 `sidecar-tests` 任务在 Ubuntu 24.04 执行 `cargo test --locked` 与 release 构建（75 项）；新增 `tests/resync.rs`（5）与 `tests/downgrade.rs`（4）。`downgrade` 内嵌 bundled SQLite，构建阶段需要 C 编译器；本轮未重跑 MSRV 1.71.0 全量测试。
- Node 24 互通（`sidecar/test/node-interop.ts`）：捕获 5 次提交，发布 `patch-00000005.dsp`，校验 `state.json` 与 `snapshot.db`，租约已释放。
- k3s 上真实 OpenClaw `2026.10.9` 端到端（2026-12-24）：`seed` 421,224,448 B agent 库耗时 1.6 s；Gateway 通过 WS 返回 `health`/`sessions.list`/`chat.history`；`chat.send` 追加第二条 user 消息；sidecar 发布 8 个 patch（清理 7 个，`seq=8`，`snapshot.db` 421,228,544 B）；`restore` 耗时 1.7 s 且 SHA-256 与快照一致；Gateway 从恢复后的本地库重启，WS 探针仍返回两条消息。见 [`../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`](../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json) 与 [`../docs/zh-CN/validation-report.md`](../docs/zh-CN/validation-report.md) §22。
- k3s 上用 `v0.2.5` 发布二进制复跑（2026-12-24）：发布的 `netvfs-sidecar-0.1.0-linux-x86_64` 捕获 12 次提交并写成 9 个 patch（`seq=10`、`db_size=421,240,832`）；Gateway SIGTERM 后 durable 快照与正常关闭的本地库逐字节一致（`SHA-256 9b429fbd…ab4d66f5`，0 页不同）；`restore` 耗时 1.0 s，冷重启后的 WS 探针 5/5 通过且历史完整。同一 Pod 内确定性的 Node 24 `node:sqlite` 测试在下一个 2 s tick 前由 `DatabaseSync.close()` 删除 `-wal`/`-shm`，sidecar 从已 unlink 的 inode 排空提交，发布 `seq=2`，`restore` 返回 `seed`/`row1`/`row2` 且 `integrity_check=ok`。见 [`../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`](../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json) 与 §22.3。
- k3s 上 Pod 终止顺序验证（2026-12-24；`v0.2.5` 之后工作树二进制，SHA-256 `0933f4a3…a95076`）：Node 24 `node:sqlite` WAL+NORMAL 应用在 SIGTERM 后约 4.6 s 内写入 24 条 shutdown 行。基线（普通容器 + `preStop: ctl stop`）的 sidecar 比应用早 4.59 s 退出，24 条中丢 23 条（`seq=2`）；原生 sidecar（K8s 1.29+）与普通容器 fallback（`--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` + `preStop: ctl drain`）均持久化 24/24 条（`seq=25`，restore `integrity_check=ok` 且恢复库 SHA-256 与快照一致）。见 [`../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json`](../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json) 与 §22.4。
- k3s 上同步门禁与动态多库验证（2026-12-25；`v0.2.6` 之后工作树二进制，SHA-256 `37d678e7…705b900`）：多 agent 模式（`--agents-root=/hot/oc-gate-lab/state/agents --durable-root=/pvc/sidecar-gate-lab/durable --gate-listen=0.0.0.0:19090 --sync-stall-timeout-ms=3000 --discover-interval-ms=200`）通过五场景：库未创建与无写入空闲均保持 `/ready` 200、gate open、pending 0；`openclaw agents add sub2` 后 3 s 内发现 5 个 sub2 codex-home 库（共 15），`chat.send` 后 2 s 内新增 3 个 legacy `openclaw-agent.sqlite` 与 3 个 `thread_history_1.sqlite`（共 21，加样本库共 22）；发布停滞（`gate-lab/patches` 被替换为文件）与捕获停摆（`ctl pause`）均在 2 s 内使 `/ready` 503、主容器 NotReady、sidecar 容器 ready 且 `restarts=0`、`/live` 200、`ping` 可响应（`heartbeat_age_ms` 12/8），分别报告 `staged_bytes=4136` 与 `wal_unread_bytes=4120`；恢复目录与 `ctl resume` 后 1 s 内 `/ready` 200、gate open、pending 0。真实 OpenClaw checkpoint 留下的 stale WAL 尾帧不再被计为 pending（`unread_wal_bytes` + 帧 salt 检查）。`ctl stop` 释放 22 个库；restore 的 4 个样本（legacy 与 `.dbs` 嵌套）SHA-256 与快照一致、`PRAGMA integrity_check=ok`，`gate-lab` 含 `seed`/`normal-1`/`normal-2`/`pubstall-1`/`capstall-1` 5 行。见 [`../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`](../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json) 与 §22.5。
- 真实 OpenClaw 镜像全新 Pod 空 durable 端到端（2026-12-26；Ubuntu Docker 29.6.1，OpenClaw 镜像 `agentteams-harness-openclaw:v1.2.8` / digest `19253e45…531a3`；Linux release sidecar SHA-256 `9d6ffced…ab719c`，1.4 MiB；runner `examples/openclaw-migration/tools/openclaw_fresh_pod_sidecar_e2e.mjs`，50 项断言全过）：sidecar 先以空的 `/hot` 与空 durable 启动，`db_count=0`、`/ready` 与 `/live` 均 200；启动真实 Gateway（13.0 s 到达 ready）后，sidecar 在首次 `chat.send` 前自动发现全局 `state/openclaw.sqlite`、动态 seed 并发布（当时 `seq=12`、`db_size=1,458,176`，durable 快照同大小且 `integrity_check=ok`）；baseline chat 后自动发现 legacy `main` 与 6 个 `codex-home` 嵌套库，共 8 个库（state `seq=29`、`db_size=2,842,624`；main `seq=7`、`db_size=684,032`；gate open、pending 0）。Gateway 正常 SIGTERM 退出（exit 0，21.2 s），`ctl stop` 释放全部库。随后用全新的 `/hot` 与同一 durable 启动第二个 sidecar：8 个库全部自动恢复（state 与 main 本地 SHA-256 与 durable 快照一致），Gateway 15.0 s ready，重启后 `chat.history` 仍含 baseline 标记；第二次 `chat.send` 后 main `seq` 7→20、state `seq` 41，最终 durable main 快照含两个标记且 `integrity_check=ok`，gate open、pending 0。见 [`../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`](../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json) 与 [`../docs/zh-CN/validation-report.md`](../docs/zh-CN/validation-report.md) §25。
- 上述 e2e 的范围：2026-12-24 的运行只同步单个 OpenClaw agent 库（`agents/main/agent/openclaw-agent.sqlite`），较小的 state 库留在本地 `/hot`；2026-12-25 的多 agent 运行覆盖 `agents/` 下 22 个库（含运行期动态创建的 subagent 库）；2026-12-26 的全新 Pod 运行已覆盖全局 `state/openclaw.sqlite` 与 `agents/` 动态库的发现、seed、发布，以及空 `/hot` 下的自动恢复。Pod 终止矩阵用的是合成应用。未覆盖持续模型 turn 负载、SIGKILL/宽限期超时、掉电、多副本写入与单库模式 sidecar 先于本地库出现的等待。

## 限制与边界

**OpenClaw/SQLite-on-NFS 基线问题（没有本仓库时同样存在）**：SQLite 在 NFS 上的锁与 WAL 兼容性、把活动 WAL 模式库直接拷到 NFS 导致 `database is locked`、多句柄并发打开、NFS `hard` 挂载阻塞系统调用、Kubernetes PID 1/终止语义。sidecar 不解决这些问题，应用仍写本地 SQLite。

**sidecar 自身约束**：

- 单库模式在 durable 为空且本地库已存在时会在启动时自动 bootstrap（复制本地库并继续捕获 WAL）；本地库此时尚不存在则启动失败，需要重启 sidecar 或改用多 agent 模式。多 agent 模式会对发现的本地库（含全局 `state/openclaw.sqlite`）自动 seed（durable 不完整时拒绝覆盖并报错）。每个 `durableDir` 只允许一个 sidecar，PVC 只由 sidecar 写入。
- WAL 游标在内存中；checkpoint/截断/复用 WAL 时，只要本地热库主文件仍然存在，sidecar 下一次 capture 检测到链重置或 WAL 消失后会用主库 vs `snapshot.db` 的页级 ReSync 补回未发布的 checkpoint 页，并在首次启动时也会做一次对账。若本地热库在 sidecar 读到之前已被删除/重建（例如 Pod 漂移到新节点后空 `emptyDir` 从 durable 恢复再覆盖本地），最后一次已发布 state 之后的本地写入仍会丢失；这时依赖已有 patch/快照的 RPO 语义。在 Unix 上正常关闭（删除 `-wal`）仍优先通过排空已打开未链接 inode 处理（见上文「进程正常退出时 WAL 被删除」）。
- **降级回 NFS 默认部署（DELETE 模式）**：durable 里的 `snapshot.db` 或恢复出的本地库可能仍带 `journal_mode=wal` 的持久头；直接放到 NFS 给旧 OpenClaw 使用前，先停 sidecar/Gateway，用 `netvfs-sidecar downgrade <目标库或目录>` 把库转回 rollback `DELETE` 模式（checkpoint WAL、切换 `journal_mode=DELETE`、`quick_check`、清理空 `-wal/-shm` 并校验头部格式版本为 1/1；`--dry-run` 先检查、`--full-integrity` 使用 `integrity_check`）。独立脚本 `python3 scripts/sqlite_to_delete_mode.py` 提供同等能力，适用于手边只有 Python 的环境。
- 没有进程内写门禁：与形态 A 不同，应用无法在 `ERR_FENCED`/`ERR_SYNC_STALE` 时拒绝写入。sidecar 提供 HTTP 同步门禁（`/ready`）与 `ctl gate`/`ping`/`--require-gate`，用于主容器 readiness、Service 摘流量与告警；它不会阻止未修改的应用继续写本地库。`local_storage_limit_bytes` 也不强制执行。
- 多 agent 模式的动态发现按 `--discover-interval-ms` 周期扫描（深度 ≤ 8；`state/openclaw.sqlite` 按配置的路径单独探测），新库在下一次扫描时 seed 并加入门禁；扫描间隔内的新库尚未受管。首次 seed 复制当前主库文件后从 WAL 头捕获仍在 WAL 中的提交。`openclaw.json` 等配置/密钥文件不在同步范围内；全局 state 库可通过 `--no-state-db` 关闭管理。
- 门禁窗口从首次观测到 `pending_bytes > 0` 起算；`pending_bytes = max(实时未读 WAL 字节, 最近捕获提示) + staged 估算字节`。stale WAL 尾帧不计入未读字节。`fenced`/`stopping` 或任一库超过 `--sync-stall-timeout-ms` 时门禁关闭；零库/零写入保持 open。
- 优雅关闭预算：Unix 上 SIGTERM/SIGINT 与 `ctl stop`/`ctl drain` 都会执行最终 WAL 排空、flush 与租约释放。`--drain-timeout-ms`（`run` 默认 0，`ctl drain` 默认 15000）在信号后保留一段有界发布窗口；`--drain-quiet-ms`（默认 1000）在 WAL 缺失/为空且无变化后提前结束排空；`--finish-timeout-ms`（默认 5000）用于排空后的收尾/回复等待预算。最终 flush 会执行到底，不会被中途截断，因此 `terminationGracePeriodSeconds` 必须大于 drain 超时 + 收尾预算 + 余量。SIGKILL/掉电仍会丢失未发布 WAL 帧。普通 Kubernetes 容器并发收 SIGTERM 时，应使用有界 `drain` 或原生 sidecar 的顺序保证；仅 `preStop: ctl stop` 可能在应用写完优雅关闭数据前退出（验证报告 §22.4）。
- `restore` 要求先停应用，不能对存活数据库执行。
- 形态 C（SQLite owner/broker sidecar）与形态 A 的进程内 handle broker 仍未实现；sidecar 是发布/恢复组件，不是数据库代理。
- 仅在 Linux glibc 与 Windows 测试环境验证；尚未提供 musl 静态构建，也未做故障注入或掉电验证。
