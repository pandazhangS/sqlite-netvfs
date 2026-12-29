# 验证报告（三）：真实 OpenClaw、发布 worker 与原生 sidecar 端到端（§18–§26）

[English](../validation-openclaw-sidecar.md) | **简体中文**

本页是验证报告的第三部分，章节编号沿用整份报告的编号。§1–§14 见 [`validation-report.md`](validation-report.md)；§15–§17 见 [`validation-snapshot-apply.md`](validation-snapshot-apply.md)。共同限制见 [`validation-report.md`](validation-report.md) 的「限制」。

## 18. 真实 OpenClaw 二进制端到端验证：Gateway WebSocket、会话列表与历史消息

[`validation-report.md`](validation-report.md) §11、[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 使用 OpenClaw 形态的合成负载；本轮在 k3s 实验 Pod `openclaw-quarantine-lab` 中直接运行真实 OpenClaw `2026.10.9 (8b18b55)`（Node `v24.22.2`、SQLite `3.53.4`），验证 Gateway 的 WebSocket 请求路径、`sessions.list` / `chat.history` 功能以及冷重启持久性。同一份状态分别运行在 Pod 本地 XFS（`/hot/oc-stock-state`）与 NFSv4.2 PVC（`/pvc/oc-stock-nfs-state`；`/proc/mounts`：`10.254.254.105:/ /pvc nfs4 rw,relatime,vers=4.2,rsize=1048576,wsize=1048576,hard,proto=tcp,timeo=600,retrans=2,clientaddr=10.254.254.103,local_lock=none,addr=10.254.254.105`）上；agent 库 `openclaw-agent.sqlite` 为 421,224,448 B，state 库约 3.1–3.4 MB。

采集方式：以 `HOME=/hot/ws-lab/home OPENCLAW_STATE_DIR=<state>` 启动 `openclaw gateway run --allow-unconfigured`（`gateway.auth.mode=token`，本地与 NFS 分别使用端口 18789 / 18790），再用 `openclaw gateway call <method> --url ws://127.0.0.1:<port> --token <token> --json` 调用 Gateway 方法。该子命令的 `--url` 即 Gateway WebSocket URL；Gateway 日志记录 `[ws] ⇄ res ✓ health` / `chat.history` 响应。原始响应在 Pod `/hot/oc-stock-*.json` 与 `/hot/oc-stock-nfs-*.json`，汇总归档到 `examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`；可复用探针为 `examples/openclaw-migration/tools/openclaw_gateway_ws_probe.mjs`。

| 运行（state 位置 / 是否冷重启） | `health` | 插件加载/错误 | `sessions.list` | `chat.history` |
|---|---|---|---|---|
| 本地 XFS，初始启动 | `ok=true`，97 ms | 18 / 0 | `count=1`、`totalCount=1`、`hasMore=false`；`key=agent:main:main`、`displayName=Hi`、`sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d` | `totalMessages=1`、`hasMore=false`；`role=user`、`content="hi"`、`timestamp=1798010074001`、`sessionId` 同上 |
| 本地 XFS，停止后冷重启 | `ok=true`，1,690 ms | 18 / 0 | 与初始完全相同 | 与初始完全相同 |
| NFSv4.2 PVC，初始启动 | `ok=true`，96 ms | 18 / 0 | 与初始完全相同（`path=/pvc/oc-stock-nfs-state/agents/main/agent/openclaw-agent.sqlite`） | 与初始完全相同 |
| NFSv4.2 PVC，停止后冷重启 | `ok=true`，110 ms | 18 / 0 | 与初始完全相同 | 与初始完全相同 |

结论：真实 OpenClaw 二进制在本地 XFS 与跨节点 NFSv4.2 PVC 上都能启动 Gateway 并响应 WebSocket `health`、`sessions.list`、`chat.history`；同一条会话 `agent:main:main`、`sessionId` 与消息 "hi" 在停止并重启 Gateway 后保持不变，重启持久化路径已通过真实二进制验证。

2026-12-24T02:19Z 用可复用 WS 探针对 NFS Gateway（`ws://127.0.0.1:18790`、state `/pvc/oc-stock-nfs-state`、Gateway pid 10371）复测：`health.ok=true`，插件 18 个 / 0 错误；`sessions.list` 返回 `key=agent:main:main`、`displayName=Hi`、`sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d`；`chat.history` 返回 `role=user`、`content="hi"` 且 `sessionId` 一致。脱敏探针汇总及 doctor、session inspect、stability 证据归档在 `examples/openclaw-migration/results/openclaw-real-gateway-k3s-20261224.json`；`openclaw doctor` 为 3 个 advisory warning（仅 loopback 绑定、配置含明文字段、Control UI 资产过期）与 0 个 error。

### 18.1 OpenClaw doctor 与 session SQLite 检查

`openclaw doctor --json` 在本地与 NFS state 上均为 `checksRun=36`、`checksSkipped=30`、`ok=false`，只有 3 个 advisory warning：`core/doctor/node-hosting-preconditions`（Gateway 仅绑定 loopback）、`core/doctor/security`（`openclaw.json` 含明文字段）、`core/doctor/ui-protocol-freshness`（Control UI 资产与当前 Gateway 构建不一致），没有数据库错误。`openclaw doctor --session-sqlite inspect --session-sqlite-all-agents --json` 在两处均返回 `integrityCheck=ok`、`dbSizeBytes=421224448`、`sqliteEntries=1`、`issues=[]`、`sessionId` 一致（events=2）。这补齐了 H12 的真实二进制路径（advisory warning 属实验配置，不是 SQLite 故障）。

### 18.2 NFS 冷迁移注意：不要把 WAL 模式库原样拷到 NFS

首次把本地 state 目录复制到 NFS 后直接启动 Gateway，启动失败：`Startup failed: required secrets are unavailable. Error: database is locked`（stability bundle `/pvc/oc-stock-nfs-state/logs/stability/openclaw-stability-2026-12-24T01-34-07-408Z-9617-gateway.startup_failed.json`）。检查发现 state 与 agent 库仍是本地运行时留下的 `journal_mode=wal`（且带有/拷贝了 `-shm`/`-wal`）。对两个库执行 `PRAGMA journal_mode=DELETE` 并移除陈旧 `-shm` 后，真实 Gateway 在 NFSv4.2 PVC 上正常启动并完成上述 WS/重启验证（此后库保持 rollback 策略，目录中无 `-shm`/`-wal`）。操作含义：迁移到 NFS 前先停止写者，用 SQLite Online Backup API / `VACUUM INTO` / `sqlite3_rsync` 生成目标库，或在停机下显式切回 `DELETE` 并清理 sidecar；不要只做文件拷贝。

### 18.3 与 netvfs SnapshotApply 驱动接入的差距（未通过）

本轮还尝试用 Node preload 拦截 `node:sqlite`，把 OpenClaw 的 state/agent 库（state `/hot/oc-netvfs-local/state/state/openclaw.sqlite` → durable `/pvc/oc-netvfs-durable-2/state`）路由到 `openOpenClawSnapshotApplyDatabaseSync`，让真实 Gateway 直接使用 SnapshotApply。两次尝试均失败：

- 默认 `verifyRestore`：第二个打开的 `quick_check` 失败，`snapshot restore quick_check failed: *** in database main *** tree 46 page 46 / tree 48 page 48 / tree 49 page 49: unable to get the page. error code=522`（SQLITE_IOERR_READ）；stability bundle 为 `/hot/oc-netvfs-local/state/logs/stability/openclaw-stability-2026-12-24T01-17-59-439Z-7433-gateway.startup_failed.json`。
- 关闭 `verifyRestore`：Gateway 仍失败于 `[state/db] Shared-state WAL maintenance failed error="disk I/O error"` 与 `SqliteIntegrityError: SQLite integrity_check failed for /hot/oc-netvfs-local/state/state/openclaw.sqlite: disk I/O error`；stability bundle 为 `...-01-20-56-251Z-7693-gateway.startup_failed.json`。

日志显示根因：真实 OpenClaw 会在同一时刻从多个 worker 线程/子进程打开同一个 state 库（`sqlite-store.worker.js`、`sqlite-readonly-location.worker.js`、`openclaw-state-ownership.worker.js`、`gateway-state-owner-heartbeat.worker.js` 等），并保持原生只读 `DatabaseSync` 连接；当前 preload 的 `shared` 注册表是 per-thread 的（`globalThis` 在线程间隔离），且只包装读写连接。每次读写打开可能执行全量 restore（覆盖本地库并 unlink `-wal`/`-shm`），与存活的只读/写句柄竞争；clean-close marker 又要求 `-wal` 为空，而只读连接可阻止 WAL 被清空，导致下一次打开反复全量恢复。修复需要进程/Pod 级单写者与句柄复用（所有读写/只读句柄共享一个 owner，restore 在无其他句柄时串行执行，marker 允许 reader 持有非空 WAL），见 [`extension-capabilities.md`](extension-capabilities.md) §3 的 P0 项，Pod 部署前提与接入 schema 见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)；在有该机制前，真实 OpenClaw 的嵌入式 SnapshotApply 接入不计为已验证。[`validation-snapshot-apply.md`](validation-snapshot-apply.md) §15–§16 的 OpenClaw 形态 harness 结果仍有效，但与本节的真实二进制基线分属不同验证层。

后续（v0.2.5）：嵌入式形态 A 的上述限制仍在；未修改的 Gateway 改由部署形态 B——独立的原生 Rust 发布 sidecar（`sidecar/`）——支持，应用在本地热库上保留标准 SQLite 句柄，并已在 §22.2–§22.3 通过真实 OpenClaw 2026.10.9 k3s 端到端（agent 库、WS 探针、正常关闭 WAL unlink、restore）。面向嵌入式形态 A 的进程/Pod 级 handle broker 仍未实现。

## 19. 增量同步多业务场景稳定性与主线程饿死下的租约心跳（2026-12-24）

### 19.1 七场景稳定性 harness

`drivers/ts-sqlite/bench/incremental-sync-stability.ts` 对两种增量实现（`SnapshotApplySyncDatabase` 与 `DeltaStreamDatabase`）运行 7 个业务场景：`session_chat_lifecycle`（会话创建/更新、历史读取、删除）、`burst_turns`（200 个快速 turn 并穿插读）、`large_payload_messages`（24 条 48 KiB 消息）、`long_import_transaction`（单事务导入 150 个会话 / 1,200 条消息，随后 30 个 turn）、`burst_idle_resume`（写入、flush、空闲超过 stall 阈值后恢复）、`read_heavy_dashboard`（300 次历史/聚合混合读并周期写入）与 `durable_fault_stall_recovery`（把 durable 发布目标替换成普通文件，观察 stall 回调与 `ERR_SYNC_STALE` 写拒绝，恢复目标后用 `flush()` 恢复并继续写）。每轮使用全新的本地与 durable 目录，`syncStallTimeoutMs=1000`；结束后关闭并在新本地路径从 durable 重开，对比行数、`sessions`/`messages`/`meta` 的 SHA-256 digest 与 `PRAGMA integrity_check`。

| 环境 | 结果文件 | 通过 | 非故障场景 stall / 回调 | 故障场景 | 重开 digest + 完整性 |
|---|---|---|---|---|---|
| 本地 Windows（Node 24.14.0） | `bench/results/incremental-stability-local.json` | 14 / 14 | 0 / 0 | 每类 1 次 stall + 1 次回调；被阻断写抛 `ERR_SYNC_STALE`；`flush()` 后恢复 | 一致 / `ok` |
| k3s Pod `/hot`（本地 XFS） | `bench/results/incremental-stability-k3s-hot.json` | 14 / 14 | 0 / 0 | 同上 | 一致 / `ok` |
| k3s Pod `/pvc`（NFSv4.2 PVC） | `bench/results/incremental-stability-k3s-pvc.json` | 14 / 14 | 0 / 0 | 同上 | 一致 / `ok` |

非故障场景全部健康且看门狗零事件；观测到的最大 pending 时间为本地 577 ms、`/hot` 33 ms、`/pvc` 151 ms（均低于 1 s 阈值）。故障场景中看门狗在约 1 s 触发（`maxObservedPendingMs` 990–1,114 ms），被阻断的事务以 `ERR_SYNC_STALE` 失败且未改动本地行；恢复目标后 `flush()` 清除 stall，后续写入与重开对比全部通过。耗时（k3s `/hot` 每场景 214–1,784 ms，`/pvc` 194–1,994 ms）包含策略窗口，不是吞吐对比。harness 曾把 `long_import_transaction` 预期消息数写成 1,230；两种实现实际都产出正确的 1,290，已在正式记录前修正预期值。

### 19.2 租约续期移出主线程（心跳 worker）

内部验证发现：繁忙的同步 Gateway 负载下，主线程租约续期 tick 可能被饿死超过 `leaseTtlMs`，使健康写者的租约过期并被 fence。现在三类增量库在 `acquireLease()` 后都会启动 `LeaseHeartbeat`（`src/deltastream/lease-heartbeat.ts` + `lease-heartbeat-worker.ts`）：worker 线程每 `max(100, ttl/3)` ms 续期 `owner.json`，用 `SharedArrayBuffer` 传递 `STOP`/`DONE`/`LOST`/`LOST_REASON`。写入口同步检查 `fenced` 并用 `Atomics.load(LOST)` 读取丢失标志（不依赖事件循环），必要时内联续期；租约确实丢失时，下一次写在修改本地库前以 `ERR_FENCED`（带原因）拒绝。`close()` 在最终 flush/发布期间保持心跳，在 `finally` 停止 worker，只有确认 worker 退出后才释放 `owner.json`，避免停止后又把租约写回来。

`test/lease-heartbeat.test.ts`（6/6）覆盖三类库：用 `Atomics.wait` 阻塞主线程 2.8 s（TTL 2 s），worker 仍保持租约且竞争者得到 `ERR_LEASE_HELD`；抢占 `owner.json` 后阻塞 1.5 s，不经过任何事件循环回合，紧接的下一次写即以 `ERR_FENCED`（`reason=owner_changed`）拒绝且本地无变化；close 只释放自己的租约且之后不复活 `owner.json`。当轮驱动全量测试 66 项：62 通过、4 跳过（需要 netvfs/shardvfs `.so`）、0 失败；`npm run typecheck` 通过；加入发布 worker 后的最新全量结果见 §20.2。

限制：NFS 系统调用若进入不可中断挂起，主线程与 worker 都无法续期，租约仍会过期并触发 fencing，需要配合进程/Pod 级健康检查与重启。心跳在打开期间每 `ttl/3` 增加一次小文件 `owner.json` 原子写 + fsync（默认 TTL 10 s）；`SnapshotApplySyncDatabase` 的 patch 发布当时仍运行在主线程定时器上，已在 §20.2 迁入 worker。

## 20. C 扩展 P0 能力与增量发布 worker（2026-12-24）

### 20.1 页校验、故障注入与直方图（C 扩展）

`src/netvfs.c` 吸收社区 `cksumvfs` / `vfsstat` / `test_vfs` 的 P0 能力：

- **延迟直方图**：`timing=1` 时对 read/write/sync/truncate/lock/unlock/open/delete/access 9 类 op 记录 32 个固定桶的纳秒直方图（min/p50/p99/max/count/sum，固定存储无动态分配）；`netvfs_hist()` 返回 JSON，`netvfs_reset()` 清零；`netvfs_stats()` 的 `cfg` 增加 `timing`/`page_checksum` 并返回 `fault` 状态。
- **故障注入**：`netvfs_fault(op, after, kind[, count[, path_suffix]])` 对匹配 op（可再按路径后缀过滤）跳过 `after` 次后注入 `count` 次 `eio`/`enospc`/`short_read`/`short_write`/`torn_write`；`netvfs_fault('status')`/`('off')` 查询与解除，注入计数进入 `netvfs_stats().fault` 与 `cnt`。
- **页校验**：`netvfs_reserve_bytes([schema])` 通过 `sqlite3_file_control(... SQLITE_FCNTL_RESERVE_BYTES ...)` 将数据库保留字节设为 8（SQLite 3.45.1 无 `PRAGMA reserve_bytes`）；仅当 DB 页头 byte20==8 时，满页写在页尾写入 CRC32C + `NFCK`（x86_64 上运行时派发 SSE4.2 硬件指令，其余情况回退 slice-by-8 表查，见 §21.1），`page_checksum=1` 时满页读校验失败返回 `SQLITE_IOERR_DATA`（`page_checksum=0` 可用于取证读），非校验数据库计入 `page_checks_skipped`。

实测（Ubuntu 24.04，SQLite 3.45.1，`/tmp/nvbuild`）：`make test-vfs-features` 9/9 通过，覆盖直方图、配置、5 类故障注入、直写与 WAL 模式页校验及单字节损坏检测；`make test-smoke` OK，`make test-classic` 11/11 通过；`make test` 已包含 `test-vfs-features`。仓库预编译 `netvfs.so` 更新为同源构建（§21 优化后的 sha256 见文首）。限制：CRC32C 已使用 x86_64 SSE4.2 运行时派发与 slice-by-8 回退（未用 xxh3）；校验仅覆盖 SQLite 显式使用 reserve bytes 的整页写；故障注入与配置为进程级全局状态，仅用于验证环境。

### 20.2 增量发布 worker（同步与异步 SnapshotApply）

此前 `SnapshotApplySyncDatabase` 的 WAL 捕获/patch 发布运行在主线程定时器，`SnapshotApplyDatabase` 虽为异步 API 也在主线程 tick 中捕获并应用 patch；主线程被同步代码阻塞时，发布被推迟到 `flush()`/`close()`，数据未同步窗口与租约/watchdog 风险扩大。现抽出共享 `PublisherWorkerHost`（`src/deltastream/snapshot-publisher-host.ts`），由 `snapshot-publisher-worker.ts` 在独立 worker 线程执行 WAL 帧捕获、页合并、patch journal 原子写、`snapshot.db` 页应用、`state.json` 推进、patch 清理与 usage 统计，并用 `SharedArrayBuffer` 控制块 + `Atomics`（命令/ACK、`FLUSH`/`PAUSE`/`RESUME`/`STOP`、写入代数 `SP_WRITE_GEN`/`SP_SYNCED_GEN`、fenced/错误文本、`NEED_CHECKPOINT`/`BACKPRESSURED`）与主线程同步，不依赖事件循环；telemetry 通过 `MessageChannel` 合并到 metrics/runtime-ops。主线程在写入口、`flush()`、`checkpointLocal()`、`getState()`/`stats()` 等位置同步共享状态；租约 fencing 仍由 worker 内 `verifyFence` 与写入口 `assertLeaseForWrite()` 双重检查。`checkpointLocal()` 先 flush 并 `PAUSE` worker，再执行 `PRAGMA wal_checkpoint(TRUNCATE)`，随后 `RESUME`。`DeltaStreamDatabase` 的 delta 上传依赖主线程 metrics/manifest，本轮未迁移。

`test/snapshot-publisher-worker.test.ts`（6/6）覆盖同步与异步门面：`Atomics.wait` 阻塞主线程期间 durable `seq` 仍推进、patch 页应用到 `snapshot.db`、计数器合并、关闭重开后行一致；阻塞期间 watchdog 保持健康（pending 清零、stall 0）；抢占 `owner.json` 后 `flush()` 抛 `ERR_FENCED`（`owner_changed`）、后续写被拒且 durable `state.json` 不前进。本地七场景稳定性 harness 已在发布 worker 下重跑：14/14 通过（`bench/results/incremental-stability-local.json`）；其故障目标恢复步骤已适配后台 worker 在恢复期间重建 `patches` 目录（Windows 上会短暂出现 EPERM/EISDIR 并发错误）。驱动全量测试 72 项：68 通过、4 跳过（需要 `netvfs.so` 的 3 项与需要 `shardvfs.so` 的 1 项）、0 失败；`npm run typecheck` 通过。限制：发布 worker 不消除 NFS 系统调用在 worker 内挂起的情况（租约仍会过期并 fence）；异步门面的本地写仍由主线程提交，阻塞主线程期间 worker 只能发布已提交的 WAL 帧。

## 21. 驱动与扩展热路径性能优化（2026-12-24）

对扩展（`src/netvfs.c`）与驱动（`drivers/ts-sqlite/src/deltastream/`）热路径做了一轮有测量的优化，原始结果在 `benchmarks/results/ext-perf-{before,after}.json` 与 `drivers/ts-sqlite/bench/results/metrics-overhead-{before,after}.json`。

### 21.1 C 扩展（`src/netvfs.c`）

- **CRC32C**：x86_64 上用 `pthread_once` + `__builtin_cpu_supports("sse4.2")` 运行时派发到 `__attribute__((target("sse4.2")))` 的硬件 `crc32q` 实现；其他平台或不支持时回退到 8×256 表的 slice-by-8（原为单表逐字节）。标准向量 `0xE3069283` 与 0–70,000 字节抽样在两种实现上均一致。
- **`is_journal` 缓存**：`NetFile.is_journal` 在 `nxOpen` 时按文件名缓存，`nxRead`/`nxWrite`/`nxTruncate` 不再做 `strstr` 判断。
- **写计数去锁**：`nf->writes` 改为 `__atomic_fetch_add(..., __ATOMIC_RELEASE)`，`run_group_batch`/`net_sync` 用 acquire 读取，移除热路径的 `g_mu` 互斥。
- **直方图分桶**：`hist_record` 用 `63 - __builtin_clzll(ns)` 直接算桶。

Benchmark（远程 Ubuntu 24.04，SQLite 3.45.1，`scripts/bench_extension_perf.py --rows 6000 --rounds 5`，WAL 模式，单位 ms，`t0` 为 `timing=0`）：

| 模式 | insert 前 → 后 | scan 前 → 后 | update 前 → 后 |
|---|---:|---:|---:|
| plain_t0 | 55.3 → 58.7 | 7.29 → 6.72 | 13.37 → 12.12 |
| checksum_t0 | 69.1 → 55.1 | 52.05 → 9.30 | 28.21 → 13.27 |

`checksum_t0` 相对 `plain_t0` 的 scan 开销从 +614% 降到 +38%，insert 从 +25% 变为 −6%，update 从 +111% 降到 +9%；`page_checks_written=1,210`、`page_checks_verified=3,612`、`mismatch=0` 优化前后一致。plain 基线在远程共享环境有 ±5–15% 噪声，判断以 checksum 相对 plain 的差值为准。`make netvfs.so` 无警告，`make test-vfs-features` 9/9、`make test-smoke` OK、`make test-classic` 11/11。

### 21.2 TS 驱动（`snapshot-apply-sync.ts` / `snapshot-publisher-host.ts` / `sync-watchdog.ts`）

- `snapshot-apply-sync.ts`：SQL 语句分类改用有界 Map（256 项）的 `classifySqlCached`；Proxy 热方法闭包只解析一次；未启用 metrics/runtime-ops 时跳过 `performance.now()` 与 `recordStatement`；用只读控制块与同步进度的 `workerNeedCheckpoint` 缓存替代每次写调用 `syncWorkerState()`；`applyWorkerSync` 用 `PUBLISHER_COUNTER_KEYS` 循环并调用 `watchdog.noteSuccessIfNewer`。
- `snapshot-publisher-host.ts`：新增 `gate()` / `PublisherGateResult`，用 4 个控制原子加 `nums32` 读取 `SP_SYNCED_GEN`/`SP_LAST_SYNC_OK_AT_MS`，复用单个结果对象，零 BigInt 分配；`sync()` 惰性创建 deltas；`cachedUsage` 未变化时返回 null；导出 `PUBLISHER_COUNTER_KEYS`/`EMPTY_COUNTER_DELTAS`。
- `snapshot-apply.ts` 接入同一套 gate，`sync-watchdog.ts` 新增 `noteSuccessIfNewer`。

Benchmark（本地 Windows，Node 24.14.0，SQLite 3.51.2，`node bench/metrics-overhead.ts --ops 6000 --rounds 3`，`metrics: false`，µs/op）：

| 操作 | 前 | 后 |
|---|---:|---:|
| autocommit write | 72.55 | 57.01 |
| in-transaction write | 9.057 | 2.408 |
| query | 10.761 | 6.054 |
| commit（每事务段） | 18.81 | 11.47 |

临时 probe 在 facade 层测得 `txWrite` 从 10.2 µs/op 降到 5.4 µs/op（原生 driver 约 2.1–2.5 µs/op，`publisher.sync` 单次约 1.0 µs）。本地 Windows 计时噪声较大（同配置波动可达 ±30%），表内为 3 轮中位数，结论以「关闭 metrics 的热路径不再做字符串分类、每写状态同步与重复定时器读取」为准，绝对值只作数量级参考。验证：`npm run typecheck` 通过；`node --test test/*.test.ts` 72 项中 68 通过、4 跳过（原生 `.so`）、0 失败；`bench/incremental-sync-stability.ts` 14/14 通过。

### 21.3 部署前提

Pod 中嵌入属主进程（通常为容器 PID 1）的部署前提、Kubernetes 约束、`state.json`/`owner.json`/`policy.json` 与驱动配置的 schema 形式见 [`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md)。形态 B（原生 Rust 发布 sidecar）的 CLI/控制面、资源声明与端到端结果见 [`sidecar/README.zh-CN.md`](../../sidecar/README.zh-CN.md)、[`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3 与下文 §22。

## 22. 原生 Rust 发布 sidecar：跨语言互通、Docker 构建与真实 OpenClaw k3s 端到端（2026-12-24）

### 22.1 实现、测试矩阵、MSRV 与容器构建

`sidecar/` 实现形态 B（[`incremental-sync-pod-integration.md`](incremental-sync-pod-integration.md) §1.3）：原生 Rust 发布器（`netvfs-sidecar 0.1.0`，edition 2021，`rust-version = "1.71"`，`Cargo.lock` 为 v3 格式，仅依赖 `serde 1` + `serde_json 1`），提供 `seed`、`run`、`restore`、`ctl` 子命令。磁盘协议与 TS 驱动一致：`.dsp`（`DSDELTA1` + IEEE CRC-32 尾校验——与 `netvfs.so` 页校验的 CRC32C 不同）、`state.json`、`owner.json`/`leases/`、`policy.json`、原子写 + fsync + rename，以及复刻 TS `captureWalChanges` 的 WAL 捕获（pending 跨提交保留、提交边界限额、salt 变化重置链、16,000,000 帧上限）。

| 测试集 | Windows（rustc 1.94.0） | Ubuntu 24.04（rustc 1.98.0） | 覆盖内容 |
|---|---:|---:|---|
| lib 单元测试 | 3 / 3 | 3 / 3 | CRC-32 标准向量、时间/格式辅助 |
| `control_tcp` | 2 / 2 | 2 / 2 | TCP 控制面生命周期与错误回复 |
| `control_unix` | 0（cfg unix） | 2 / 2 | Unix socket 生命周期、不支持的 `tcp:` 前缀拒绝 |
| `ctl_cli` | 6 / 6 | 7 / 7 | `ctl` status/ping/gate/flush/错误/未知命令、`--require-gate`、drain 参数转发 + unix 往返 |
| `dynamic_agents` | 2 / 2 | 2 / 2 | 多 agent 模式动态发现 subagent 库、缺失本地库自动恢复、仅嵌套 codex-home 库 |
| `gate` | 7 / 7 | 7 / 7 | 零库/零写入保持 open、未读 WAL 超窗与 flush 恢复、staged 停滞、多库聚合、stale WAL 尾帧与复用帧槽、fence、ping/live 锁隔离 |
| `golden` | 7 / 7 | 7 / 7 | TS 实现生成的 17 个 WAL fixture 与 delta/state/owner/policy fixture |
| `lease` | 7 / 7 | 8 / 8 | 获取/续期/接管、epoch 递增、同进程域死 PID 回收、fence 原因 |
| `publisher` | 14 / 14 | 14 / 14 | 捕获/flush、恢复、清理、fencing、扩缩、暂停/恢复、损坏 patch 拒绝 |
| `restore` | 2 / 2 | 2 / 2 | 重放未完成 patch + 替换目标并删除 `-wal`/`-shm`；大小不匹配时目标不被改动 |
| `shutdown` | 0（cfg unix） | 5 / 5 | `ctl stop`/SIGTERM 最终排空 + 释放租约、SIGTERM 后 drain 超时继续发布、`ctl drain` quiet/timeout |
| `wal_unlink` | 0（cfg unix） | 2 / 2 | 排空已 unlink 的 WAL fd；SQLite 正常关闭前最后提交仍被发布 |
| **合计** | **50** | **61** | 全部通过，0 失败 |

- **MSRV**：`rustc 1.65.0` 无法构建当前依赖树（`serde_json` → `zmij` 要求 1.71）；`Cargo.toml` 设为 `rust-version = "1.71"`，`Cargo.lock` 改为 v3 格式以被旧 Cargo 解析。上一版 51 项测试用 `cargo vendor` + 目录源覆盖在 `rustc 1.71.0` 完成 release 构建并通过；本轮新增的 gate/dynamic_agents 测试未在 MSRV 1.71.0 重跑。
- **Node 24 互通**（`cargo build` 后运行 `node sidecar/test/node-interop.ts`）：`{"ok":true,"flow":"sidecar-node-interop","seq":5,"db_size":16384,"page_size":4096,"patch_files":["patch-00000005.dsp"],"lease_released":true,"checkpoints_verified":5}`。
- **正常关闭时 WAL 被删除**：Unix 上 sidecar 在 tick 之间保持 `-wal` 文件描述符打开。SQLite 在最后一个连接关闭时 checkpoint 并 unlink `-wal`，follower 发现路径消失后从已 unlink 的 inode 读完剩余已提交帧再释放描述符；新建 WAL 的 salt 不同会触发 chain reset。路径被换成不同 inode（例如测试里的原子 rename）时直接切换到新文件。`tests/wal_unlink.rs` 同时覆盖 follower 与 publisher 回归：`-wal` 被 unlink 前追加的最后一次提交仍发布为 `seq=2`。同一条路径已在 §22.3 的 k3s Pod 内做了端到端验证。
- **Dockerfile**：`sidecar/Dockerfile`（构建阶段 `rust:1.98-slim-bookworm` + `cargo build --release --locked`，运行阶段 `debian:bookworm-slim`，`ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]`）在 Ubuntu Docker 29.6.1 构建成功；镜像 115 MB；`docker run --rm netvfs-sidecar:0.1.0-test --version` 输出 `netvfs-sidecar 0.1.0`。

### 22.2 真实 OpenClaw 2026.10.9 k3s 端到端（形态 B）

Pod `sqlite-dsvfs-lab/openclaw-quarantine-lab`（node `v24.22.2`，OpenClaw `2026.10.9 (8b18b55)`），把 `/hot/ws-lab/{state,home}` 复制到 `/hot/sidecar-e2e`，Gateway 端口 18791，agent 库 `openclaw-agent.sqlite` 为 421,224,448 B。Ubuntu 24.04（rustc 1.98.0）构建的 release sidecar 在 Pod 内运行，本地热卷为 `/hot`，`/pvc/sidecar-e2e/agent-durable` 位于 NFSv4.2 PVC（`--ttl-ms 10000 --tick-interval-ms 20 --flush-interval-ms 100`，控制面 `unix:/tmp/sidecar-e2e.sock`）。

| 步骤 | 命令 / 方法 | 结果 |
|---|---|---|
| Seed | `netvfs-sidecar seed --snapshot <agent db> --durable-dir /pvc/sidecar-e2e/agent-durable --page-size 4096` | 421,224,448 B 复制为 `snapshot.db`，耗时 1,599 ms；`state.json` `seq=0`；`policy.json` 默认值 |
| 启动 sidecar | `run`，租约 token `oc-sidecar-e2e` | `ready` 且 `state.seq=0`；`owner.json` epoch 1、TTL 10,000 ms；`control_listening unix:/tmp/sidecar-e2e.sock` |
| Gateway 启动 + WS 探针 | `openclaw gateway run --allow-unconfigured`；探针 `health`/`sessions.list`/`chat.history` | 启动后约 19 s 监听；探针 `ok=true`（health 1,415.5 ms，18 插件 / 0 错误）；会话 `agent:main:main`、`sessionId=130d6316-c3f8-4352-a5e8-4d640e8eec3d`；`totalMessages=1`、内容 `"hi"`；sidecar 已发布 `seq=1`（1 个 patch、2 页、8,192 B） |
| 通过 WS 追加消息 | `openclaw gateway call chat.send --params '{"sessionKey":"agent:main:main","message":"sidecar e2e follow-up","idempotencyKey":"sidecar-e2e-followup-1"}'` | `{"runId":"sidecar-e2e-followup-1","status":"started","messageSeq":2}`；实验环境无模型凭据，无 assistant 回复（user 消息已落库） |
| 追加后 WS 探针 | 同一探针，`limit=10` | `totalMessages=2`：`[user "hi", user "sidecar e2e follow-up"]`（第二条时间戳 1798089194448）；sidecar `seq=8`，写入 8 个 patch / 清理 7 个（保留 `patch-00000008.dsp`，41,036 B），应用 88 页，`snapshot_apply_bytes=360,448`，`db_size=421,228,544` |
| 停止 sidecar | `ctl flush`（flushed 0，已追平）后 `ctl stop` | `event=stopped`、`seq=8`、`fenced=false`；`owner.json` 已删除；`claim-1` 保留；`state.json` `updated_at=2026-12-24T05:13:20.211Z` |
| 校验 durable 快照 | Node `node:sqlite` 只读打开 `/pvc/.../snapshot.db` | `PRAGMA integrity_check` → `ok`；SHA-256 `fc8c1c9d347b2937aeb4052b521980736dd39160705f19c7e36b8b09393430ff` |
| 恢复 | 停 Gateway 后执行 `netvfs-sidecar restore --durable-dir /pvc/sidecar-e2e/agent-durable --target <本地 agent 库>` | 1,699 ms；`bytes=421,228,544`，`recovered_patches=0`，删除目标 `-wal`/`-shm`，释放租约；恢复后的本地库 SHA-256 与 durable 快照一致 |
| 冷重启 + WS 探针 | 从恢复后的本地库重启 Gateway，带 session/content 期望运行探针 | 17 s 后监听；探针 `ok=true`，5 项检查全过；`totalMessages=2`，内容 `["hi", "sidecar e2e follow-up"]` |

归档：[`../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`](../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json)（探针摘要、消息、计数、哈希；未记录 Gateway token）。范围与限制：只同步 agent 库，较小的 state 库留在本地 `/hot`；实验环境无模型凭据，`chat.send` 的 run 没有产生 assistant 消息；`flush`/`stop` 与 restore 在 Gateway 停止前完成，正常关闭删除 WAL 的路径由单元/集成测试而非本次运行验证；未覆盖持续模型 turn 负载与掉电；运行后已清理 Pod 内测试目录与二进制。

### 22.3 v0.2.5 发布二进制复跑与正常关闭 WAL unlink 端到端（2026-12-24）

在 Pod 内下载已发布资产 `netvfs-sidecar-0.1.0-linux-x86_64`（SHA-256 `c0f62987…e86379781`），对全新的 `/hot/sidecar-e2e-v3` 与 `/pvc/sidecar-e2e-v3/agent-durable` 复跑（Gateway 端口 18793/18794）。基线 WS 探针 `totalMessages=1`（`"hi"`）；`chat.send` 传入 `message="sidecar e2e compare v3b"`、`idempotencyKey="sidecar-e2e-compare-v3b-1"` 返回 `messageSeq=2`。异步模型请求仍返回 HTTP 403（地区不支持），OpenClaw 追加了一条 `custom` 错误消息；最终历史包含两条 user 消息与该 custom 消息。sidecar 从 `seq=1` 恢复，捕获 12 次提交并写成 9 个 patch（128 页，`snapshot_apply_bytes=524,288`），达到 `seq=10`、`db_size=421,240,832`。SIGTERM 后 Gateway 日志记录 10,515 ms 正常关闭，`-wal` 从 354,352 B 截断为 0 B。`snapshot.db` 与正常关闭后的本地 agent 库逐字节一致（`SHA-256 9b429fbd…ab4d66f5`，102,842 页中 0 页不同）。`restore` 耗时 1,024 ms 且 SHA-256 一致；冷重启后的 Gateway WS 探针 5 项检查全过，`totalMessages=3`。

同一 Pod 内的确定性 Node 24 `node:sqlite` 测试直接覆盖了 unlink 路径：sidecar tick 设为 2,000 ms，应用提交 `row1` 后保持连接打开，让 sidecar 打开 WAL 并捕获 row1；随后提交 `row2` 并调用 `DatabaseSync.close()`，在下一个 tick 前删除了 `-wal`（关闭前 8,272 B）与 `-shm`（`walExists=false`、`shmExists=false`）。sidecar 下一 tick 从已 unlink 的 inode 排空提交（`captured_commits=2`、`patches_written=2`、`seq=2`、2 页）；`restore` 返回 `seed`、`row1`、`row2` 三行且 `integrity_check=ok`。

归档：[`../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`](../../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json)。本次复跑替代了前一次“WAL unlink 未在真实运行中验证”的限制；剩余限制为单个 agent 库、无持续模型负载、无并发会话、无掉电验证、未同步 state 库。

### 22.4 Pod 删除终止顺序：sidecar 退出后主容器仍在写（已修复并验证，2026-12-24）

**复现的故障。** Kubernetes 普通容器会并发收到 SIGTERM。按此前推荐的清单（sidecar `preStop: ctl stop`），sidecar 可能在主容器仍处于优雅关闭写入期时退出；这些已提交 WAL 帧随后随 Pod 的 `emptyDir` 一起丢失。旧 `ctl stop` 也会在排空/flush pending WAL 之前返回。下面基线特意用已修复的二进制搭配旧普通容器清单，以把终止顺序问题与最终 flush 修复隔离开。

**修复。** Unix SIGTERM/SIGINT 退出前执行最终 `drain_all_and_flush` + 租约释放；`--drain-timeout-ms`（默认 0，仅最终 flush）、`--drain-quiet-ms`（默认 1000，WAL 缺失/0 字节且无变化后提前结束）、`--finish-timeout-ms`（默认 5000，收尾/回复等待）约束收尾时间。`ctl stop` 与 `ctl drain` 只在最终排空/flush 且释放租约后回复；`ctl drain` 在应用关闭期间持续发布，直到超时或静默窗口（`ctl` 默认 15000/1000 ms）。`status` 含 `draining`；`stopped` 含 `flushed`、`final_flush_ok`、`released`；`drain_complete` 报告 `reason`（`quiet`/`timeout`）、`elapsed_ms`、`seq`、`wal_bytes`。主循环退出前等待最终回复刷新；最终 flush 不会被中途截断，硬边界是 `terminationGracePeriodSeconds`。部署建议：K8s 1.29+ 原生 sidecar（`initContainers` + `restartPolicy: Always`，最后终止）只需默认 drain 超时；普通容器使用 `run --drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` 并用相同预算的 `preStop: ctl ... drain`，同时 `terminationGracePeriodSeconds` 大于 drain + finish + 余量。普通容器不再推荐仅 `preStop: ctl stop`。

**验证。** k3s `v1.30.5+k3s1`（`k3s-103`，namespace `sqlite-dsvfs-lab`，RWX NFS PVC `sqlite-dsvfs-pvc`），`terminationGracePeriodSeconds=30`，`kubectl delete pod --wait=true`。合成 Node 24 应用在 `/hot`（`emptyDir`，`WAL` + `synchronous=NORMAL`）上使用 `node:sqlite` `DatabaseSync`：seed 建 1 行；应用插入 3 条 start 行，收到 SIGTERM 后每 200 ms 写 1 条 shutdown 行、共 24 条（约 4.6 s），再 `DatabaseSync.close()` 删除 `-wal`/`-shm` 并退出 0。sidecar 为 `v0.2.5` 之后工作树的本地 release 构建（SHA-256 `0933f4a314b3acf4bf4e92506386e2f5891333454c334862b917fd5ba8a95076`，非已发布资产）。校验 Pod 在 restore 前确认没有 `owner.json`，将 `snapshot.db` 恢复到独立路径，执行 `PRAGMA integrity_check`，统计行数并比较快照与恢复库 SHA-256。

| 场景 | sidecar 与应用关闭时序 | durable 状态 / 恢复行数 | 快照与恢复校验 | `delete pod` 耗时 |
|---|---|---|---|---:|
| 基线：普通容器 + `preStop: ctl stop` | 应用 SIGTERM `16:51:58.187+08:00`，关闭 `16:52:02.803`；sidecar 于 `16:51:58.215` 停止（早 4,588 ms） | `seq=2`、`flushed=1`、`updated_at=08:51:58.208Z`；24 条 shutdown 行仅持久化 1 条（丢 23 条；总计 5 行 = seed 1 + start 3 + shutdown 1） | 12,288 B，SHA-256 `83c20fbe…b9b7`，`integrity_check=ok`，快照与恢复库一致，恢复前 owner 不存在 | 5,819 ms |
| K8s 1.29+ 原生 sidecar（`initContainers`、`restartPolicy: Always`，无 `preStop`） | 应用 SIGTERM `16:51:23.073+08:00`，关闭 `16:51:27.690`；sidecar 于 `16:51:27.774` 收到信号，`16:51:27.775` 停止（应用关闭后 84 ms） | `seq=25`、`final_flush_ok=true`、`released=true`、`updated_at=08:51:27.716Z`；24/24 条 shutdown 行持久化（总计 28 行，24 个不同 seq） | 12,288 B，SHA-256 `f23ebf63…b12`，`integrity_check=ok`，快照与恢复库一致，恢复前 owner 不存在 | 5,879 ms |
| 普通容器 + 预算 `12000`/`1000`/`5000` ms + `preStop: ctl drain` | 应用 SIGTERM `16:52:32.694+08:00`，关闭 `16:52:37.310`；`drain_complete` `16:52:38.333`（`reason=quiet`、`elapsed_ms=5617`、`wal_bytes=0`），`16:52:38.335` 停止 | `seq=25`、`final_flush_ok=true`、`released=true`、`updated_at=08:52:37.326Z`；24/24 条 shutdown 行持久化（总计 28 行，24 个不同 seq） | 12,288 B，SHA-256 `64cd5ed9…506c`，`integrity_check=ok`，快照与恢复库一致，恢复前 owner 不存在 | 6,419 ms |

Rust 验证：Ubuntu 24.04（rustc 1.98.0）51/51、MSRV 1.71.0 + vendored 依赖 51/51、Windows（rustc 1.94.0）40/40（跳过 5 项仅 Unix 测试）。新增 `sidecar/tests/shutdown.rs`（5/5）覆盖 `ctl stop` 最终 flush/租约释放、SIGTERM 最终 flush、SIGTERM + `--drain-timeout-ms` 在信号后继续写入、`ctl drain` quiet 完成与 `ctl drain` 超时。归档：[`../../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json`](../../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json)。范围：使用合成 Node 24 应用而非 OpenClaw（OpenClaw sidecar 运行见 §22.2–§22.3）；未覆盖 SIGKILL、宽限期到期、断电、持续负载与多副本写入。

### 22.5 同步门禁、动态多 agent 库与 stale WAL 尾帧修复（2026-12-25）

**背景与实现。** OpenClaw `2026.10.9` 的 `agents/<id>/agent/codex-home/` 下会按 agent 动态创建 `state_5/logs_2/goals_1/memories_1/queue_1/thread_history_1.sqlite`，`openclaw agents add <id>` 在 Gateway 运行期间热加载并创建新 agent 的库，首次 `chat.send` 才创建 legacy `openclaw-agent.sqlite` 与 `thread_history_1.sqlite`。只盯固定 `--wal-path` 会漏掉这些库，因此 sidecar 增加多 agent 模式（`run --agents-root DIR --durable-root DIR`）：

- 启动时与每 `--discover-interval-ms`（默认 100，最小 5）递归扫描 `agents/` 下深度 ≤ 8 的 `*.sqlite`/`*.db`，校验 SQLite 文件头后纳入管理；运行期新库在下一次扫描时自动 seed（`seeded_new_agent_db`）并加入聚合门禁。
- legacy `agents/<id>/agent/openclaw-agent.sqlite` → id `<id>`、durable `<durable-root>/<id>`；其它嵌套路径 → id 为相对路径、durable `<durable-root>/.dbs/<relative-path>`。
- 启动时遍历 durable 顶层 legacy 目录与 `.dbs` 递归项，本地缺失的库自动恢复（`restored_missing_local`）。
- `--gate-listen ADDR` 提供 `GET /ready`（门禁开启 200 / 关闭 503，JSON 含 `gate`）与 `GET /live`（始终 200）。每库 `pending_bytes = max(实时未读 WAL 字节, 最近捕获提示) + staged 估算字节`；`pending_bytes>0` 持续超过 `--sync-stall-timeout-ms`（默认 30000）或 `fenced`/`stopping` 时门禁关闭；零库/零写入保持 open。聚合 `reason` 优先级 `stopping` > `fenced` > `sync_stalled` > `pending` > `ok`。`ping`、`gate` 与 HTTP 探针读取无锁快照，不取 publisher 锁；`status` 取 `Shared.dbs` 锁，不用于 liveness。`ctl` 新增 `gate` 命令与 `--require-gate` 断言。
- 门禁是 readiness/Service 信号（主容器 NotReady、从 Service 摘流量），不阻塞未修改应用进程内的本地写入。

**真实 OpenClaw stale WAL 尾帧缺陷与修复。** SQLite 的 `PASSIVE`/`RESTART` checkpoint 不截断 WAL，新 generation 只覆盖前 N 帧，尾部残留旧 salt 的 stale frames（本次真实样本 WAL 1.37 MB，仅 5 帧有效）。旧实现按 `wal_size - cursor` 计算 pending，publisher 捕获到最后一个有效帧后仍把 stale 尾部计为未读，空闲 3 s 后误报 `sync_stalled` 并使主容器 NotReady。修复：`sidecar/src/wal.rs` 新增 `unread_wal_bytes`（解析 WAL 头与游标处 24 字节帧头；`pgno==0` 或帧 salt 与 WAL 头 salt 不一致时返回 0）与 `WalFollower::unread_bytes`（Unix 优先用 held fd，路径被替换时重开）；`publisher.rs` 的 `pending_wal_bytes` 与 `control.rs` 的 `DbGate::live_wal_unread` 改为使用该逻辑，并与 `pending_wal_hint` 取最大值。`tests/gate.rs` 新增 `gate_ignores_stale_wal_tail_and_detects_reused_frame_slots` 回归。

**k3s 实测。** Pod `sqlite-dsvfs-lab/openclaw-sidecar-gate-lab`（node `k3s-103`，IP `10.42.1.11`，`startedAt=2026-12-25T03:10:41Z`，k3s `v1.30.5+k3s1`），OpenClaw `2026.10.9 (8b18b55)`，Node `v24.22.2`。sidecar 为 `v0.2.6` 之后工作树构建（SHA-256 `37d678e74ba234efea87276c9dbaef74ee32da7e55cd7ef3101c71730705b900`，1,352,384 B，rustc 1.98.0），多 agent 模式 `--agents-root=/hot/oc-gate-lab/state/agents --durable-root=/pvc/sidecar-gate-lab/durable --control=tcp:0.0.0.0:19091 --gate-listen=0.0.0.0:19090 --sync-stall-timeout-ms=3000 --ttl-ms=30000 --discover-interval-ms=200 --flush-interval-ms=100`；主容器 readiness 指向 `/ready:19090`，sidecar readiness/liveness 指向 `/live:19090`。

| 场景 | 操作 | 观测结果 |
|---|---|---|
| 1. 库未创建 | agents 目录与 DB 均不存在，等待 4.5 s（> 3 s 窗口） | `/ready` 200、`/live` 200；`ctl --require-gate ping` pid=1 `gate_open=true` pending 0、`heartbeat_age_ms=16`、`db_count=0`；Pod Ready，restarts=0 |
| 2. 主容器暂无写入 | 启动 Gateway，生成 main/helper 各 5 个 codex-home DB；空闲 4.5 s | 发现 10 库并全部 seed（`seq=1`），`pending=0`、gate open；空闲后 `/ready` 200、Pod Ready |
| 3. 动态 subagent 建库 | `openclaw agents add sub2`，再对 main/helper/sub2 执行 `chat.send` | 3 s 内发现 sub2 的 5 个 codex-home DB（共 15）；2 s 内新增 3 个 legacy `openclaw-agent.sqlite`（id `main`/`helper`/`sub2`）与 3 个 `thread_history_1.sqlite`（共 21，加样本库共 22）；durable 映射为顶层 `<id>` 与 `.dbs/<relative>`；gate open、pending 0、`/ready` 200 |
| 4. 正常写入 | 对 main `chat.send`，对 `gate-lab` 样本写 2 行 | main `seq` 8→16（`db_size` 684,032→708,608），`gate-lab` `seq` 1→2（2 次提交合并为 1 个 patch）；gate open、pending 0、`/ready` 200 |
| 5. 发布停滞 | 将 `durable/gate-lab/patches` 改名并 `touch patches`，写 `pubstall-1` | 2 s 内 `/ready` 503、Pod Ready False、主容器 ready=false、sidecar ready=true restarts=0、`/live` 200；`ping` `heartbeat_age_ms=12`、`gate_open=false`；`gate-lab` `pending=4136`（`wal_unread=0`、`staged=4136`）、`unsynced_ms=4084`、`reason=sync_stalled`、`seq` 停在 2；日志 `publish_failed ERR_PATCH_WRITE`（`File exists (os error 17)`）；恢复目录后 1 s 内 `/ready` 200、Pod Ready、`seq=3`、pending 0 |
| 6. 捕获停摆 | `ctl pause` 后写 `capstall-1` | 2 s 内 `/ready` 503、Pod Ready False、主容器 ready=false、sidecar ready=true restarts=0、`/live` 200；`ping` `heartbeat_age_ms=8`、`gate_open=false`；`gate-lab` `pending=4120`（`wal_unread=4120`、`staged=0`）、`unsynced_ms=4113`、`paused=true`、`seq` 停在 3；`ctl resume` 后 1 s 内 `/ready` 200、Pod Ready、`seq=4`、pending 0（resume 同步回复仍可能带 pre-resume pending 快照，下一 tick 恢复） |

结束状态：`status` 22 个库全部 `reason=ok`、`gate_open=true`、pending 0；Pod Ready 2/2、restarts=0、`startedAt` 全程未变；`ctl stop` 返回 `ok=true`、`flushed=0`、`final_flush_ok=true`、`released=true`，22 个库全部释放。

**恢复校验。** 删除 lab Pod 后，在 `openclaw-quarantine-lab` 用同一二进制对 4 个 durable 样本执行 `restore`（`recovered_patches=0`，无残留 sidecar），比较快照与恢复库 SHA-256 并执行 `PRAGMA integrity_check`。样本取自 Pod 删除后的最终 durable：`ctl stop` 后 lab Pod 仍在运行，sidecar 容器按 `restartPolicy: Always` 重启并继续发布 OpenClaw 的后续写入（含重启后重扫 WAL），因此样本 `seq`/大小略高于 stop 时刻（例如 `main` 17→18、`helper/logs_2` 18→20、`gate-lab` 4→5）：

| durable | 恢复目标 | bytes | seq | SHA-256（快照=恢复库） | `integrity_check` |
|---|---|---:|---:|---|---|
| `gate-lab` | `/hot/restore-check-20261225/gate-lab/agent/openclaw-agent.sqlite` | 8,192 | 5 | `6c37ad50…28a61a7` | ok；`notes` 5 行：`seed`、`normal-2`、`normal-1`、`pubstall-1`、`capstall-1` |
| `main` | `/hot/restore-check-20261225/main/agent/openclaw-agent.sqlite` | 708,608 | 18 | `7e15ec66…27827d5` | ok |
| `.dbs/sub2/agent/codex-home/state_5.sqlite` | `/hot/restore-check-20261225/sub2/agent/codex-home/state_5.sqlite` | 278,528 | 5 | `662e9796…d553247` | ok |
| `.dbs/helper/agent/codex-home/logs_2.sqlite` | `/hot/restore-check-20261225/helper/agent/codex-home/logs_2.sqlite` | 581,632 | 20 | `9e70a3e8…db1407de` | ok |

Rust 验证：Ubuntu 24.04（rustc 1.98.0）61/61、Windows（rustc 1.94.0）50/50。新增 `sidecar/tests/gate.rs`（7）与 `sidecar/tests/dynamic_agents.rs`（2），覆盖零库/零写入、未读 WAL 超窗与 flush 恢复、staged 停滞、多库聚合、stale WAL 尾帧与复用帧槽、fence、ping/live 锁隔离，以及动态 subagent 库发现/缺失本地恢复和仅嵌套 codex-home 场景。归档：[`../../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`](../../examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json)；清单：[`../../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`](../../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml)。范围：本节运行当时尚未管理全局 `state/openclaw.sqlite`（该缺口已由 §25 补齐并验证）；未覆盖持续模型 turn 负载、SIGKILL/宽限期到期、掉电与多副本写入；运行后已删除 lab Pod 与测试状态。

## 23. k3s 上原生裸库 ↔ SnapshotApply 部署切换的 WebSocket 端到端验证（2026-12-26）

**范围与集成修复。** 将原生迁移提交 `ec53578`（快照内容身份校验、`durableDbPath` 接管、handoff 辅助函数、`shutdownSignals`）与 `7efe09f`（SIGTERM/租约竞争测试稳定化）合并到 `main` 后，在 k3s 实验环境验证。合并暴露出与 §20.2 发布 worker 的集成缺口：`snapshot-publisher-worker.ts` 写 `state.json` 时未带新的 `snapshot` 身份，且 `applyWorkerSync()` 会把内存状态中的身份丢掉，导致干净关闭写出的对齐标记在下次打开时被判 `durable state identity missing`，跳过恢复测试失败。现已让 worker 通过 `snapshotIdentityForPath()` 计算身份（跨 flush 复用 page-1 头缓存）并写入 `state.json`，async/sync 两条 `applyWorkerSync()` 在收到 worker 状态更新后按持久化 `state.json` 刷新 `state.snapshot`。

在 k3s Pod `openclaw-quarantine-lab`（Node `v24.22.2`、SQLite `3.53.4`）中的驱动验证：`node --test test/*.test.ts` 共 **82 tests / 78 pass / 0 fail / 4 skipped**（需要原生 `.so` 的用例），21,136 ms；`snapshot-apply.test.ts` 14/14、`snapshot-apply-sync.test.ts` 19/19；`npm run typecheck` 通过。将仓库内的 Linux x86_64 `netvfs.so`（44,472 B，sha256 `6dda4664…d30ac991`）挂入 Pod 并设置 `NETVFS_SO` 重跑同一套测试：**82 tests / 81 pass / 0 fail / 1 skipped**，21,142 ms，3 项 netvfs 用例（`inline netvfs integration…`、`netvfs inline group=1…`、`netvfs journal_cache…`）全部通过。唯一剩余跳过项是 `sharded mode against the compiled shardvfs extension`；`shardvfs.c`/`shardvfs.so` 在仓库中仅有设计、尚未实现，因此暂时无法补该 `.so`。本地 Windows 运行（无法加载 Linux ELF）保持相同的 4 项跳过。

**WebSocket 端到端环境。** 单副本 `strategy.type: Recreate` 的 Deployment（`native-switch-ws-lab`，`k3s-103`，镜像 `agentteams-harness-openclaw:v1.2.8`，PVC `sqlite-dsvfs-pvc` 以 NFSv4.2 挂载到 `/pvc`，本地热副本用 `emptyDir` 挂 `/hot`）运行一个带 JSON WebSocket 接口的合成 Node 24 应用（ClusterIP Service：`ws://native-switch-ws-lab.sqlite-dsvfs-lab.svc.cluster.local:18820`）。`MODE=native` 用 `node:sqlite` 直接打开 `/pvc/native-switch-20261226/state/state.db`（`journal_mode=PERSIST`、`synchronous=FULL`）；`MODE=snapshot-apply` 使用 `openOpenClawSnapshotApplyDatabaseSync("/hot/state.db", "/pvc/.../state/.snapshot-apply", { durableDbPath: "../state.db", fastLocalPath: true, shutdownSignals: true })`。探针通过 WebSocket 调用 `health`、`chat.send`、`chat.history`。可复用脚本：`examples/k8s/native-switch-ws-app.mjs`、`native-switch-ws-probe.mjs`、`native-switch-handoff-check.mjs`。

| 步骤 | 操作与观察 |
|---|---|
| 1. 原生基线 | 原生 Deployment 就绪；WS 探针 `native-1` 通过（`health.mode=native`，1 条消息）；原生在 20,480 B 的 `state.db` 旁留下 21,032 B `state.db-journal` |
| 2. 切到 SnapshotApply | 对同一 Deployment 应用 `MODE=snapshot-apply`，Pod `...-dkq8q` 被替换为 `...-cpz5c`；应用接管 `state.db`，删除 `state.db-journal`，写出 `seq=0` 且带 `snapshot` 身份（`dev/ino/size/mtime_ns/ctime_ns/change_counter/header_sha256`）的 `state.json`，从 durable 恢复 20,480 B（`restoreInfo.source=durable`、`patches=0`）；WS 探针 `snapshot-apply-1` 返回 `["native-1","snapshot-apply-1"]`，state `seq=1` |
| 3. 活跃租约拦截 | 在 SnapshotApply Pod 持有租约期间运行 `native-switch-handoff-check.mjs`，返回 `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`（`lease_active=true`） |
| 4. 切回原生 | 旧 SnapshotApply Pod 经默认 SIGTERM 处理器干净退出（冲刷 patch、释放租约、写对齐标记）；原生模式 initContainer handoff 校验返回 `ok=true`（`clean SnapshotApply handoff state`、`lease_active=false`、无 durable sidecar）；新 Pod `...-rhx89` 启动，WS 探针 `native-2` 返回 3 条消息（`["native-1","snapshot-apply-1","native-2"]`） |
| 5. 原生写入后重新接管 | 原生 Pod `...-ph764` 留下 21,032 B `state.db-journal`；再次切回 SnapshotApply 后 Pod `...-nkjs2` 刷新快照身份（`change_counter` 3→4、新 `header_sha256`）；WS 探针 `snapshot-apply-2` 返回全部 4 条消息，`seq=2`，清理后仅保留 `patch-00000002.dsp` |
| 6. 再次干净切换 | 原生 initContainer 校验通过（`seq=2`）；WS 探针 `native-3` 返回 5 条消息（`["native-1","snapshot-apply-1","native-2","snapshot-apply-2","native-3"]`）；最终 `PRAGMA integrity_check=ok`、5 行 |
| 7. 副本负向校验 | 在 PVC 的状态副本上：干净副本通过；伪造 pending patch 被拒（`1 pending patch(es) with seq > 2`）；原生改动后的快照被拒（`durable snapshot content differs from the identity recorded in state.json`）；缺少身份被拒（`ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING`）；存在 pending patch 且快照被原生改动时打开 SnapshotApply 抛 `ERR_DURABLE_SNAPSHOT_MODIFIED` |
| 7b. pending patch + 身份不变 WAL 专项 | 新增聚焦回归测试：WAL 模式下的原生写者在 `wal_autocheckpoint=0` 下修改既有页后被 SIGKILL，主库大小、change counter 与头部哈希均保持不变，只有 `state.db-wal`/`-shm` 携带提交。测试先断言打开前主库身份字段未变，再断言存在 pending patch 时打开抛 `ERR_DURABLE_SNAPSHOT_MODIFIED`（`pending_patches=1`），原生 WAL 提交被保留且 pending patch 留给人工恢复。拦截依赖 `resolveDurableSnapshotStartup` 中的 `recovery.recovered` 分支（只要检测/恢复过 sidecar，即使 `sameSnapshotContentIdentity` 仍相等也拒绝 pending 重放），而不仅靠内容身份字段比对。k3s `snapshot-apply.test.ts` 14/14 通过；全量（`NETVFS_SO`）82 tests / 81 pass / 1 skipped |
| 8. 原生 Pod 重启发现 | 原生写入后再删除原生 Pod，长期无条件运行的 initContainer handoff 校验失败（`Init:CrashLoopBackOff`）：原因为 PERSIST 留下的 `durable snapshot has SQLite sidecar files (-wal/-shm/-journal)`；且原生写入后的内容身份与 `state.json` 不一致（步骤 7 已证）。重新应用 SnapshotApply 可接管 5 条消息并刷新身份，之后切回原生 initContainer 再次通过（探针 `10-final-native-clean-handoff.json`）。`docs/migration-runbook.md`、`docs/zh-CN/migration-runbook.md` 与 `examples/k8s/snapshot-apply-switch.yaml` 已改为在切换前用一次性 Job/preflight 执行校验，不再建议长期原生 Deployment 使用无条件 initContainer |

范围：验证对象是真实 k3s Recreate Deployment 生命周期与 NFSv4.2 PVC 上的合成 Node 24 WebSocket 应用（非真实 OpenClaw Gateway；真实 Gateway 内嵌 SnapshotApply 仍受 §18.3 多句柄限制）。k3s WebSocket 端到端本轮未做 SIGKILL/崩溃注入；崩溃恢复与身份冲突由 82 项驱动测试（含 killed native WAL writer 专项回归）及 PVC 副本负向校验覆盖。归档：[`../../examples/k8s/results/native-switch-ws-k3s-20261226.json`](../../examples/k8s/results/native-switch-ws-k3s-20261226.json)。

## 24. 真实 OpenClaw 镜像端到端：pending patch + 身份不变的 native WAL 提交（2026-12-26）

**环境。** 基于真实 OpenClaw 基础镜像 `higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8@sha256:19253e45…531a3` 构建派生镜像 `sqlite-netvfs-openclaw-lab:e2e-20261226`（镜像 ID `sha256:0ba3b5d3…f5713`；OpenClaw `2026.10.9 (8b18b55)`、Node `v24.22.2`、SQLite `3.53.4`、驱动 `0.2.7`）。运行在 Ubuntu Docker 主机（Docker `29.6.1`，ext4 bind mount，`docker run --init`）：Ubuntu k3s containerd 没有该基础镜像，CentOS k3s worker 根盘仅剩 6.2 GB 放不下 8.1 GB 镜像；所用基础镜像 digest 与 k3s 实验 Pod 镜像一致。Runner（`examples/openclaw-migration/tools/openclaw_native_handoff_e2e.mjs`）以 `OPENCLAW_STATE_DIR=/work/run/durable-state` 启动真实 Gateway；Gateway 停止期间由独立 Node 进程驱动 SnapshotApply（`durableDir=.snapshot-apply`、`durableDbPath=../agents/main/agent/openclaw-agent.sqlite`、`fastLocalPath: true`）；通过 `openclaw gateway call chat.send|chat.history` 走 WebSocket。54 项断言全部通过；归档：[`../../examples/openclaw-migration/results/openclaw-real-image-native-handoff-e2e-20261226.json`](../../examples/openclaw-migration/results/openclaw-real-image-native-handoff-e2e-20261226.json)。

| 步骤 | 操作与观察 |
|---|---|
| 1. 原生基线 | Gateway 13.5 s 到达 `[gateway] ready`；基线 `chat.send` 落盘并出现在 `chat.history`。SIGTERM 干净退出（exit 0，17.9 s）。durable agent 库：696,320 B、`change_counter=4`、头部 `b95f0600…`；干净关闭留下 0 字节 `-wal` 与 32,768 B `-shm`（OpenClaw 正常关闭行为）。用户消息事件以 zstd 压缩在 `event_zstd` 中；runner 同时解码 `event_json` 与 `event_zstd`。 |
| 2. SnapshotApply 接管 | 新 local path 打开：`restoreInfo.source=durable`、`seq=0`，恢复 696,320 B。向 `nv_handoff_probe` 插入一行并 `flush()`：`seq=1`，durable 库 700,416 B、`change_counter=5`、头部 `f2e89c67…`，`patch-00000001.dsp` 20,536 B；关闭后 durable 无 sidecar。复制最新 patch 为 `patch-00000002.dsp`（20,536 B，sha256 同为 `c933e325…`），构造领先 `seq=1` 的 1 个 pending patch。 |
| 3. 原生旁路 WAL 提交 | 原生 Gateway 在同一 durable state 目录重启，发送旁路消息，`chat.history` 同时显示 baseline 与 bypass。133 ms 后 SIGKILL 整个进程组。主库身份从 ready 到 send 再到 kill 始终不变：700,416 B、`change_counter=5`、头部 `f2e89c67…`；ready 到 kill 的 mtime/ctime 也未变化，说明旁路 chat 本身没有触碰主库文件。sidecar：`-wal` 251,352 B（61 帧、5 个 commit 帧、最大 DB 171 页）、`-shm` 32,768 B。主库 + WAL + SHM 的副本 `integrity_check=ok`，包含 baseline、bypass 与 probe 行。 |
| 4. pending patch 拒绝 | 新 local path 打开 SnapshotApply 抛 `ERR_DURABLE_SNAPSHOT_MODIFIED`（`pending_patches=1`）；失败的打开未创建新的本地热库。恢复流程 checkpoint WAL 并清理全部 sidecar；`state.json` 与 pending patch 前后逐字节一致。恢复后的 durable 库 `integrity_check=ok`，baseline、bypass 与 probe 行均保留。**关键观察：** checkpoint 之后内容身份仍不变（700,416 B、`change_counter=5`、头部 `f2e89c67…`），只有 `mtime_ns`/`ctime_ns` 变化（`1798263073087326775` → `1798263096917771777`）。拒绝由 `resolveDurableSnapshotStartup` 的 `recovery.recovered` 分支触发，而非内容身份漂移。 |
| 5. 移除 pending 后重新对齐 | 将 `patch-00000002.dsp` 移到 `.snapshot-apply/quarantine/`。新 local path 打开成功：`restoreInfo.source=durable`、`recovered_patches=0`、`patches=1`（保留已应用的 `seq=1`），`seq` 仍为 1。由于内容身份仍相等，`state.json` 通过变化的 stat 字段（`mtime_ns`/`ctime_ns`）刷新 snapshot 身份；`integrity_check=ok`，baseline + bypass + probe 行均在。 |
| 6. 对齐后原生重启 | 原生 Gateway 重启（15.5 s ready），最终写入前 `chat.history` 显示 baseline + bypass，写入后显示 baseline + bypass + final；SIGTERM 干净退出（exit 0，0.8 s）。durable 库：724,992 B、`change_counter=6`、头部 `b5773c36…`；副本 `integrity_check=ok`，baseline/bypass/final 标记均存在（计数随 OpenClaw 上下文事件变化，断言要求 ≥1），probe 行仍为 1。`state.json` 保持 `seq=1` 与步骤 5 的 snapshot 身份；隔离的 pending patch 仍在。 |

**对 E 场景的确认。** 真实 OpenClaw Gateway 复现了身份不变的 WAL 旁路：纯数据 WAL 提交不改变主库大小、change counter 与头部哈希，甚至 checkpoint 后也只改变 mtime/ctime。存在 pending patch 时，SnapshotApply 因 sidecar recovery 而拒绝；移除 pending patch 后，下一次打开接管原生提交并刷新 stat 身份。这确认 §23 步骤 7b 的聚焦回归测试与真实 OpenClaw 行为一致。

**范围与限制。** 本测试使用真实 OpenClaw 镜像与真实 Gateway，但 SnapshotApply 在 Gateway 停止期间由独立 Node 进程驱动（§18.3 的真实 Gateway 内嵌 preload 多句柄限制仍存在）。主机是 Ubuntu Docker + ext4 bind mount，不是 k3s/NFS；基础镜像 digest 与 k3s 实验镜像一致。pending patch 通过复制最新已应用 patch 构造，与聚焦回归测试一致。未配置模型 provider：`chat.send` 会触发 embedded run 并在模型端点返回 403，但用户消息在该失败前已落盘；模型生成不在范围内。干净关闭留下 0 字节 `-wal` 与 32 KiB `-shm`；SIGKILL 留下非空 WAL。容器使用 `docker run --init` 运行；没有 init 进程时，OpenClaw 的 spawn-broker 清理会留下僵尸进程，Gateway 在写完 clean-close receipt 后以 exit 1 退出，但 WAL 仍被截断。若某个通用 WAL 写者在重启前 checkpoint 并删除全部 sidecar，纯数据提交只会留下 mtime/ctime 漂移，当前 pending-patch 守卫不会把它当作内容变化；当前拒绝依赖 sidecar recovery（`recovery.recovered`）。可复用文件：`examples/openclaw-migration/tools/openclaw_native_handoff_e2e.mjs`、`examples/openclaw-migration/image/Dockerfile`、`examples/openclaw-migration/image/README.md`。

## 25. 全新 OpenClaw Pod：空 durable 动态 seed、全局 state 库与空 emptyDir 自动恢复（2026-12-26）

**问题复现。** 全新 OpenClaw Pod 的 `/hot` 与 PVC durable 均为空，sidecar 作为原生 init container 先于 Gateway 启动。真实 OpenClaw 镜像启动时先在 `$OPENCLAW_STATE_DIR/state/openclaw.sqlite` 创建全局 state 库（实测启动后约 1.4 MB，并伴随 WAL），首次 `chat.send` 才在 `agents/main/agent/` 下创建 legacy agent 库及 `codex-home/*.sqlite`。旧多 agent 模式只扫描 `--agents-root=/hot/state/agents`，因此启动时 `db_count=0`，Gateway 写出全局库后 durable 目录仍没有任何对象，PVC 缺少 state 库的持久化副本；单库 `run` 在空 durable 下则报 `durable dir ... is not initialized (missing state.json/snapshot.db); run seed first`，且旧逻辑在报错前已获取租约并遗留 `leases/claim-1`。

**实现。**
- 多 agent 模式自动管理全局 state 库：当 `--agents-root` 目录名为 `agents` 时，默认管理 `DIR/../state/openclaw.sqlite`，id 为 `state/openclaw.sqlite`，durable 映射到 `<durable-root>/.state/openclaw.sqlite`；`--state-db PATH` 可覆盖路径，`--no-state-db` 关闭。它与 `agents/` 下的库共享启动恢复、运行期动态发现、首次 seed、`status`/`ready` 展示与聚合门禁；WAL 从文件头开始捕获。
- 单库 `run` 自动 bootstrap：在获取租约前检查 durable；若 `state.json`/`snapshot.db` 均缺失且本地库（默认由 `--wal-path` 去掉 `-wal` 推导，可用 `--local-db` 覆盖）是有效 SQLite，则复制为 `snapshot.db`、写入 `state.json`/`policy.json` 并输出 `seeded_durable_from_local`，随后才取租约并捕获已有 WAL 帧；本地库缺失或不合法时直接失败且不遗留租约，durable 只缺一半时拒绝覆盖。单库模式要求本地库在启动时已存在，不等待运行期才出现的库；全新 Pod 推荐使用多 agent 模式。
- 测试：新增 `sidecar/tests/single_bootstrap.rs`（3）与 `sidecar/tests/dynamic_agents.rs` 中的 2 项 state DB 用例；Ubuntu 24.04（rustc 1.98.0）`cargo test --locked` 66/66 通过，Windows（rustc 1.94.0）55/55 通过。

**真实 OpenClaw 镜像端到端。** Ubuntu Docker 29.6.1 + ext4 bind mount（不是 k3s/NFS），真实镜像 `higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8`（image ID `sha256:19253e45689e16a36eaa5ca7d1baf672da96feae02d9c7aa9d700c22bda531a3`）；sidecar 为 Linux x86_64 release 构建（1.4 MiB，SHA-256 `9d6ffced7f34217f12355d9447fccffbc6ec9097243b7e96c6246f8732ab719c`），运行在 `node:24-bookworm` 容器中，通过独立 Docker 容器模拟 Pod 内共享 `/hot`、sidecar 独占 durable 的布局。Runner 为 `examples/openclaw-migration/tools/openclaw_fresh_pod_sidecar_e2e.mjs`，50 项断言全部通过；归档：[`../../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`](../../examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json)。

| 步骤 | 操作与观察 |
|---|---|
| 1. 全新 Pod，sidecar 先启动 | `/hot` 仅有 `openclaw.json` 配置，无任何 SQLite；durable 为空。sidecar `ready` 事件显示 `state_db=/hot/state/state/openclaw.sqlite`、`db_count=0`；`/ready` 200、`/live` 200，durable 根目录无任何对象。 |
| 2. Gateway 首次启动 + 首次 chat 前 | Gateway 13.0 s 到达 `[gateway] ready`。在发送消息前，sidecar 动态发现全局 `state/openclaw.sqlite`、自动 seed 并开始发布：`seq=12`、`db_size=1,458,176`，durable `.state/openclaw.sqlite/snapshot.db` 同大小且 `PRAGMA integrity_check=ok`，与 `state.json` 的 `db_size` 一致；gate open、pending 0。 |
| 3. baseline chat 与动态 agent 库 | `chat.send` 后 `chat.history` 含 baseline 标记；sidecar 自动发现 legacy `main`（`agents/main/agent/openclaw-agent.sqlite`）与 6 个 `codex-home/*.sqlite` 嵌套库，共 8 个受管库（state + main + 6 个 codex-home）。Gateway 正常关闭前：state `seq=29`、`db_size=2,842,624`；main `seq=7`、`db_size=684,032`；gate open、pending 0。Gateway SIGTERM 正常退出（exit 0，21.2 s），`ctl stop` 释放全部库；durable state/main 快照均 `integrity_check=ok`，main 快照含 baseline 标记，无残留 `owner.json`。 |
| 4. 换全新 `/hot` 模拟 emptyDir 丢失 | 保持同一 durable，启动第二个 sidecar（先于 Gateway）：8 个库全部自动恢复（`restored_missing_local` 覆盖 `state/openclaw.sqlite`、`main` 及 6 个嵌套库）；本地 state 与 main 库 SHA-256 与 durable 快照一致，`integrity_check=ok`；`/ready` 200、gate open、pending 0。 |
| 5. 恢复后重启 Gateway | Gateway 15.0 s ready；`chat.history` 仍含 baseline 标记。发送第二条消息后历史含 baseline + second 两个标记；sidecar 捕获新提交，main `seq` 7→20、state `seq` 41，最终 durable main 快照同时含两个标记（各 3 处命中）且 `integrity_check=ok`，state/main 快照大小与 `state.json` 一致；Gate open、pending 0。Gateway SIGTERM 正常退出（exit 0，6.2 s），`ctl stop` 释放全部库，50/50 断言通过。 |

**范围与限制。** 验证使用真实 OpenClaw 镜像与 Gateway，但运行在 Ubuntu Docker + ext4 bind mount 上，不是 k3s/NFS；sidecar 与 Gateway 为共享 bind mount 的独立容器，单副本。未配置模型 provider，只验证用户消息与状态落库，模型生成不在范围；持续模型 turn、多用户并发、SIGKILL/宽限期到期、掉电、多副本写入、`openclaw.json` 等配置文件的同步均未覆盖。单库自动 bootstrap 只处理启动时已存在的本地库，不等待运行期才出现的库；全新 Pod 若 sidecar 先启动，应使用多 agent 模式或在本地库出现后重启单库 sidecar。首次 seed 复制当前主库文件后从 WAL 头捕获帧，seed 与活跃写入并发的边界仍由现有测试与本次真实写入覆盖，未做 SQLite 备份 API 级并发验证。

## 26. 可选 S3 后端 k3s MinIO 端到端验证（2026-12-29）

**实验页。** 拓扑、复现步骤、脚本验证内容、注意事项、可选真实提供方冒烟测试与清理摘要见 [`s3-k3s-lab.md`](s3-k3s-lab.md)。

**环境。** Ubuntu k3s 控制面节点 `extvdiadmin-vmware-virtual-platform`（`10.254.254.105`，Ubuntu 24.04.2，k8s `v1.30.5+k3s1`，Docker 29.6.1）；namespace `netvfs-s3-lab` 内单副本 MinIO（`minio/minio:latest` digest `sha256:1dce27c4…be6ad3`，`RELEASE.2024-12-18T13-15-44Z`）挂在 `local-path` 1 GiB PVC 上，只暴露 ClusterIP Service；一个 `s3-lab` Pod 运行 Python SQLite 写入器（WAL + `synchronous=NORMAL`、`wal_autocheckpoint=0`，每 200 ms 插入一行约 800 B）和 `netvfs-sidecar`。sidecar 镜像 `netvfs-sidecar:s3` 由 `docker build -t netvfs-sidecar:s3 sidecar` 构建（`rust:1.98-slim-bookworm`，`cargo build --release --locked --features s3`），image ID `sha256:02506943…e3185c`，二进制 SHA-256 `b0eb09e0d6f3d8a42e6f645ee4ec65e404614469287c3ad9309b21dafd0c4c2e`（11,213,872 B，`netvfs-sidecar 0.1.0`）。`/hot` 与 `/cache` 为 `emptyDir`；恢复校验在独立 Pod 中下载到 `/restore` 后执行。镜像先 `docker save` 后 `k3s ctr -n k8s.io images import` 导入节点 containerd。

**本轮吸收与修复。** 快进吸收 `daidaiJ/main` 的 6 个提交到 `8ad25fb`（v0.2.8 + 可选 S3 后端 + k3s MinIO 实验清单/脚本）。首轮运行发现 `s3-lab` 在 MinIO Pod 调度前启动，sidecar 能力探测连接失败后按 fail closed 退出（exit code 2，`ERR_SIDECAR`）；清单新增 `wait-bucket` init 容器（`minio/mc` 等待 `mc ls lab/netvfs-s3-lab`）后解决。第二轮运行在 `scripts/s3-k3s-check.sh:45` 报 `timeout: unbound variable`（`set -u` 下同一 `local` 声明行展开顺序问题），拆分为独立 `local` 语句后解决。

| 步骤 | 操作与观察 |
|---|---|
| 1. 清单与就绪 | `scripts/s3-k3s-check.sh` 生成 `s3://netvfs-s3-lab/verify-1798504682-215968` 运行参数；MinIO rollout 完成、bucket-init Job 完成、`s3-lab` 2/2 Ready，初始 `/ready` 200 |
| 2. 初始 flush 与 S3 状态 | `ctl flush` 返回 `ok=true`、`seq=3`、`revision=4`、本批 `patch_bytes=20536`、`pages=5`；`status` 报告 `backend=s3`、`gate_open=true`、`state.patch_count=3`、`state.patch_bytes=53408`、`state.db_size=28672`、`upload.patches_uploaded=3`、`state_writes=3`、`failures=0`、`lease.generation=1`、`cache.valid=true` |
| 3. 故障注入（MinIO 缩到 0 副本） | 应用继续写入；`/ready` 返回 **503**，`ctl gate` 报告 `open=false`、`reason=sync_stalled`、`pending_bytes=69772`（其中 `staged_bytes=53336`、`inflight_bytes=16436`）、`unsynced_ms=8777`、`fenced=false`、`seq=3` |
| 4. MinIO 恢复与门禁恢复 | `scale --replicas=1` 并 rollout 完成后 `/ready` 回到 **200**；`ctl flush` 返回 `ok=true`、`seq=8`、`revision=9`、`pages=4`、`patch_bytes=16436`；`status` 报告 `upload.patches_uploaded=8`、`patch_bytes_uploaded=205288`、`state_writes=8`、`failures=3`、`retries=3`、`lease.renewals=1`、`renew_failures=1`、`cache.size=122880`、RPO 窗口结束 |
| 5. 最终 flush 与强删 Pod | 强删前应用行数 112；`ctl flush` 返回 `ok=true`、`seq=9`、`revision=10`、`patches_written=9`、`patch_journal_bytes=221724`；随后 `kubectl delete pod s3-lab --grace-period=0 --force`，`/hot` 与 `/cache` 随 `emptyDir` 丢失 |
| 6. 全新 Pod 从 S3 恢复 | 独立 Pod 执行 `restore --takeover --integrity-check quick`：`ok=true`、`backend=s3`、`bytes=126976`、`patches_applied=11`、`state.seq=11`、`state.revision=12`；验证容器输出 `rows=115 expected_min=112 integrity=ok`，恢复行数不少于强删前 112 行，`PRAGMA integrity_check=ok`；脚本输出 `S3 k3s verification PASSED` |

**范围与清理。** 验证单库、单写入器、合成 Python 负载，覆盖能力探测（端点不可达时 fail closed）、空远端自动 seed、WAL 捕获与 `state.json` CAS、租约续期、上传停滞门禁 503/恢复、无本地热库的 restore 与 `integrity_check`；链长到 11 个 patch（< 64），未触发基线续期与 GC 删除路径；未测试真实 OpenClaw Gateway、多 agent 22 库、真实托管 S3 端点、TLS、跨区域延迟、断电或 SIGKILL 注入、并发接管竞争。实验 namespace、PVC（local-path PV 随 PVC 删除）、宿主机 Docker/containerd 实验镜像和 `/tmp` 临时文件在验证后清理。归档：[`../../examples/k8s/results/s3-minio-k3s-20261229.json`](../../examples/k8s/results/s3-minio-k3s-20261229.json)。
