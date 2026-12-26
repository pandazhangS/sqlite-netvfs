/**
 * Synchronous SnapshotApply facade for OpenClaw's node:sqlite DatabaseSync
 * call sites.
 *
 * OpenClaw uses the synchronous DatabaseSync API, so writes do not go through
 * GroupCommitDatabase.write(). This class exposes the same prepare()/exec()
 * surface over a local hot WAL connection while a timer captures committed
 * WAL frames, writes the patch-ahead journal and applies page deltas in place
 * to the durable snapshot.db. Pending patches are replayed idempotently on
 * open; lease fencing and runtime-ops tables match SnapshotApplyDatabase.
 */
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";

import { SqliteDriver } from "../sqlite-driver.ts";
import {
  createSqliteMetrics,
  type SqliteMetricCategory,
  type SqliteMetrics,
  type SqliteMetricsSnapshot,
} from "../sqlite-metrics.ts";
import {
  acquireLease,
  atomicWriteFile,
  fsyncDir,
  readJsonFile,
  releaseLease,
  renewLease,
  verifyFence,
  writePolicySnapshot,
} from "./durable.ts";
import {
  RuntimeOpsRecorder,
  classifyQueryPlan,
  type RuntimeBottleneck,
  type RuntimeOpsSummary,
  type RuntimePhase,
} from "./runtime-ops.ts";
import {
  inspectLocalAlignMarker,
  listPatchFiles,
  localAlignMarkerPath,
  pruneAppliedPatches,
  readSnapshotFileIdentity,
  readValidSnapshotApplyState,
  resolveDurableSnapshotStartup,
  resolveSnapshotApplyMode,
  resolveSnapshotDbPath,
  restoreSnapshotFilePreservingIdentity,
  snapshotHeaderIdentityFromBytes,
  snapshotIdentityForPath,
  writeLocalAlignMarker,
  type SnapshotApplyMode,
  type SnapshotApplyOpMeta,
  type SnapshotApplyOptions,
  type SnapshotApplyRestoreInfo,
  type SnapshotApplyState,
  type SnapshotApplyUsage,
  type SnapshotHeaderIdentity,
} from "./snapshot-apply.ts";
import { DEFAULT_POLICY, type Lease, type PolicyConfig } from "./types.ts";
import {
  SyncWatchdog,
  formatSyncError,
  type SyncHealthSnapshot,
  type SyncStaleError,
} from "./sync-watchdog.ts";
import { LeaseHeartbeat } from "./lease-heartbeat.ts";
import {
  PUBLISHER_COUNTER_KEYS,
  PublisherWorkerHost,
  type PublisherCounterSnapshot,
  type PublisherSyncResult,
} from "./snapshot-publisher-host.ts";
import type { WorkerPatchTelemetry } from "./snapshot-publisher-shared.ts";
import { captureWalChanges, decodeDeltaSegment, emptyWalState, encodeDeltaSegment, resyncLocalDb, type WalCaptureState } from "./wal.ts";
import { applyPagesToSnapshot, estimatePatchBytes, patchFileName } from "./snapshot-patch-io.ts";

export type SnapshotApplySyncOptions = SnapshotApplyOptions & {
  /**
   * Automatically close this database when the process receives a signal.
   * `true` uses SIGTERM + SIGINT; an array selects signals. Default off here;
   * the OpenClaw adapter enables it by default.
   */
  shutdownSignals?: boolean | readonly string[];
};

type ShutdownClosable = { close(): void };
interface ShutdownRegistryEntry {
  closables: Set<ShutdownClosable>;
  handler: () => void;
  reemit: boolean;
}
const shutdownRegistry = new Map<string, ShutdownRegistryEntry>();

/**
 * Close one or more SnapshotApply databases on process signals so a pod
 * removal flushes pending patches before the process exits. The handler
 * re-emits the signal to preserve the default exit behavior when no other
 * listener owns the signal. Returns a disposer.
 */
export function installSnapshotApplyShutdownHandlers(
  db: ShutdownClosable,
  options: { signals?: readonly string[]; reemit?: boolean } = {},
): () => void {
  const signals = options.signals ?? ["SIGTERM", "SIGINT"];
  const reemit = options.reemit !== false;
  const disposers: Array<() => void> = [];
  for (const signal of signals) {
    let entry = shutdownRegistry.get(signal);
    if (!entry) {
      const closables = new Set<ShutdownClosable>();
      const handler = () => {
        const current = shutdownRegistry.get(signal);
        if (!current) return;
        shutdownRegistry.delete(signal);
        process.removeListener(signal as any, current.handler);
        for (const target of [...current.closables]) {
          try {
            target.close();
          } catch {
            // shutdown must still release the signal path
          }
        }
        if (current.reemit && process.listenerCount(signal) === 0) {
          try {
            process.kill(process.pid, signal as any);
          } catch {
            // ignore re-emit failures
          }
        }
      };
      entry = { closables, handler, reemit };
      shutdownRegistry.set(signal, entry);
      process.on(signal as any, handler as any);
    }
    entry.closables.add(db);
    disposers.push(() => {
      const current = shutdownRegistry.get(signal);
      if (!current) return;
      current.closables.delete(db);
      if (current.closables.size === 0) {
        shutdownRegistry.delete(signal);
        process.removeListener(signal as any, current.handler);
      }
    });
  }
  return () => {
    for (const dispose of disposers) dispose();
  };
}

function fileSize(p: string): number {
  try {
    return fs.statSync(p).size;
  } catch (e: any) {
    if (e?.code === "ENOENT") return 0;
    throw e;
  }
}

function fileAllocatedBytes(p: string): number {
  try {
    const st = fs.statSync(p);
    const blocks = (st as any).blocks;
    if (typeof blocks === "number" && blocks > 0) return blocks * 512;
    return st.size;
  } catch (e: any) {
    if (e?.code === "ENOENT") return 0;
    throw e;
  }
}

function unlinkQuiet(p: string): void {
  try {
    fs.unlinkSync(p);
  } catch (e: any) {
    if (e?.code !== "ENOENT") throw e;
  }
}

function fsyncFile(p: string): void {
  const fd = fs.openSync(p, "r+");
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
}

function copyFileAtomic(src: string, dest: string): void {
  fs.mkdirSync(path.dirname(dest), { recursive: true });
  const tmp = `${dest}.tmp.${process.pid}.${crypto.randomBytes(4).toString("hex")}`;
  fs.copyFileSync(src, tmp);
  fsyncFile(tmp);
  fs.renameSync(tmp, dest);
  fsyncDir(path.dirname(dest));
}

interface ColdPhaseRec {
  phase: string;
  duration_ms: number;
  bottleneck: RuntimeBottleneck;
  bytes?: number;
  files?: number;
  pages?: number;
  note?: string;
}

interface SqlClass {
  op_group: string;
  op_name: string;
  is_read: boolean;
  cold_budget: boolean;
}

const SQL_CLASS_CACHE_MAX = 256;
const sqlClassCache = new Map<string, SqlClass | null>();

/** Classify SQL once per distinct statement text (bounded cache). */
function classifySqlCached(sql: string): SqlClass | null {
  const hit = sqlClassCache.get(sql);
  if (hit !== undefined) return hit;
  const cls = classifySqlText(sql);
  if (sqlClassCache.size >= SQL_CLASS_CACHE_MAX) {
    const oldest = sqlClassCache.keys().next().value;
    if (oldest !== undefined) sqlClassCache.delete(oldest);
  }
  sqlClassCache.set(sql, cls);
  return cls;
}

function classifySqlText(sql: string): SqlClass | null {
  const compact = sql
    .replace(/--[^\n]*/g, " ")
    .replace(/\/\*[\s\S]*?\*\//g, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (!compact) return null;
  const u = compact.toUpperCase();
  if (u.startsWith("PRAGMA") || u.startsWith("BEGIN") || u.startsWith("SAVEPOINT") || u.startsWith("RELEASE")) {
    return null;
  }
  if (u === "COMMIT" || u === "END" || u.startsWith("COMMIT ")) {
    return { op_group: "turn_write", op_name: "commit", is_read: false, cold_budget: false };
  }
  if (u.startsWith("ROLLBACK")) {
    return { op_group: "turn_write", op_name: "rollback", is_read: false, cold_budget: false };
  }
  if (u.startsWith("SELECT")) {
    if (/FROM\s+SESSIONS\b/.test(u) && /ORDER\s+BY\s+.*UPDATED_AT/.test(u)) {
      return { op_group: "history_read", op_name: "query_recent_sessions", is_read: true, cold_budget: true };
    }
    if (/FROM\s+MESSAGES\b/.test(u) && /\bSESSION_ID\b/.test(u) && /ORDER\s+BY\b/.test(u) && /LIMIT\s+50\b/.test(u)) {
      return { op_group: "history_read", op_name: "query_session_last50", is_read: true, cold_budget: true };
    }
    if (/^SELECT\s+COUNT\s*\(/i.test(compact)) {
      if (/FROM\s+SESSIONS\b/.test(u)) {
        return { op_group: "history_read", op_name: "count_sessions", is_read: true, cold_budget: false };
      }
      if (/FROM\s+MESSAGES\b/.test(u)) {
        return { op_group: "history_read", op_name: "count_messages", is_read: true, cold_budget: false };
      }
    }
    return { op_group: "query", op_name: "select", is_read: true, cold_budget: false };
  }
  const tableMatch = /(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|UPDATE|DELETE\s+FROM)\s+([A-Z_][A-Z0-9_]*)/i.exec(compact);
  const table = (tableMatch?.[1] ?? "").toLowerCase();
  const isDelete = /^DELETE\b/i.test(compact);
  const group = isDelete ? "delete" : "turn_write";
  const verb = /^INSERT\b/i.test(compact)
    ? "insert"
    : /^UPDATE\b/i.test(compact)
      ? "update"
      : isDelete
        ? "delete"
        : "write";
  const known: Record<string, string> = {
    messages: "message",
    sessions: "session",
    meta: "meta",
    memory: "memory",
    agent_state: "agent_state",
  };
  const suffix = known[table] ?? table ?? "row";
  return {
    op_group: group,
    op_name: `${verb}_${suffix}`,
    is_read: false,
    cold_budget: false,
  };
}

export class SnapshotApplySyncDatabase {
  readonly localPath: string;
  readonly durableDir: string;
  readonly snapshotPath: string;
  readonly patchesDir: string;
  readonly statePath: string;
  readonly walPath: string;
  readonly mode: SnapshotApplyMode;
  readonly fastLocalPath: boolean;

  driver!: SqliteDriver;
  lease!: Lease;
  state!: SnapshotApplyState;
  policy: PolicyConfig;
  pageSize = 4096;
  restoreInfo!: SnapshotApplyRestoreInfo;
  usage: SnapshotApplyUsage = {
    hotBytes: 0,
    walBytes: 0,
    stagedBytes: 0,
    usedBytes: 0,
    limitBytes: 0,
    pressure: 0,
    dbLogicalBytes: 0,
  };
  backpressured = false;
  fenced = false;
  lastError: string | null = null;
  runtimeOps: RuntimeOpsRecorder | null = null;
  metrics: SqliteMetrics | null = null;

  statsCounter = {
    patchesWritten: 0,
    patchJournalBytes: 0,
    snapshotApplyBytes: 0,
    metadataBytes: 0,
    patchesApplied: 0,
    pagesApplied: 0,
    walFramesCaptured: 0,
    capturedCommits: 0,
    checkpoints: 0,
    chainResets: 0,
    prunedPatches: 0,
    recoveredPatches: 0,
    recoveredPages: 0,
    recoveredBytes: 0,
    resyncs: 0,
    resyncedPages: 0,
  };

  private opts: SnapshotApplySyncOptions;
  private readonly watchdog: SyncWatchdog;
  private heartbeat: LeaseHeartbeat | null = null;
  private timer: ReturnType<typeof setInterval> | null = null;
  private tickBusy = false;
  private closed = false;
  private closing = false;
  private lastLeaseRenewAt = 0;
  private leaseTtlMs: number;
  private publisher: PublisherWorkerHost | null = null;
  private workerNeedCheckpoint = false;
  private lastCommittedGen = 0;
  private walState: WalCaptureState = emptyWalState();
  private snapshotHeader: SnapshotHeaderIdentity | null = null;
  private disposeShutdownHandlers: (() => void) | null = null;
  private stagedPages = new Map<number, Buffer>();
  private stagedCommits = 0;
  private stagedDbSize = 0;
  private stagedFirstCaptureAt = 0;
  private pendingCaptureMs = 0;
  private initialResyncDone = false;
  private resyncPending = false;
  private queryPlans = new Map<string, { uses_index: number; explain_plan: string } | null>();
  private coldHistoryBudget: number;
  private startedAt = performance.now();

  constructor(opts: SnapshotApplySyncOptions) {
    if (!opts || !opts.localPath) throw new Error("SnapshotApplySyncDatabase requires localPath");
    if (!opts.durableDir) throw new Error("SnapshotApplySyncDatabase requires durableDir");
    this.opts = opts;
    this.localPath = path.resolve(opts.localPath);
    this.durableDir = path.resolve(opts.durableDir);
    this.fastLocalPath = !!opts.fastLocalPath;
    this.mode = resolveSnapshotApplyMode(this.durableDir, this.fastLocalPath);
    this.snapshotPath = resolveSnapshotDbPath(this.durableDir, opts.durableDbPath);
    this.patchesDir = path.join(this.durableDir, "patches");
    this.statePath = path.join(this.durableDir, "state.json");
    this.walPath = this.mode === "direct" ? `${this.snapshotPath}-wal` : `${this.localPath}-wal`;
    this.leaseTtlMs = Math.max(1000, opts.leaseTtlMs ?? 10000);
    this.policy = { ...DEFAULT_POLICY, ...(opts.policy || {}) };
    this.coldHistoryBudget = Math.max(0, Math.floor(Number(opts.coldStartHistoryOps ?? 5)));
    this.metrics = createSqliteMetrics(opts.metrics);
    this.watchdog = new SyncWatchdog({
      maxStalenessMs: opts.syncStallTimeoutMs,
      onSyncError: opts.onSyncError,
      disabled: this.mode === "direct",
    });
    this.init();
  }

  static open(opts: SnapshotApplySyncOptions): SnapshotApplySyncDatabase {
    return new SnapshotApplySyncDatabase(opts);
  }

  get netvfs(): boolean {
    return Boolean((this.driver as any)?.netvfs);
  }

  get isOpen(): boolean {
    return !this.closed && Boolean(this.driver?.isOpen);
  }

  get isTransaction(): boolean {
    return Boolean(this.driver?.isTransaction);
  }

  private init(): void {
    if (this.mode === "direct") {
      this.initDirect();
      return;
    }
    fs.mkdirSync(path.dirname(this.localPath), { recursive: true });
    fs.mkdirSync(this.durableDir, { recursive: true });
    fs.mkdirSync(this.patchesDir, { recursive: true });
    const runtimeCfg = this.opts.runtimeOps;
    if (runtimeCfg !== false) {
      const cfg = typeof runtimeCfg === "object" && runtimeCfg ? runtimeCfg : {};
      if (cfg.enabled !== false) {
        const dbPath = cfg.dbPath ?? path.join(path.dirname(this.localPath), "runtime-ops.db");
        this.runtimeOps = new RuntimeOpsRecorder({
          dbPath,
          dbName: cfg.dbName ?? path.basename(this.localPath),
          traceId: cfg.traceId,
          exportPath: cfg.exportPath ?? null,
          flushThreshold: cfg.flushThreshold,
        });
      }
    }
    const initT0 = performance.now();
    const phases: ColdPhaseRec[] = [];
    try {
      this.lease = acquireLease(this.durableDir, {
        token: this.opts.leaseToken,
        ttlMs: this.leaseTtlMs,
        takeover: !!this.opts.takeover,
        waitMs: Math.max(0, this.opts.leaseWaitMs ?? this.leaseTtlMs + 2000),
      });
      this.lastLeaseRenewAt = Date.now();
      this.startLeaseHeartbeat();
      this.coldPhase(phases, "lease_acquire", initT0, {
        bottleneck: "metadata_rpc",
        files: 2,
        note: "single-writer lease on durable dir",
      });

      const tPolicy = performance.now();
      let durablePolicy: Partial<PolicyConfig> | null = null;
      try {
        const snap = readJsonFile<{ policy?: Partial<PolicyConfig> }>(
          path.join(this.durableDir, "policy.json"),
        );
        if (snap?.policy) durablePolicy = snap.policy;
      } catch (e: any) {
        if (e?.code !== "ENOENT") throw e;
      }
      this.policy = {
        ...DEFAULT_POLICY,
        ...(durablePolicy || {}),
        ...(this.opts.policy || {}),
      };
      this.coldPhase(phases, "policy_load", tPolicy, {
        bottleneck: "metadata_rpc",
        files: 1,
        note: durablePolicy ? "policy.json loaded" : "policy.json absent, defaults used",
      });

      const tDurable = performance.now();
      const durable = resolveDurableSnapshotStartup(this.snapshotPath, this.statePath, this.patchesDir);
      if (durable.identity) {
        this.snapshotHeader = {
          change_counter: durable.identity.change_counter,
          header_sha256: durable.identity.header_sha256,
        };
      }
      if (durable.state_text) {
        this.statsCounter.metadataBytes += Buffer.byteLength(durable.state_text);
      }
      if (durable.adopted) {
        this.coldPhase(phases, "adopt_durable", tDurable, {
          bottleneck: "metadata_rpc",
          bytes: durable.state?.db_size,
          files: 1 + (durable.inspection?.files_cleaned ?? 0),
          note: "adopted existing durable SQLite snapshot without state.json",
        });
      } else if (durable.sidecars_recovered && durable.inspection) {
        this.coldPhase(phases, "recover_durable_sidecars", tDurable, {
          bottleneck: "metadata_rpc",
          bytes: durable.inspection.db_size,
          files: durable.inspection.files_cleaned,
          note: durable.inspection.note || "recovered durable snapshot sidecar files",
        });
      }

      const t0 = performance.now();
      const hasDurable = durable.has_durable;
      let coldBytes = 0;
      if (hasDurable) {
        this.restoreLocalFromDurable(t0, phases);
        const tOpen = performance.now();
        this.openDriver();
        this.pageSize = this.state.page_size || 4096;
        this.coldPhase(phases, "db_open", tOpen, {
          bottleneck: "local_io",
          note: "open local WAL hot DB",
        });
        if (this.opts.verifyRestore !== false && !this.restoreInfo.restore_skipped) {
          const tCheck = performance.now();
          const row = this.driver.prepare("PRAGMA quick_check").get() as any;
          const value = String(Object.values(row ?? {})[0] ?? "").toLowerCase();
          if (value !== "ok") throw new Error(`snapshot restore quick_check failed: ${value}`);
          this.coldPhase(phases, "quick_check", tCheck, {
            bottleneck: "verify_cpu",
            note: "PRAGMA quick_check on restored snapshot",
          });
        }
        coldBytes = this.restoreInfo.bytes;
        this.restoreInfo.elapsed_ms = performance.now() - t0;
      } else {
        unlinkQuiet(localAlignMarkerPath(this.localPath));
        const hadLocal = fileSize(this.localPath) > 0;
        const tOpen = performance.now();
        this.openDriver();
        this.coldPhase(phases, "local_open", tOpen, {
          bottleneck: "local_io",
          note: hadLocal ? "open existing local DB for bootstrap" : "create empty local DB",
        });
        const pageRow = this.driver.prepare("PRAGMA page_size").get() as any;
        this.pageSize = Number(pageRow?.page_size ?? Object.values(pageRow ?? {})[0] ?? 4096);
        const tCkpt = performance.now();
        this.driver.exec("PRAGMA wal_checkpoint(TRUNCATE);");
        this.coldPhase(phases, "local_checkpoint", tCkpt, {
          bottleneck: "local_fsync",
          note: "PRAGMA wal_checkpoint(TRUNCATE) before bootstrap",
        });
        this.driver.close();
        const tCopy = performance.now();
        copyFileAtomic(this.localPath, this.snapshotPath);
        this.coldPhase(phases, "import_snapshot", tCopy, {
          bottleneck: "nfs_write",
          bytes: fileSize(this.snapshotPath),
          files: 1,
          note: hadLocal ? "local DB -> durable snapshot.db" : "empty DB -> durable snapshot.db",
        });
        const identity = readSnapshotFileIdentity(this.snapshotPath);
        this.snapshotHeader = {
          change_counter: identity.change_counter,
          header_sha256: identity.header_sha256,
        };
        this.state = {
          seq: 0,
          db_size: identity.size,
          page_size: this.pageSize,
          updated_at: new Date().toISOString(),
          snapshot: identity,
        };
        const tState = performance.now();
        const stateText = JSON.stringify(this.state, null, 2) + "\n";
        this.statsCounter.metadataBytes += Buffer.byteLength(stateText);
        atomicWriteFile(this.statePath, stateText);
        this.coldPhase(phases, "state_write", tState, {
          bottleneck: "nfs_write",
          files: 1,
          note: "initial state.json",
        });
        const tOpen2 = performance.now();
        this.openDriver();
        this.coldPhase(phases, "db_open", tOpen2, {
          bottleneck: "local_io",
          note: "open local WAL hot DB",
        });
        this.restoreInfo = {
          mode: "snapshot-apply",
          source: hadLocal ? "local-import" : "empty",
          bytes: fileSize(this.snapshotPath),
          patches: 0,
          recovered_patches: 0,
          recovered_pages: 0,
          recovered_bytes: 0,
          elapsed_ms: performance.now() - t0,
        };
        coldBytes = this.restoreInfo.bytes;
      }

      const coldTotal = performance.now() - initT0;
      if (this.metrics) {
        const phaseMap: Record<string, number> = {};
        for (const ph of phases) phaseMap[ph.phase] = ph.duration_ms;
        this.metrics.record("cold_start", "cold_start", coldTotal, {
          ok: true,
          bytes: coldBytes,
          phases: phaseMap,
        });
      }
      if (this.runtimeOps) {
        const opId = this.runtimeOps.recordOp({
          trace_id: this.runtimeOps.bootId,
          phase: "cold_start",
          op_group: "startup",
          op_name: "cold_start",
          db_name: path.basename(this.localPath),
          duration_ms: coldTotal,
          bytes_read: coldBytes,
          fsyncs: phases.filter(
            (ph) => ph.bottleneck === "local_fsync" || ph.bottleneck === "nfs_write",
          ).length,
          status: "ok",
        });
        for (const ph of phases) {
          this.runtimeOps.recordSpan(opId, {
            span_kind: ph.phase,
            source: "cold_start",
            bytes: ph.bytes,
            duration_ms: ph.duration_ms,
            bottleneck: ph.bottleneck,
            note: ph.note,
          });
        }
      }

      try {
        writePolicySnapshot(this.durableDir, this.policy, "snapshot-apply-sync init");
      } catch {
        // advisory
      }
      this.walState = emptyWalState();
      this.updateLocalUsage();
      this.installShutdownHandlersIfConfigured();
      if (!this.startPublisherWorker()) {
        if (this.opts.autoStart !== false) {
          const interval = Math.max(5, this.opts.tickIntervalMs ?? 20);
          this.timer = setInterval(() => {
            try {
              this.tick();
            } catch (e: any) {
              this.lastError = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
              if (e?.code === "ERR_FENCED") this.fenced = true;
            }
          }, interval);
          (this.timer as any).unref?.();
        }
      }
    } catch (e: any) {
      if (this.metrics) {
        const phaseMap: Record<string, number> = {};
        for (const ph of phases) phaseMap[ph.phase] = ph.duration_ms;
        this.metrics.record("cold_start", "cold_start", performance.now() - initT0, {
          ok: false,
          error: `${e?.code || e?.name || "Error"}: ${e?.message || e}`,
          phases: phaseMap,
        });
      }
      this.stopPublisherWorker();
      try {
        this.driver?.close();
      } catch {
        // ignore
      }
      const leaseSafe = this.stopLeaseHeartbeat();
      try {
        if (this.lease && leaseSafe) releaseLease(this.durableDir, this.lease);
      } catch {
        // ignore
      }
      try {
        this.runtimeOps?.close();
      } catch {
        // ignore
      }
      throw e;
    }
  }

  private applyWorkerError(err: Error): void {
    this.lastError = formatSyncError(err);
    if ((err as any)?.code === "ERR_FENCED") this.fenced = true;
    this.watchdog.noteFailure(err);
  }

  private recordWorkerPatch(ev: WorkerPatchTelemetry): void {
    const written = ev.patchBytes + ev.applyBytes + ev.stateBytes;
    if (this.metrics) {
      this.metrics.record("maintenance", "patch_apply", ev.flushMs, {
        ok: true,
        bytes: written,
        rows: ev.pages,
      });
    }
    if (this.runtimeOps) {
      const opId = this.runtimeOps.recordOp({
        phase: "steady",
        op_group: "maintenance",
        op_name: "patch_apply",
        duration_ms: ev.flushMs,
        bytes_written: written,
        pages_read: ev.pages,
        pages_missed: ev.pages,
        nfs_writes: 3,
        nfs_bytes: written,
        fsyncs: 4,
        status: "ok",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "wal_capture",
        source: "local_file",
        duration_ms: ev.captureMs,
        bottleneck: "local_io",
        note: ev.pages + " distinct page(s) coalesced from committed WAL frames",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "delta_encode",
        source: "local_file",
        duration_ms: ev.encodeMs,
        bottleneck: "local_io",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "journal_write",
        source: "nfs",
        bytes: ev.patchBytes,
        duration_ms: ev.journalMs,
        bottleneck: "nfs_write",
        note: "patch-" + ev.seq + " atomic write + fsync + rename",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "snapshot_apply",
        source: "nfs",
        bytes: ev.applyBytes,
        duration_ms: ev.applyMs,
        bottleneck: "nfs_write",
        note: "pwrite changed pages into snapshot.db + fsync",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "state_write",
        source: "nfs",
        bytes: ev.stateBytes,
        duration_ms: ev.stateMs,
        bottleneck: "nfs_write",
        note: "atomic state.json advance",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "patch_prune",
        source: "nfs",
        bytes: 0,
        duration_ms: ev.pruneMs,
        bottleneck: "metadata_rpc",
      });
    }
  }

  private applyWorkerSync(res: PublisherSyncResult | null): void {
    if (!res) return;
    if (res.error) this.applyWorkerError(res.error);
    if (res.fenced) this.fenced = true;
    for (const key of PUBLISHER_COUNTER_KEYS) {
      const delta = res.counterDeltas[key] ?? 0;
      if (delta) this.statsCounter[key] += delta;
    }
    if (res.state) {
      let nextState = res.state;
      if (!nextState.snapshot) {
        try {
          const persisted = readValidSnapshotApplyState(this.statePath);
          if (persisted?.snapshot && persisted.seq === nextState.seq) {
            nextState = { ...nextState, snapshot: persisted.snapshot };
          }
        } catch {
          // identity refresh is best effort
        }
      }
      this.state = nextState;
    }
    if (res.usage) this.usage = res.usage;
    this.backpressured = res.backpressured;
    this.workerNeedCheckpoint = res.needCheckpoint;
    if (res.syncedGen >= this.lastCommittedGen && res.lastSyncOkMs > 0 && !this.fenced) {
      this.watchdog.noteSuccessIfNewer(res.lastSyncOkMs);
    }
  }

  /** Write-path probe: ctrl flags + sync progress, no state/usage/counter merge. */
  private syncWorkerGate(): void {
    const pub = this.publisher;
    if (!pub) {
      this.workerNeedCheckpoint = false;
      return;
    }
    const g = pub.gate();
    if (g.error) this.applyWorkerError(g.error);
    if (g.fenced) this.fenced = true;
    this.backpressured = g.backpressured;
    this.workerNeedCheckpoint = g.needCheckpoint;
    if (g.syncedGen >= this.lastCommittedGen && g.lastSyncOkMs > 0 && !this.fenced) {
      this.watchdog.noteSuccessIfNewer(g.lastSyncOkMs);
    }
  }

  private startPublisherWorker(): boolean {
    if (this.mode === "direct") return false;
    if (!this.state || !this.lease) return false;
    const host = new PublisherWorkerHost({
      durableDir: this.durableDir,
      localPath: this.localPath,
      walPath: this.walPath,
      snapshotPath: this.snapshotPath,
      patchesDir: this.patchesDir,
      statePath: this.statePath,
      pageSize: this.pageSize,
      lease: this.lease,
      state: this.state,
      autoStart: this.opts.autoStart !== false,
      tickIntervalMs: Math.max(5, this.opts.tickIntervalMs ?? 20),
      policy: this.policy,
      usage: this.usage,
      telemetry: !!(this.metrics || this.runtimeOps),
      onTelemetry: (ev) => this.recordWorkerPatch(ev),
      onWorkerError: (err) => {
        this.lastError = formatSyncError(err);
        try {
          this.watchdog.noteFailure(err);
        } catch {
          // ignore callback errors
        }
      },
    });
    if (!host.start()) return false;
    this.publisher = host;
    return true;
  }

  private syncWorkerState(): void {
    const pub = this.publisher;
    if (!pub) return;
    this.applyWorkerSync(pub.sync(this.state));
  }

  private stopPublisherWorker(): boolean {
    const pub = this.publisher;
    if (!pub) return true;
    const res = pub.stop(this.state);
    this.applyWorkerSync(res.sync);
    this.publisher = null;
    return res.stopped;
  }

  private assertWriteAllowed(): void {
    if (this.mode === "direct") return;
    if (this.publisher) this.syncWorkerGate();
    this.assertLeaseForWrite();
    this.watchdog.assertHealthy();
  }

  private noteCommittedWrite(): void {
    this.watchdog.notePending();
    this.lastCommittedGen++;
    this.publisher?.writeGen(this.lastCommittedGen);
  }

  private dbName(): string {
    return path.basename(this.mode === "direct" ? this.snapshotPath : this.localPath);
  }

  private initDirect(): void {
    fs.mkdirSync(this.durableDir, { recursive: true });
    const runtimeCfg = this.opts.runtimeOps;
    if (runtimeCfg !== false) {
      const cfg = typeof runtimeCfg === "object" && runtimeCfg ? runtimeCfg : {};
      if (cfg.enabled !== false) {
        const dbPath = cfg.dbPath ?? path.join(this.durableDir, "runtime-ops.db");
        this.runtimeOps = new RuntimeOpsRecorder({
          dbPath,
          dbName: cfg.dbName ?? path.basename(this.snapshotPath),
          traceId: cfg.traceId,
          exportPath: cfg.exportPath ?? null,
          flushThreshold: cfg.flushThreshold,
        });
      }
    }
    const initT0 = performance.now();
    const phases: ColdPhaseRec[] = [];
    try {
      const hadDb = fileSize(this.snapshotPath) > 0;
      const t0 = performance.now();
      this.openDriverDirect();
      const pageRow = this.driver.prepare("PRAGMA page_size").get() as any;
      this.pageSize = Number(pageRow?.page_size ?? Object.values(pageRow ?? {})[0] ?? 4096);
      const dbBytes = fileSize(this.snapshotPath);
      this.state = {
        seq: 0,
        db_size: dbBytes,
        page_size: this.pageSize,
        updated_at: new Date().toISOString(),
      };
      this.coldPhase(phases, "db_open", t0, {
        bottleneck: "local_io",
        bytes: dbBytes,
        files: 1,
        note: hadDb ? "direct open on local durable snapshot.db" : "create local durable snapshot.db",
      });
      this.restoreInfo = {
        mode: "direct",
        source: hadDb ? "durable" : "empty",
        bytes: dbBytes,
        patches: 0,
        recovered_patches: 0,
        recovered_pages: 0,
        recovered_bytes: 0,
        elapsed_ms: performance.now() - t0,
      };
      const coldTotal = performance.now() - initT0;
      if (this.metrics) {
        const phaseMap: Record<string, number> = {};
        for (const ph of phases) phaseMap[ph.phase] = ph.duration_ms;
        this.metrics.record("cold_start", "cold_start", coldTotal, {
          ok: true,
          bytes: dbBytes,
          phases: phaseMap,
        });
      }
      if (this.runtimeOps) {
        const opId = this.runtimeOps.recordOp({
          trace_id: this.runtimeOps.bootId,
          phase: "cold_start",
          op_group: "startup",
          op_name: "cold_start",
          db_name: this.dbName(),
          duration_ms: coldTotal,
          bytes_read: dbBytes,
          fsyncs: 0,
          status: "ok",
        });
        for (const ph of phases) {
          this.runtimeOps.recordSpan(opId, {
            span_kind: ph.phase,
            source: "cold_start",
            bytes: ph.bytes,
            duration_ms: ph.duration_ms,
            bottleneck: ph.bottleneck,
            note: ph.note,
          });
        }
      }
      this.walState = emptyWalState();
      this.updateLocalUsage();
      this.installShutdownHandlersIfConfigured();
    } catch (e: any) {
      if (this.metrics) {
        const phaseMap: Record<string, number> = {};
        for (const ph of phases) phaseMap[ph.phase] = ph.duration_ms;
        this.metrics.record("cold_start", "cold_start", performance.now() - initT0, {
          ok: false,
          error: `${e?.code || e?.name || "Error"}: ${e?.message || e}`,
          phases: phaseMap,
        });
      }
      try {
        this.driver?.close();
      } catch {
        // ignore
      }
      try {
        this.runtimeOps?.close();
      } catch {
        // ignore
      }
      throw e;
    }
  }

  private installShutdownHandlersIfConfigured(): void {
    const opt = this.opts.shutdownSignals;
    if (!opt) return;
    const signals = Array.isArray(opt) ? [...opt] : ["SIGTERM", "SIGINT"];
    if (signals.length === 0) return;
    this.disposeShutdownHandlers = installSnapshotApplyShutdownHandlers(this, { signals });
  }

  private coldPhase(
    phases: ColdPhaseRec[],
    name: string,
    t0: number,
    extra: {
      bottleneck: RuntimeBottleneck;
      bytes?: number;
      files?: number;
      pages?: number;
      note?: string;
    },
  ): void {
    const duration = performance.now() - t0;
    phases.push({ phase: name, duration_ms: duration, ...extra });
    if (this.runtimeOps) {
      this.runtimeOps.recordColdPhase({
        boot_id: this.runtimeOps.bootId,
        phase: name,
        db_name: this.dbName(),
        duration_ms: duration,
        bytes: extra.bytes,
        files: extra.files,
        pages: extra.pages,
        note: extra.note,
      });
    }
  }

  private openDriver(): void {
    const busy = this.opts.busyTimeoutMs ?? 30000;
    const cache = this.opts.cacheSizeKiB ?? 16384;
    const driver = new SqliteDriver(this.localPath, this.opts.driverOptions ?? {});
    try {
      driver.exec(`PRAGMA busy_timeout = ${Math.max(0, Math.floor(busy))};`);
      if (this.opts.foreignKeys !== undefined) {
        driver.exec(`PRAGMA foreign_keys = ${this.opts.foreignKeys ? "ON" : "OFF"};`);
      }
      driver.exec("PRAGMA temp_store = MEMORY;");
      driver.exec(`PRAGMA cache_size = -${Math.max(1, Math.floor(cache))};`);
      const row = driver.prepare("PRAGMA journal_mode = WAL;").get() as any;
      const actual = String(row?.journal_mode ?? Object.values(row ?? {})[0] ?? "").toLowerCase();
      if (actual !== "wal") {
        throw new Error(`requested journal_mode=WAL but SQLite kept ${actual || "unknown"}`);
      }
      driver.exec("PRAGMA synchronous = NORMAL;");
      driver.exec("PRAGMA wal_autocheckpoint = 0;");
      this.driver = driver;
    } catch (e) {
      try {
        driver.close();
      } catch {
        // ignore
      }
      throw e;
    }
  }

  private openDriverDirect(): void {
    const busy = this.opts.busyTimeoutMs ?? 30000;
    const cache = this.opts.cacheSizeKiB ?? 16384;
    const driver = new SqliteDriver(this.snapshotPath, this.opts.driverOptions ?? {});
    try {
      driver.exec(`PRAGMA busy_timeout = ${Math.max(0, Math.floor(busy))};`);
      if (this.opts.foreignKeys !== undefined) {
        driver.exec(`PRAGMA foreign_keys = ${this.opts.foreignKeys ? "ON" : "OFF"};`);
      }
      driver.exec("PRAGMA temp_store = MEMORY;");
      driver.exec(`PRAGMA cache_size = -${Math.max(1, Math.floor(cache))};`);
      const row = driver.prepare("PRAGMA journal_mode = WAL;").get() as any;
      const actual = String(row?.journal_mode ?? Object.values(row ?? {})[0] ?? "").toLowerCase();
      if (actual !== "wal") {
        throw new Error(`requested journal_mode=WAL but SQLite kept ${actual || "unknown"}`);
      }
      driver.exec("PRAGMA synchronous = NORMAL;");
      this.driver = driver;
    } catch (e) {
      try {
        driver.close();
      } catch {
        // ignore
      }
      throw e;
    }
  }

  private restoreLocalFromDurable(t0: number, phases: ColdPhaseRec[]): void {
    const tVerify = performance.now();
    const markerPath = localAlignMarkerPath(this.localPath);
    const align = inspectLocalAlignMarker(this.localPath, this.snapshotPath, this.statePath, this.patchesDir);
    unlinkQuiet(markerPath);
    this.coldPhase(phases, "local_verify", tVerify, {
      bottleneck: "metadata_rpc",
      files: 1,
      note: align.aligned ? "local hot DB aligned with durable state; skipped copy" : `restore required: ${align.reason}`,
    });
    if (align.aligned && align.state) {
      this.state = align.state;
      this.pageSize = this.state.page_size || 4096;
      this.restoreInfo = {
        mode: "snapshot-apply",
        source: "durable",
        bytes: 0,
        patches: 0,
        recovered_patches: 0,
        recovered_pages: 0,
        recovered_bytes: 0,
        elapsed_ms: performance.now() - t0,
        local_identity_preserved: true,
        restore_skipped: true,
      };
      return;
    }
    this.state = readJsonFile<SnapshotApplyState>(this.statePath);
    this.pageSize = this.state.page_size || 4096;
    const tRecover = performance.now();
    const recovered = this.recoverDurablePatches();
    this.state = recovered.state;
    if (this.state.snapshot) {
      this.snapshotHeader = {
        change_counter: this.state.snapshot.change_counter,
        header_sha256: this.state.snapshot.header_sha256,
      };
    }
    const snapshotBytes = fileSize(this.snapshotPath);
    this.coldPhase(phases, "recover_patches", tRecover, {
      bottleneck: recovered.recovered_patches > 0 ? "nfs_read" : "metadata_rpc",
      bytes: recovered.recovered_bytes,
      files: listPatchFiles(this.patchesDir).length,
      pages: recovered.recovered_pages,
      note:
        recovered.recovered_patches > 0
          ? `replayed ${recovered.recovered_patches} pending patch(es) onto snapshot.db`
          : "no pending patches",
    });
    const tCopy = performance.now();
    unlinkQuiet(`${this.localPath}-wal`);
    unlinkQuiet(`${this.localPath}-shm`);
    unlinkQuiet(`${this.localPath}-journal`);
    const restored = restoreSnapshotFilePreservingIdentity(this.snapshotPath, this.localPath);
    this.coldPhase(phases, "local_copy", tCopy, {
      bottleneck: "nfs_read",
      bytes: snapshotBytes,
      files: 1,
      pages: Math.ceil(snapshotBytes / this.pageSize),
      note: restored.preserved_identity
        ? "snapshot.db -> local hot DB (inode preserved)"
        : "snapshot.db -> local hot DB (replaced)",
    });
    this.restoreInfo = {
      mode: "snapshot-apply",
      source: "durable",
      bytes: snapshotBytes,
      patches: listPatchFiles(this.patchesDir).length,
      recovered_patches: recovered.recovered_patches,
      recovered_pages: recovered.recovered_pages,
      recovered_bytes: recovered.recovered_bytes,
      elapsed_ms: performance.now() - t0,
      local_identity_preserved: restored.preserved_identity,
    };
  }

  private recoverDurablePatches(): {
    state: SnapshotApplyState;
    recovered_patches: number;
    recovered_pages: number;
    recovered_bytes: number;
  } {
    let state = readJsonFile<SnapshotApplyState>(this.statePath);
    if (!Number.isFinite(state.seq)) state.seq = 0;
    if (!Number.isFinite(state.page_size) || state.page_size <= 0) state.page_size = 4096;
    let recoveredPatches = 0;
    let recoveredPages = 0;
    let recoveredBytes = 0;
    for (const patch of listPatchFiles(this.patchesDir)) {
      if (patch.seq <= state.seq) continue;
      const buf = fs.readFileSync(patch.file);
      const decoded = decodeDeltaSegment(buf, state.page_size);
      recoveredBytes += applyPagesToSnapshot(
        this.snapshotPath,
        decoded.meta.dbSize,
        decoded.pages,
        decoded.meta.pageSize,
      );
      recoveredPages += decoded.meta.pageCount;
      recoveredPatches++;
      const identity = readSnapshotFileIdentity(this.snapshotPath);
      state = {
        seq: patch.seq,
        db_size: decoded.meta.dbSize,
        page_size: decoded.meta.pageSize,
        updated_at: new Date().toISOString(),
        snapshot: identity,
      };
      atomicWriteFile(this.statePath, JSON.stringify(state, null, 2) + "\n");
    }
    if (!state.snapshot) {
      state = { ...state, snapshot: readSnapshotFileIdentity(this.snapshotPath) };
    }
    this.statsCounter.recoveredPatches += recoveredPatches;
    this.statsCounter.recoveredPages += recoveredPages;
    this.statsCounter.recoveredBytes += recoveredBytes;
    this.statsCounter.prunedPatches += pruneAppliedPatches(this.patchesDir, state.seq, 1);
    return {
      state,
      recovered_patches: recoveredPatches,
      recovered_pages: recoveredPages,
      recovered_bytes: recoveredBytes,
    };
  }

  private startLeaseHeartbeat(): void {
    this.heartbeat = new LeaseHeartbeat({
      durableDir: this.durableDir,
      lease: this.lease,
      ttlMs: this.leaseTtlMs,
      onLost: (reason) => {
        this.fenced = true;
        const err: any = new Error(`lease lost: ${reason}`);
        err.code = "ERR_FENCED";
        err.reason = reason;
        this.lastError = `${err.code}: ${err.message}`;
        this.watchdog.noteFailure(err);
      },
      onRenewed: (expiresAtMs) => {
        this.lastLeaseRenewAt = Date.now();
        if (this.lease) this.lease.expires_at_ms = expiresAtMs;
      },
    });
    if (!this.heartbeat.start()) {
      this.heartbeat = null;
    }
  }

  private stopLeaseHeartbeat(): boolean {
    if (!this.heartbeat) return true;
    const stopped = this.heartbeat.stop();
    if (!stopped) {
      this.lastError = "lease heartbeat did not stop in time; skipping owner.json release";
    }
    return stopped;
  }

  private assertLeaseForWrite(): void {
    if (this.mode === "direct") return;
    if (this.fenced) {
      const err: any = new Error("writer is fenced");
      err.code = "ERR_FENCED";
      err.reason = "fenced";
      throw err;
    }
    const lost = this.heartbeat?.lost();
    if (lost) {
      const reason = this.heartbeat?.lostReason() ?? "lease_lost";
      this.fenced = true;
      const err: any = new Error(`lease lost: ${reason}`);
      err.code = "ERR_FENCED";
      err.reason = reason;
      throw err;
    }
    this.renewLeaseIfNeeded();
  }

  private renewLeaseIfNeeded(force = false): void {
    if (this.mode === "direct" || !this.lease) return;
    if (this.heartbeat?.lost()) {
      const reason = this.heartbeat.lostReason();
      this.fenced = true;
      const err = new Error(`lease lost: ${reason}`);
      (err as any).code = "ERR_FENCED";
      (err as any).reason = reason;
      throw err;
    }
    const now = Date.now();
    if (!force && now - this.lastLeaseRenewAt < Math.max(200, Math.floor(this.leaseTtlMs / 3))) return;
    const res = renewLease(this.durableDir, this.lease, this.leaseTtlMs);
    if (!res.ok) {
      this.fenced = true;
      const err = new Error(`lease lost: ${res.reason}`);
      (err as any).code = "ERR_FENCED";
      (err as any).reason = res.reason;
      throw err;
    }
    this.lastLeaseRenewAt = now;
  }

  private checkFence(): void {
    const chk = verifyFence(this.durableDir, this.lease);
    if (!chk.ok) {
      this.fenced = true;
      const err = new Error(`lease lost: ${chk.reason}`);
      (err as any).code = "ERR_FENCED";
      (err as any).reason = chk.reason;
      throw err;
    }
  }

  private stagedEstimatedBytes(): number {
    return estimatePatchBytes(this.stagedPages.size, this.pageSize);
  }

  private captureOnce(): boolean {
    if (this.fenced) return false;
    const maxPages = Math.max(1, Math.floor(this.policy.max_delta_pages));
    const maxBytes = Math.max(this.pageSize, Math.floor(this.policy.max_delta_bytes));
    const remainingPages = Math.max(1, maxPages - this.stagedPages.size);
    const remainingBytes = Math.max(this.pageSize, maxBytes - this.stagedEstimatedBytes());
    const prevState = this.walState;
    const tCapture = performance.now();
    const res = captureWalChanges(this.walPath, prevState, {
      maxPages: remainingPages,
      maxBytes: remainingBytes,
    });
    const captureMs = performance.now() - tCapture;

    const needResync =
      !this.initialResyncDone || this.resyncPending || (res.chainReset && prevState.valid);
    let resync: { pages: Map<number, Buffer>; dbSize: number } | null = null;
    if (needResync) {
      const rr = resyncLocalDb(this.localPath, this.snapshotPath, this.pageSize);
      if (rr.kind === "unstable") {
        this.resyncPending = true;
        return false;
      }
      this.resyncPending = false;
      this.initialResyncDone = true;
      if (rr.kind === "done") {
        resync = { pages: rr.pages, dbSize: rr.dbSize };
        this.statsCounter.resyncs++;
        this.statsCounter.resyncedPages += rr.pages.size;
      }
    }

    const gapWithoutNewHeader =
      res.chainReset &&
      prevState.valid &&
      res.commits === 0 &&
      res.state.valid &&
      res.state.saltHex === prevState.saltHex &&
      res.state.magic === prevState.magic &&
      res.state.pageSize === prevState.pageSize;
    this.walState = gapWithoutNewHeader ? emptyWalState() : res.state;
    if (res.chainReset) this.statsCounter.chainResets++;

    let progressed = false;
    if (resync) {
      const maxPage = Math.ceil(resync.dbSize / this.pageSize);
      for (const pgno of Array.from(this.stagedPages.keys())) {
        if (pgno > maxPage) this.stagedPages.delete(pgno);
      }
      for (const [pgno, page] of resync.pages) this.stagedPages.set(pgno, page);
      const sizeChanged = resync.dbSize !== this.state.db_size;
      this.stagedDbSize = sizeChanged ? resync.dbSize : 0;
      if (this.stagedFirstCaptureAt === 0 && this.hasStaged()) this.stagedFirstCaptureAt = Date.now();
      progressed = resync.pages.size > 0 || sizeChanged;
    }

    if (res.pages.size === 0 && res.dbSizeBytes === 0 && res.commits === 0) return progressed;
    this.pendingCaptureMs += captureMs;
    if (this.stagedFirstCaptureAt === 0) this.stagedFirstCaptureAt = Date.now();
    for (const [pgno, page] of res.pages) this.stagedPages.set(pgno, page);
    this.stagedCommits += res.commits;
    this.statsCounter.capturedCommits += res.commits;
    this.statsCounter.walFramesCaptured += res.frames;
    if (res.dbSizeBytes > 0) this.stagedDbSize = res.dbSizeBytes;
    return true;
  }

  private flushPatch(): boolean {
    const pages = this.stagedPages;
    const dbSize = this.stagedDbSize > 0 ? this.stagedDbSize : this.state.db_size;
    if (pages.size === 0 && (this.stagedDbSize <= 0 || dbSize === this.state.db_size)) {
      this.stagedDbSize = 0;
      this.stagedCommits = 0;
      this.stagedFirstCaptureAt = 0;
      return false;
    }
    this.checkFence();
    const tFlush = performance.now();
    const captureMs = this.pendingCaptureMs;
    const seq = this.state.seq + 1;
    const tEncode = performance.now();
    const buf = encodeDeltaSegment(this.pageSize, dbSize, pages);
    const encodeMs = performance.now() - tEncode;
    const file = path.join(this.patchesDir, patchFileName(seq));
    const tJournal = performance.now();
    atomicWriteFile(file, buf);
    const journalMs = performance.now() - tJournal;
    this.statsCounter.patchesWritten++;
    this.statsCounter.patchJournalBytes += buf.length;
    this.statsCounter.pagesApplied += pages.size;

    const tApply = performance.now();
    const applyBytes = applyPagesToSnapshot(this.snapshotPath, dbSize, pages, this.pageSize);
    const applyMs = performance.now() - tApply;
    this.statsCounter.snapshotApplyBytes += applyBytes;
    const page1 = pages.get(1);
    if (page1 && page1.length >= 100) {
      this.snapshotHeader = snapshotHeaderIdentityFromBytes(page1);
    }
    const identity = snapshotIdentityForPath(this.snapshotPath, this.snapshotHeader ?? undefined);
    this.snapshotHeader = {
      change_counter: identity.change_counter,
      header_sha256: identity.header_sha256,
    };
    const nextState: SnapshotApplyState = {
      seq,
      db_size: dbSize,
      page_size: this.pageSize,
      updated_at: new Date().toISOString(),
      snapshot: identity,
    };
    const stateText = JSON.stringify(nextState, null, 2) + "\n";
    const tState = performance.now();
    atomicWriteFile(this.statePath, stateText);
    const stateMs = performance.now() - tState;
    this.statsCounter.metadataBytes += Buffer.byteLength(stateText);
    this.state = nextState;
    const tPrune = performance.now();
    this.statsCounter.prunedPatches += pruneAppliedPatches(this.patchesDir, this.state.seq, 1);
    const pruneMs = performance.now() - tPrune;
    const flushMs = performance.now() - tFlush + captureMs;
    const written = this.metrics || this.runtimeOps ? buf.length + applyBytes + Buffer.byteLength(stateText) : 0;
    if (this.metrics) {
      this.metrics.record("maintenance", "patch_apply", flushMs, {
        ok: true,
        bytes: written,
        rows: pages.size,
      });
    }
    if (this.runtimeOps) {
      const opId = this.runtimeOps.recordOp({
        phase: "steady",
        op_group: "maintenance",
        op_name: "patch_apply",
        duration_ms: flushMs,
        bytes_written: written,
        pages_read: pages.size,
        pages_missed: pages.size,
        nfs_writes: 3,
        nfs_bytes: written,
        fsyncs: 4,
        status: "ok",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "wal_capture",
        source: "local_file",
        duration_ms: captureMs,
        bottleneck: "local_io",
        note: `${pages.size} distinct page(s) coalesced from committed WAL frames`,
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "delta_encode",
        source: "local_file",
        duration_ms: encodeMs,
        bottleneck: "local_io",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "journal_write",
        source: "nfs",
        bytes: buf.length,
        duration_ms: journalMs,
        bottleneck: "nfs_write",
        note: `patch-${seq} atomic write + fsync + rename`,
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "snapshot_apply",
        source: "nfs",
        bytes: applyBytes,
        duration_ms: applyMs,
        bottleneck: "nfs_write",
        note: "pwrite changed pages into snapshot.db + fsync",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "state_write",
        source: "nfs",
        bytes: Buffer.byteLength(stateText),
        duration_ms: stateMs,
        bottleneck: "nfs_write",
        note: "atomic state.json advance",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "patch_prune",
        source: "nfs",
        duration_ms: pruneMs,
        bottleneck: "metadata_rpc",
      });
    }
    this.pendingCaptureMs = 0;

    this.stagedPages = new Map();
    this.stagedCommits = 0;
    this.stagedDbSize = 0;
    this.stagedFirstCaptureAt = 0;
    this.updateLocalUsage();
    return true;
  }

  private hasStaged(): boolean {
    return this.stagedPages.size > 0 || this.stagedDbSize > 0;
  }

  /** Incremental sync health (stall watchdog state). */
  syncStatus(): SyncHealthSnapshot {
    if (this.publisher) this.syncWorkerState();
    return this.watchdog.status();
  }

  /** Throw ERR_SYNC_STALE when incremental syncing has stalled past the threshold. */
  assertSyncHealthy(): void {
    if (this.publisher) this.syncWorkerState();
    this.watchdog.assertHealthy();
  }

  private captureUntilStopped(forceFlush: boolean): number {
    let flushed = 0;
    const maxPages = Math.max(1, Math.floor(this.policy.max_delta_pages));
    const maxBytes = Math.max(this.pageSize, Math.floor(this.policy.max_delta_bytes));
    for (let i = 0; i < 4096; i++) {
      const progressed = this.captureOnce();
      const stagedBytes = this.stagedEstimatedBytes();
      if (this.stagedPages.size >= maxPages || stagedBytes >= maxBytes) {
        if (this.flushPatch()) flushed++;
        if (!progressed) continue;
      }
      if (!progressed) break;
    }
    if (forceFlush) {
      let resyncAttempts = 0;
      while (this.resyncPending && resyncAttempts < 256) {
        resyncAttempts++;
        this.captureOnce();
      }
      if (this.resyncPending) {
        throw new Error("local database kept changing during resync");
      }
    }
    if (forceFlush && this.hasStaged()) {
      if (this.flushPatch()) flushed++;
    }
    return flushed;
  }

  private localUsageNow(): SnapshotApplyUsage {
    if (this.mode === "direct") {
      const dbBytes = fileSize(this.snapshotPath);
      const walBytes = fileSize(this.walPath);
      return {
        hotBytes: 0,
        walBytes,
        stagedBytes: 0,
        usedBytes: walBytes,
        limitBytes: 0,
        pressure: 0,
        dbLogicalBytes: dbBytes,
      };
    }
    const hotBytes = fileAllocatedBytes(this.localPath);
    const walBytes = fileSize(this.walPath);
    const stagedBytes = this.stagedEstimatedBytes();
    const usedBytes = hotBytes + walBytes + stagedBytes;
    const limitBytes = Math.max(0, Math.floor(this.policy.local_storage_limit_bytes));
    return {
      hotBytes,
      walBytes,
      stagedBytes,
      usedBytes,
      limitBytes,
      pressure: limitBytes > 0 ? usedBytes / limitBytes : 0,
      dbLogicalBytes: this.state?.db_size ?? 0,
    };
  }

  private updateLocalUsage(): void {
    if (this.mode === "direct") {
      const dbBytes = fileSize(this.snapshotPath);
      if (this.state) this.state = { ...this.state, db_size: dbBytes };
      this.usage = this.localUsageNow();
      this.backpressured = false;
      return;
    }
    if (this.publisher) {
      this.syncWorkerState();
      return;
    }
    this.usage = this.localUsageNow();
    if (this.usage.pressure >= 0.95) this.backpressured = true;
    else if (this.usage.pressure <= this.policy.local_low_water_ratio) this.backpressured = false;
  }

  private checkpointLocal(): void {
    if (this.driver.isTransaction) return;
    const t0 = performance.now();
    this.renewLeaseIfNeeded();
    const pub = this.publisher;
    let paused = false;
    if (pub) {
      if (!this.fenced) this.flush();
      pub.pause();
      paused = true;
    } else {
      this.captureUntilStopped(true);
      this.updateLocalUsage();
    }
    let checkpointError: any = null;
    try {
      this.driver.exec("PRAGMA wal_checkpoint(TRUNCATE);");
    } catch (e) {
      checkpointError = e;
    }
    if (paused) {
      try {
        pub?.resume();
      } catch (e) {
        if (!checkpointError) checkpointError = e;
        else this.lastError = formatSyncError(e);
      }
    }
    if (checkpointError) throw checkpointError;
    this.statsCounter.checkpoints++;
    if (pub) {
      this.syncWorkerState();
    } else {
      this.updateLocalUsage();
    }
    const duration = performance.now() - t0;
    if (this.metrics) {
      this.metrics.record("maintenance", "local_checkpoint", duration, { ok: true });
    }
    if (this.runtimeOps) {
      const opId = this.runtimeOps.recordOp({
        phase: "steady",
        op_group: "maintenance",
        op_name: "local_checkpoint",
        duration_ms: duration,
        fsyncs: 2,
        status: "ok",
      });
      this.runtimeOps.recordSpan(opId, {
        span_kind: "local_fsync",
        source: "local_file",
        duration_ms: duration,
        bottleneck: "local_fsync",
        note: "PRAGMA wal_checkpoint(TRUNCATE)",
      });
    }
  }

  private drainLocalPressure(): void {
    this.flush();
    if (!this.driver.isTransaction) this.checkpointLocal();
    if (this.usage.pressure >= 0.95) {
      const err = new Error(
        `local storage budget exhausted (used=${this.usage.usedBytes} limit=${this.usage.limitBytes}, mode=snapshot-apply-sync)`,
      );
      (err as any).code = "ERR_LOCAL_STORAGE_LIMIT";
      throw err;
    }
    this.backpressured = false;
  }

  private tick(): void {
    if (this.mode === "direct") return;
    if (this.closed || this.closing || this.tickBusy) return;
    this.tickBusy = true;
    try {
      if (this.fenced) {
        this.watchdog.check();
        return;
      }
      this.renewLeaseIfNeeded();
      const maxPages = Math.max(1, Math.floor(this.policy.max_delta_pages));
      const maxBytes = Math.max(this.pageSize, Math.floor(this.policy.max_delta_bytes));
      let drained = false;
      for (let i = 0; i < 16; i++) {
        const progressed = this.captureOnce();
        const stagedBytes = this.stagedEstimatedBytes();
        const elapsed = this.stagedFirstCaptureAt ? Date.now() - this.stagedFirstCaptureAt : 0;
        const pressure = this.localUsageNow().pressure;
        if (
          this.hasStaged() &&
          (this.stagedPages.size >= maxPages ||
            stagedBytes >= maxBytes ||
            elapsed >= this.policy.delta_flush_interval_ms ||
            pressure >= this.policy.local_high_water_ratio)
        ) {
          this.flushPatch();
        }
        if (!progressed) {
          drained = true;
          break;
        }
      }
      this.updateLocalUsage();
      if (this.usage.pressure >= this.policy.local_high_water_ratio && !this.driver.isTransaction) {
        this.checkpointLocal();
      }
      if (this.backpressured && !this.driver.isTransaction) this.drainLocalPressure();
      if (drained && !this.hasStaged() && !this.resyncPending) this.watchdog.noteSuccess();
      else if (this.hasStaged() || this.resyncPending) this.watchdog.notePending();
      this.watchdog.check();
    } catch (e: any) {
      this.lastError = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
      this.watchdog.noteFailure(e);
      if (e?.code === "ERR_FENCED") this.fenced = true;
      throw e;
    } finally {
      this.tickBusy = false;
    }
  }

  /** Force capture + durable apply of all committed WAL frames. */
  flush(): void {
    if (this.closed) return;
    if (this.mode === "direct") {
      if (this.driver && !this.driver.isTransaction) {
        this.driver.exec("PRAGMA wal_checkpoint(TRUNCATE);");
      }
      this.updateLocalUsage();
      return;
    }
    if (this.publisher) {
      try {
        this.publisher.flush();
        this.syncWorkerState();
        if (!this.fenced) this.watchdog.noteSuccess();
        this.watchdog.check();
      } catch (e: any) {
        this.lastError = formatSyncError(e);
        if (e?.code === "ERR_FENCED") this.fenced = true;
        this.watchdog.noteFailure(e);
        throw e;
      }
      return;
    }
    try {
      this.renewLeaseIfNeeded();
      this.captureUntilStopped(true);
      this.updateLocalUsage();
      if (!this.hasStaged()) this.watchdog.noteSuccess();
      else this.watchdog.notePending();
      this.watchdog.check();
    } catch (e) {
      this.watchdog.noteFailure(e);
      throw e;
    }
  }

  private ensureCapacityForWrite(): void {
    if (this.closed || this.closing) throw new Error("SnapshotApplySyncDatabase is closed");
    this.assertWriteAllowed();
    if (this.publisher) {
      if (this.workerNeedCheckpoint && !this.driver.isTransaction) {
        this.checkpointLocal();
        this.syncWorkerState();
      }
      if (this.backpressured) this.drainLocalPressure();
      return;
    }
    if (this.backpressured) this.drainLocalPressure();
  }

  private queryPlanFor(sql: string): { uses_index: number; explain_plan: string } | null {
    if (this.queryPlans.has(sql)) return this.queryPlans.get(sql) ?? null;
    let classified: { uses_index: number; explain_plan: string } | null = null;
    try {
      const stmt = this.driver.prepare(`EXPLAIN QUERY PLAN ${sql}`);
      const placeholderCount = (sql.match(/\?/g) || []).length;
      const rows = placeholderCount > 0 ? stmt.all(...Array(placeholderCount).fill(null)) : stmt.all();
      classified = classifyQueryPlan(rows);
    } catch {
      classified = null;
    }
    this.queryPlans.set(sql, classified);
    return classified;
  }

  private recordStatement(
    cls: SqlClass,
    sql: string,
    kind: string,
    res: any,
    durationMs: number,
    status: string,
    error?: string,
  ): void {
    if (!this.runtimeOps && !this.metrics) return;
    let rowsReturned = 0;
    if (kind === "all" || kind === "iterate") rowsReturned = Array.isArray(res) ? res.length : 0;
    else if (kind === "get") rowsReturned = res === null || res === undefined ? 0 : 1;
    else rowsReturned = Number(res?.changes ?? 0);
    if (this.metrics) {
      const category: SqliteMetricCategory =
        cls.op_name === "commit" || cls.op_name === "rollback" ? "commit" : cls.is_read ? "query" : "write";
      this.metrics.record(category, cls.op_name, durationMs, {
        ok: status === "ok",
        rows: rowsReturned,
        error,
        sql,
      });
    }
    if (!this.runtimeOps) return;
    let phase: RuntimePhase = "steady";
    if (cls.is_read) {
      if (cls.cold_budget && this.coldHistoryBudget > 0) {
        phase = "cold_start";
        this.coldHistoryBudget--;
      } else {
        phase = "warm";
      }
    }
    const opId = this.runtimeOps.recordOp({
      phase,
      op_group: cls.op_group,
      op_name: cls.op_name,
      duration_ms: durationMs,
      sql_text: sql,
      rows_returned: rowsReturned,
      status,
      error: error ?? null,
    });
    let bottleneck: RuntimeBottleneck = "local_io";
    let planNote: string | null = null;
    if (cls.is_read) {
      const plan = this.queryPlanFor(sql);
      if (plan) {
        planNote = plan.explain_plan;
        const upper = plan.explain_plan.toUpperCase();
        if (plan.uses_index === 0) bottleneck = "sql_scan";
        else if (upper.includes("TEMP B-TREE")) bottleneck = "temp_sort";
        else if (plan.uses_index === 1) bottleneck = "sql_table_lookup";
        else bottleneck = "sql_index_lookup";
        this.runtimeOps.recordQueryPlanResult(sql, plan, rowsReturned, durationMs);
      }
    }
    this.runtimeOps.recordSpan(opId, {
      span_kind: cls.is_read
        ? bottleneck === "sql_scan" || bottleneck === "temp_sort"
          ? "sql_scan"
          : "sql_exec"
        : "local_commit",
      source: "local_file",
      duration_ms: durationMs,
      bottleneck,
      note: planNote,
    });
  }

  private runStatement(
    kind: "run" | "get" | "all" | "iterate",
    cls: SqlClass | null,
    sql: string,
    raw: any,
    args: any[],
  ): any {
    if (this.closed || this.closing) throw new Error("SnapshotApplySyncDatabase is closed");
    const isWrite = cls !== null && !cls.is_read && cls.op_name !== "rollback";
    if (isWrite) {
      if (cls!.op_name === "commit") {
        this.assertWriteAllowed();
      } else this.ensureCapacityForWrite();
    }
    const recording = !!(this.metrics || this.runtimeOps);
    const t0 = recording ? performance.now() : 0;
    try {
      const res = raw[kind](...args);
      if (recording && cls) this.recordStatement(cls, sql, kind, res, performance.now() - t0, "ok");
      if (isWrite && !this.driver.isTransaction) {
        this.noteCommittedWrite();
      }
      return res;
    } catch (e: any) {
      if (recording && cls) {
        this.recordStatement(cls, sql, kind, null, performance.now() - t0, "error", `${e?.code || e?.name || "Error"}: ${e?.message || e}`);
      }
      throw e;
    }
  }

  prepare(sql: string): any {
    if (this.closed || this.closing) throw new Error("SnapshotApplySyncDatabase is closed");
    const raw = this.driver.prepare(sql);
    const cls = classifySqlCached(sql);
    const self = this;
    const run = (...args: any[]) => self.runStatement("run", cls, sql, raw, args);
    const get = (...args: any[]) => self.runStatement("get", cls, sql, raw, args);
    const all = (...args: any[]) => self.runStatement("all", cls, sql, raw, args);
    const iterate = (...args: any[]) => self.runStatement("iterate", cls, sql, raw, args);
    const bound = new Map<PropertyKey, any>();
    return new Proxy(raw, {
      get(target, prop) {
        if (prop === "run") return run;
        if (prop === "get") return get;
        if (prop === "all") return all;
        if (prop === "iterate") return iterate;
        const value = Reflect.get(target, prop, target);
        if (typeof value !== "function") return value;
        let fn = bound.get(prop);
        if (!fn) {
          fn = value.bind(target);
          bound.set(prop, fn);
        }
        return fn;
      },
    });
  }

  exec(sql: string): void {
    if (this.closed || this.closing) throw new Error("SnapshotApplySyncDatabase is closed");
    const cls = classifySqlCached(sql);
    const isWrite = cls !== null && !cls.is_read && cls.op_name !== "rollback";
    if (isWrite) {
      if (cls!.op_name === "commit") {
        this.assertWriteAllowed();
      } else this.ensureCapacityForWrite();
    }
    const recording = !!(this.metrics || this.runtimeOps);
    const t0 = recording ? performance.now() : 0;
    try {
      this.driver.exec(sql);
      if (recording && cls) this.recordStatement(cls, sql, "exec", null, performance.now() - t0, "ok");
      if (isWrite && !this.driver.isTransaction) {
        this.noteCommittedWrite();
      }
    } catch (e: any) {
      if (recording && cls) {
        this.recordStatement(cls, sql, "exec", null, performance.now() - t0, "error", `${e?.code || e?.name || "Error"}: ${e?.message || e}`);
      }
      throw e;
    }
  }

  function(...args: any[]): any {
    return (this.driver.function as any)(...args);
  }

  aggregate(...args: any[]): any {
    return (this.driver.aggregate as any)(...args);
  }

  createTagStore(...args: any[]): any {
    return (this.driver.createTagStore as any)(...args);
  }

  location(...args: any[]): any {
    return (this.driver.location as any)(...args);
  }

  createSession(...args: any[]): any {
    return (this.driver.createSession as any)(...args);
  }

  applyChangeset(...args: any[]): any {
    return (this.driver.applyChangeset as any)(...args);
  }

  enableLoadExtension(enable: boolean): void {
    this.driver.enableLoadExtension(enable);
  }

  enableDefensive(enable: boolean): void {
    this.driver.enableDefensive(enable);
  }

  loadExtension(...args: any[]): void {
    (this.driver.loadExtension as any)(...args);
  }

  setAuthorizer(...args: any[]): any {
    return (this.driver.setAuthorizer as any)(...args);
  }

  netvfsStats(): any {
    return this.driver.netvfsStats();
  }

  resetNetVfsStats(): void {
    this.driver.resetNetVfsStats();
  }

  updatePolicy(next: Partial<PolicyConfig>): void {
    this.policy = { ...this.policy, ...next };
    if (this.publisher) this.publisher.updatePolicy(this.policy);
    this.updateLocalUsage();
  }

  getState(): SnapshotApplyState {
    if (this.publisher) this.syncWorkerState();
    if (this.mode === "direct") {
      const dbBytes = fileSize(this.snapshotPath);
      if (this.state) this.state = { ...this.state, db_size: dbBytes };
    }
    return { ...this.state };
  }

  runtimeOpsSummary(exportFile?: string | null): RuntimeOpsSummary {
    if (this.publisher) this.syncWorkerState();
    if (!this.runtimeOps) throw new Error("runtime ops recording is disabled");
    return this.runtimeOps.exportSummary(exportFile);
  }

  runtimeOpsRootCause(opName: string, phase?: string) {
    if (this.publisher) this.syncWorkerState();
    if (!this.runtimeOps) throw new Error("runtime ops recording is disabled");
    return this.runtimeOps.rootCause(opName, phase);
  }

  /** Lightweight in-memory metrics snapshot, or null when the metrics option is off. */
  metricsSnapshot(): SqliteMetricsSnapshot | null {
    if (this.publisher) this.syncWorkerState();
    return this.metrics ? this.metrics.snapshot() : null;
  }

  /** Clear lightweight metrics counters (safe no-op when disabled). */
  resetMetrics(): void {
    this.metrics?.reset();
  }

  stats(): any {
    if (this.publisher) this.syncWorkerState();
    return {
      strategy: this.mode === "direct" ? "snapshot-direct-sync" : "snapshot-apply-sync",
      mode: this.mode,
      fastLocalPath: this.fastLocalPath,
      counters: { ...this.statsCounter },
      policy: this.policy,
      usage: { ...this.usage },
      state: { ...this.state },
      restoreInfo: this.restoreInfo,
      lastError: this.lastError,
      backpressured: this.backpressured,
      fenced: this.fenced,
      sync: this.watchdog.status(),
      uptime_ms: performance.now() - this.startedAt,
    };
  }

  close(): void {
    if (this.closed) return;
    if (this.closing) return;
    this.closing = true;
    const tClose = performance.now();
    if (this.disposeShutdownHandlers) {
      try {
        this.disposeShutdownHandlers();
      } catch {
        // ignore
      }
      this.disposeShutdownHandlers = null;
    }
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    let cleanClose = false;
    try {
      if (!this.fenced) this.flush();
      cleanClose = !this.fenced;
    } finally {
      try {
        this.stopPublisherWorker();
      } catch {
        // ignore publisher stop failure during close
      }
      try {
        if (this.driver) this.driver.close();
        if (cleanClose && this.mode === "snapshot-apply") {
          writeLocalAlignMarker(this.localPath, this.snapshotPath, this.statePath, this.patchesDir, this.state);
        }
      } finally {
        const leaseSafe = this.stopLeaseHeartbeat();
        try {
          if (this.lease && leaseSafe) releaseLease(this.durableDir, this.lease);
        } catch {
          // ignore release failure during close
        }
        try {
          if (this.runtimeOps) {
            this.runtimeOps.recordOp({
              phase: "steady",
              op_group: "maintenance",
              op_name: "close",
              duration_ms: performance.now() - tClose,
              status: "ok",
            });
            this.runtimeOps.close();
          }
        } catch {
          // metrics export failure must not mask close
        }
        this.closed = true;
      }
    }
  }
}

export function openSnapshotApplyDatabaseSync(opts: SnapshotApplySyncOptions): SnapshotApplySyncDatabase {
  return new SnapshotApplySyncDatabase(opts);
}
