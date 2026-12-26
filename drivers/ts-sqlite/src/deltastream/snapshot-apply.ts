/**
 * SnapshotApplyDatabase: local hot SQLite + incremental page deltas applied
 * directly to a materialized SQLite snapshot on the shared durable directory.
 *
 * Durable layout:
 *   snapshot.db                 latest valid SQLite snapshot (single file)
 *   patches/patch-NNNNNNNN.dsp  patch-ahead journal (DSDELTA1 page images + CRC)
 *   state.json                  { seq, db_size, page_size, updated_at, snapshot }
 *   policy.json / owner.json / leases/  policy + single-writer lease
 *
 * Write path:
 *   capture committed local WAL frames -> encode one patch segment -> write
 *   patch atomically (fsync + rename) -> pwrite changed pages into snapshot.db
 *   (ftruncate + fsync) -> atomically advance state.json -> prune applied
 *   patches. A crash after the patch write is recovered by replaying patches
 *   with seq > state.seq (idempotent page writes), then the single snapshot file
 *   is copied to local storage on cold start. There is no shard rebuild and no
 *   compaction/merge write amplification.
 */
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { performance } from "node:perf_hooks";

import { GroupCommitDatabase, type GroupCommitStats, type GroupPragmas } from "../group-commit.ts";
import type { SqliteDriverOptions } from "../sqlite-driver.ts";
import { detectStorageKind } from "../storage.ts";
import {
  createSqliteMetrics,
  type SqliteMetricCategory,
  type SqliteMetrics,
  type SqliteMetricsOptions,
  type SqliteMetricsSnapshot,
} from "../sqlite-metrics.ts";
import {
  acquireLease,
  atomicWriteFile,
  fsyncDir,
  readJsonFile,
  readOwner,
  releaseLease,
  renewLease,
  verifyFence,
  writePolicySnapshot,
} from "./durable.ts";
import {
  RuntimeOpsRecorder,
  classifyQueryPlan,
  type RuntimeBottleneck,
  type RuntimeOpsOptions,
  type RuntimeOpsSummary,
  type RuntimePhase,
} from "./runtime-ops.ts";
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
import {
  captureWalChanges,
  decodeDeltaSegment,
  emptyWalState,
  encodeDeltaSegment,
  resyncLocalDb,
  type WalCaptureState,
} from "./wal.ts";
import { listPatchFiles, pruneAppliedPatches } from "./snapshot-patch-io.ts";
export { listPatchFiles, pruneAppliedPatches };

export type SnapshotApplyMode = "snapshot-apply" | "direct";

/**
 * Local POSIX durable paths open SQLite directly (no hot copy, patch journal
 * or lease) unless fastLocalPath explicitly keeps the snapshot-apply path.
 */
export function resolveSnapshotApplyMode(durableDir: string, fastLocalPath?: boolean): SnapshotApplyMode {
  if (fastLocalPath) return "snapshot-apply";
  return detectStorageKind(durableDir) === "local" ? "direct" : "snapshot-apply";
}

export interface SnapshotApplyOptions {
  /** Container-local hot DB path (tmpfs/emptyDir/local NVMe). */
  localPath: string;
  /** Shared durable directory on the NFS/PVC mount. */
  durableDir: string;
  /**
   * Durable SQLite snapshot path. Defaults to <durableDir>/snapshot.db.
   * Relative paths resolve against durableDir; point this at the native DB
   * (for example "state.db" or an absolute path) to adopt/switch in place.
   */
  durableDbPath?: string;
  /**
   * Keep the local-hot snapshot-apply optimization when durableDir is on a
   * local POSIX filesystem. Default false: write directly to
   * durableDir/snapshot.db with SQLite.
   */
  fastLocalPath?: boolean;
  policy?: Partial<PolicyConfig>;
  leaseTtlMs?: number;
  leaseToken?: string;
  takeover?: boolean;
  /**
   * Max time to wait for a lease held by another pod/host to expire before
   * failing with ERR_LEASE_HELD. Defaults to leaseTtlMs + 2000; 0 fails fast.
   */
  leaseWaitMs?: number;
  /** Background tick loop (default true; timer is unref'd). */
  autoStart?: boolean;
  tickIntervalMs?: number;
  verifyRestore?: boolean;
  busyTimeoutMs?: number;
  cacheSizeKiB?: number;
  foreignKeys?: boolean;
  driverOptions?: Partial<SqliteDriverOptions>;
  /** Number of history-read statements charged to the cold_start phase on first access. */
  coldStartHistoryOps?: number;
  /**
   * Runtime ops statistics recorder (default enabled, buffered into a local
   * metrics SQLite file). Pass false to disable, or an object to choose the
   * dbPath/traceId/exportPath.
   */
  runtimeOps?: boolean | SnapshotApplyRuntimeOpsOptions;
  /**
   * Optional lightweight in-memory metrics (cold start, queries, writes,
   * commits, maintenance) with no extra SQLite file. Pass true, a shared
   * SqliteMetrics instance, or { onEvent, recentLimit, sqlLength }.
   */
  metrics?: boolean | SqliteMetrics | SqliteMetricsOptions;
  /**
   * Max time (ms) local committed data may stay unsynced before write paths
   * fail with ERR_SYNC_STALE. Default 30000; 0 disables the stall watchdog.
   */
  syncStallTimeoutMs?: number;
  /** Called once when the sync stall threshold is crossed. */
  onSyncError?: (error: SyncStaleError, status: SyncHealthSnapshot) => void;
}

export interface SnapshotApplyRuntimeOpsOptions extends RuntimeOpsOptions {
  enabled?: boolean;
}

export interface SnapshotApplyOpMeta {
  phase?: RuntimePhase;
  op_group?: string;
  op_name?: string;
  sql_text?: string;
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

export interface SnapshotFileIdentity {
  dev: string;
  ino: string;
  size: number;
  mtime_ns: string;
  ctime_ns: string;
  /** SQLite header change counter (offset 24), increments on native commits. */
  change_counter: number;
  /** SHA-256 of the first 100 SQLite header bytes. */
  header_sha256: string;
}

export interface SnapshotApplyState {
  seq: number;
  db_size: number;
  page_size: number;
  updated_at: string;
  /** Identity of the durable snapshot at the moment this state was published. */
  snapshot?: SnapshotFileIdentity;
}

export interface SnapshotApplyRestoreInfo {
  mode: SnapshotApplyMode;
  source: "durable" | "local-import" | "empty";
  bytes: number;
  patches: number;
  recovered_patches: number;
  recovered_pages: number;
  recovered_bytes: number;
  elapsed_ms: number;
  /** True when cold restore rewrote the existing local hot file in place, keeping dev/ino stable. */
  local_identity_preserved?: boolean;
  /** True when the clean-close marker proved localPath already matched durable state, so the copy was skipped. */
  restore_skipped?: boolean;
}

export interface SnapshotApplyUsage {
  hotBytes: number;
  walBytes: number;
  stagedBytes: number;
  usedBytes: number;
  limitBytes: number;
  pressure: number;
  dbLogicalBytes: number;
}

const PATCH_HEADER_BYTES = 32;
const CRC_BYTES = 4;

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
  // Windows rejects fsync on read-only descriptors; r+ works on both POSIX and Windows.
  const fd = fs.openSync(p, "r+");
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
}

function patchFileName(seq: number): string {
  return `patch-${String(seq).padStart(8, "0")}.dsp`;
}

function writeAllSync(fd: number, buf: Buffer, position: number): void {
  let off = 0;
  while (off < buf.length) {
    const n = fs.writeSync(fd, buf, off, buf.length - off, position + off);
    if (n <= 0) throw new Error("short write applying snapshot patch");
    off += n;
  }
}

function applyPagesToSnapshot(
  snapshotPath: string,
  dbSize: number,
  pages: Map<number, Buffer>,
  pageSize: number,
): number {
  const fd = fs.openSync(snapshotPath, "r+");
  try {
    for (const [pgno, page] of pages) writeAllSync(fd, page, (pgno - 1) * pageSize);
    const st = fs.fstatSync(fd);
    if (st.size !== dbSize) fs.ftruncateSync(fd, dbSize);
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  return pages.size * pageSize;
}

function copyFileAtomic(src: string, dest: string): void {
  fs.mkdirSync(path.dirname(dest), { recursive: true });
  const tmp = `${dest}.tmp.${process.pid}.${crypto.randomBytes(4).toString("hex")}`;
  fs.copyFileSync(src, tmp);
  fsyncFile(tmp);
  fs.renameSync(tmp, dest);
  fsyncDir(path.dirname(dest));
}

export function resolveSnapshotDbPath(durableDir: string, durableDbPath?: string): string {
  return durableDbPath ? path.resolve(durableDir, durableDbPath) : path.join(durableDir, "snapshot.db");
}

export interface DurableSnapshotInspection {
  page_size: number;
  db_size: number;
  had_wal: boolean;
  had_shm: boolean;
  had_journal: boolean;
  checkpointed_wal: boolean;
  files_cleaned: number;
  note: string;
}

export interface DurableSnapshotStartup {
  has_durable: boolean;
  adopted: boolean;
  sidecars_recovered: boolean;
  state?: SnapshotApplyState;
  state_text?: string;
  inspection?: DurableSnapshotInspection;
  identity?: SnapshotFileIdentity;
}

function snapshotSidecarPaths(snapshotPath: string): { wal: string; shm: string; journal: string } {
  return {
    wal: `${snapshotPath}-wal`,
    shm: `${snapshotPath}-shm`,
    journal: `${snapshotPath}-journal`,
  };
}

export function hasDurableSnapshotSidecars(snapshotPath: string): boolean {
  const { wal, shm, journal } = snapshotSidecarPaths(snapshotPath);
  return fs.existsSync(wal) || fs.existsSync(shm) || fs.existsSync(journal);
}

export interface SnapshotHeaderIdentity {
  change_counter: number;
  header_sha256: string;
}

export interface SqliteHeaderInfo extends SnapshotHeaderIdentity {
  page_size: number;
}

export function snapshotHeaderIdentityFromBytes(bytes: Buffer): SnapshotHeaderIdentity {
  if (bytes.length < 100) throw new Error("SQLite header buffer must contain at least 100 bytes");
  return {
    change_counter: bytes.readUInt32BE(24),
    header_sha256: crypto.createHash("sha256").update(bytes.subarray(0, 100)).digest("hex"),
  };
}

export function readSqliteHeaderInfo(snapshotPath: string): SqliteHeaderInfo {
  const header = Buffer.alloc(100);
  let fd: number;
  try {
    fd = fs.openSync(snapshotPath, "r");
  } catch (e: any) {
    throw new Error(`durable snapshot ${snapshotPath} is unreadable: ${e?.message ?? e}`);
  }
  try {
    const n = fs.readSync(fd, header, 0, header.length, 0);
    if (n < 100) throw new Error(`durable snapshot ${snapshotPath} is too small to be a SQLite database`);
  } finally {
    fs.closeSync(fd);
  }
  if (header.subarray(0, 16).toString("latin1") !== "SQLite format 3\u0000") {
    throw new Error(`durable snapshot ${snapshotPath} is not a SQLite database`);
  }
  const raw = header.readUInt16BE(16);
  const pageSize = raw === 1 ? 65536 : raw;
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0) {
    throw new Error(`durable snapshot ${snapshotPath} has invalid SQLite page size ${pageSize}`);
  }
  return { page_size: pageSize, ...snapshotHeaderIdentityFromBytes(header) };
}

/** Build a snapshot identity from a fresh stat plus an optional cached header identity. */
export function snapshotIdentityForPath(
  snapshotPath: string,
  header?: SnapshotHeaderIdentity,
): SnapshotFileIdentity {
  const st = statIdentity(snapshotPath);
  if (!st) throw new Error(`durable snapshot ${snapshotPath} is missing or not a regular file`);
  const hdr = header ?? readSqliteHeaderInfo(snapshotPath);
  return {
    dev: st.dev,
    ino: st.ino,
    size: Number(st.size),
    mtime_ns: st.mtime_ns,
    ctime_ns: st.ctime_ns,
    change_counter: hdr.change_counter,
    header_sha256: hdr.header_sha256,
  };
}

export function readSnapshotFileIdentity(snapshotPath: string): SnapshotFileIdentity {
  const header = readSqliteHeaderInfo(snapshotPath);
  return snapshotIdentityForPath(snapshotPath, header);
}

export function sameSnapshotContentIdentity(
  a: SnapshotFileIdentity | null | undefined,
  b: SnapshotFileIdentity | null | undefined,
): boolean {
  return (
    !!a &&
    !!b &&
    a.size === b.size &&
    a.change_counter === b.change_counter &&
    a.header_sha256 === b.header_sha256
  );
}

function recoverDurableSnapshotSidecars(snapshotPath: string): {
  checkpointed_wal: boolean;
  files_cleaned: number;
  note: string;
  had_wal: boolean;
  had_shm: boolean;
  had_journal: boolean;
  recovered: boolean;
} {
  const { wal, shm, journal } = snapshotSidecarPaths(snapshotPath);
  const hadWal = fs.existsSync(wal);
  const hadShm = fs.existsSync(shm);
  const hadJournal = fs.existsSync(journal);
  if (!hadWal && !hadShm && !hadJournal) {
    return {
      checkpointed_wal: false,
      files_cleaned: 0,
      note: "",
      had_wal: false,
      had_shm: false,
      had_journal: false,
      recovered: false,
    };
  }
  let mode = "";
  let checkpointed = false;
  let db: DatabaseSync | null = null;
  try {
    db = new DatabaseSync(snapshotPath);
    const modeRow = db.prepare("PRAGMA journal_mode").get() as any;
    mode = String(modeRow?.journal_mode ?? Object.values(modeRow ?? {})[0] ?? "").toLowerCase();
    if (hadJournal) {
      // A hot rollback journal is rolled back on the first schema read.
      db.prepare("SELECT count(*) AS n FROM sqlite_schema").get();
    }
    if (fileSize(wal) > 0 && mode === "wal") {
      const row = db.prepare("PRAGMA wal_checkpoint(TRUNCATE)").get() as any;
      const busy = Number(row?.busy ?? Object.values(row ?? {})[0] ?? 0);
      if (Number.isFinite(busy) && busy !== 0) {
        const err = new Error(`durable snapshot WAL checkpoint is busy (${busy}) for ${snapshotPath}`);
        (err as any).code = "ERR_DURABLE_SNAPSHOT_BUSY";
        throw err;
      }
      checkpointed = true;
    }
  } catch (e: any) {
    if (e?.code === "ERR_DURABLE_SNAPSHOT_BUSY") throw e;
    throw new Error(`failed to recover durable snapshot sidecar files for ${snapshotPath}: ${e?.message ?? e}`);
  } finally {
    try {
      if (db) db.close();
    } catch {
      // best effort close before validating cleanup below
    }
  }
  if (fileSize(wal) > 0 && mode === "wal") {
    throw new Error(`durable snapshot WAL remains after checkpoint: ${wal}`);
  }
  let cleaned = 0;
  for (const p of [wal, shm, journal]) {
    if (fs.existsSync(p)) {
      unlinkQuiet(p);
      cleaned++;
    }
  }
  if (cleaned > 0) {
    try {
      fsyncDir(path.dirname(snapshotPath));
    } catch {
      // directory fsync is best effort after removing SQLite sidecars
    }
  }
  const notes: string[] = [];
  if (hadWal) notes.push(checkpointed ? "checkpointed durable snapshot WAL" : "removed stray durable snapshot WAL");
  if (hadShm) notes.push("removed durable snapshot SHM");
  if (hadJournal) notes.push("recovered/removed durable snapshot journal");
  return {
    checkpointed_wal: checkpointed,
    files_cleaned: cleaned,
    note: notes.join("; "),
    had_wal: hadWal,
    had_shm: hadShm,
    had_journal: hadJournal,
    recovered: true,
  };
}

function parseSnapshotFileIdentity(raw: any): SnapshotFileIdentity | undefined {
  if (!raw || typeof raw !== "object") return undefined;
  const stringField = (value: any): value is string => typeof value === "string" && value.length > 0;
  if (
    !stringField(raw.dev) ||
    !stringField(raw.ino) ||
    !stringField(raw.mtime_ns) ||
    !stringField(raw.ctime_ns) ||
    typeof raw.size !== "number" ||
    !Number.isFinite(raw.size) ||
    raw.size < 0 ||
    typeof raw.change_counter !== "number" ||
    !Number.isInteger(raw.change_counter) ||
    raw.change_counter < 0 ||
    typeof raw.header_sha256 !== "string" ||
    !/^[0-9a-f]{64}$/.test(raw.header_sha256)
  ) {
    return undefined;
  }
  return {
    dev: raw.dev,
    ino: raw.ino,
    size: raw.size,
    mtime_ns: raw.mtime_ns,
    ctime_ns: raw.ctime_ns,
    change_counter: raw.change_counter,
    header_sha256: raw.header_sha256,
  };
}

export function readValidSnapshotApplyState(statePath: string): SnapshotApplyState | null {
  try {
    const raw = JSON.parse(fs.readFileSync(statePath, "utf8"));
    if (!raw || typeof raw !== "object") return null;
    const seq = Number((raw as any).seq);
    const dbSize = Number((raw as any).db_size);
    const pageSize = Number((raw as any).page_size);
    if (!Number.isFinite(seq) || seq < 0) return null;
    if (!Number.isFinite(dbSize) || dbSize < 0) return null;
    if (!Number.isFinite(pageSize) || pageSize <= 0) return null;
    const snapshot = parseSnapshotFileIdentity((raw as any).snapshot);
    return {
      seq,
      db_size: dbSize,
      page_size: pageSize,
      updated_at: typeof (raw as any).updated_at === "string" ? (raw as any).updated_at : new Date().toISOString(),
      ...(snapshot ? { snapshot } : {}),
    };
  } catch {
    return null;
  }
}

/**
 * Reconcile durable startup state against an existing bare SQLite database.
 * When state.json is absent/invalid (first SnapshotApply deployment over a
 * native DB), derive a seq-0 state from the SQLite file instead of letting
 * bootstrap overwrite it. SQLite WAL/SHM/journal sidecars left by native
 * writers are recovered or cleaned before the snapshot is restored.
 */
export function resolveDurableSnapshotStartup(
  snapshotPath: string,
  statePath: string,
  patchesDir: string,
): DurableSnapshotStartup {
  if (fileSize(snapshotPath) <= 0) {
    return { has_durable: false, adopted: false, sidecars_recovered: false };
  }
  const recovery = recoverDurableSnapshotSidecars(snapshotPath);
  const header = readSqliteHeaderInfo(snapshotPath);
  const identity = snapshotIdentityForPath(snapshotPath, header);
  const pageSize = header.page_size;
  const dbSize = identity.size;
  const inspection: DurableSnapshotInspection = {
    page_size: pageSize,
    db_size: dbSize,
    had_wal: recovery.had_wal,
    had_shm: recovery.had_shm,
    had_journal: recovery.had_journal,
    checkpointed_wal: recovery.checkpointed_wal,
    files_cleaned: recovery.files_cleaned,
    note: recovery.note,
  };
  const existing = readValidSnapshotApplyState(statePath);
  if (!existing) {
    const pending = listPatchFiles(patchesDir);
    if (pending.length > 0) {
      const err = new Error(
        `durable snapshot ${snapshotPath} exists without a valid state.json but ${pending.length} patch file(s) remain in ${patchesDir}; refusing automatic adoption`,
      );
      (err as any).code = "ERR_DURABLE_ORPHAN_PATCHES";
      throw err;
    }
    const state: SnapshotApplyState = {
      seq: 0,
      db_size: dbSize,
      page_size: pageSize,
      updated_at: new Date().toISOString(),
      snapshot: identity,
    };
    const stateText = JSON.stringify(state, null, 2) + "\n";
    atomicWriteFile(statePath, stateText);
    return {
      has_durable: true,
      adopted: true,
      sidecars_recovered: recovery.recovered,
      state,
      state_text: stateText,
      inspection,
      identity,
    };
  }
  const pendingAhead = listPatchFiles(patchesDir).filter((p) => p.seq > existing.seq);
  if (pendingAhead.length > 0) {
    if (!existing.snapshot) {
      const err = new Error(
        `durable snapshot ${snapshotPath} has ${pendingAhead.length} pending patch(es) but state.json seq ${existing.seq} records no snapshot identity; refusing automatic replay`,
      );
      (err as any).code = "ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING";
      (err as any).pending_patches = pendingAhead.length;
      throw err;
    }
    if (!sameSnapshotContentIdentity(existing.snapshot, identity) || recovery.recovered) {
      const err = new Error(
        `durable snapshot ${snapshotPath} changed since state.json seq ${existing.seq} was published while ${pendingAhead.length} patch(es) are pending; refusing to replay patches over external modifications`,
      );
      (err as any).code = "ERR_DURABLE_SNAPSHOT_MODIFIED";
      (err as any).pending_patches = pendingAhead.length;
      (err as any).recorded_identity = existing.snapshot;
      (err as any).current_identity = identity;
      throw err;
    }
  }
  let state = existing;
  let stateText: string | undefined;
  const contentChanged = !sameSnapshotContentIdentity(existing.snapshot, identity);
  const statChanged =
    !existing.snapshot ||
    existing.snapshot.dev !== identity.dev ||
    existing.snapshot.ino !== identity.ino ||
    existing.snapshot.mtime_ns !== identity.mtime_ns ||
    existing.snapshot.ctime_ns !== identity.ctime_ns;
  if (
    pendingAhead.length === 0 &&
    (contentChanged ||
      statChanged ||
      existing.db_size !== dbSize ||
      existing.page_size !== pageSize)
  ) {
    state = {
      ...existing,
      db_size: dbSize,
      page_size: pageSize,
      updated_at: new Date().toISOString(),
      snapshot: identity,
    };
    stateText = JSON.stringify(state, null, 2) + "\n";
    atomicWriteFile(statePath, stateText);
  }
  return {
    has_durable: true,
    adopted: false,
    sidecars_recovered: recovery.recovered,
    state,
    state_text: stateText,
    inspection,
    identity,
  };
}

export interface SnapshotApplyHandoffOptions {
  durableDir: string;
  durableDbPath?: string;
  statePath?: string;
  patchesDir?: string;
}

export interface SnapshotApplyHandoffStatus {
  ok: boolean;
  code?: string;
  reason: string;
  pending_patches: number;
  state?: SnapshotApplyState;
  snapshot_identity?: SnapshotFileIdentity | null;
  lease_active?: boolean;
}

/**
 * Validate that the durable directory is in a clean state for switching from
 * SnapshotApply back to a native SQLite writer. Pending patches, an active
 * lease, SQLite sidecar files, or a snapshot whose content differs from the
 * identity recorded in state.json all reject the handoff.
 */
export function inspectSnapshotApplyHandoff(options: SnapshotApplyHandoffOptions): SnapshotApplyHandoffStatus {
  const durableDir = path.resolve(options.durableDir);
  const snapshotPath = resolveSnapshotDbPath(durableDir, options.durableDbPath);
  const statePath = options.statePath ? path.resolve(options.statePath) : path.join(durableDir, "state.json");
  const patchesDir = options.patchesDir ? path.resolve(options.patchesDir) : path.join(durableDir, "patches");
  const patches = listPatchFiles(patchesDir);
  let state: SnapshotApplyState | undefined;
  let identity: SnapshotFileIdentity | null = null;
  const pendingAheadCount = () => (state ? patches.filter((p) => p.seq > state!.seq).length : patches.length);
  const base = () => ({
    pending_patches: pendingAheadCount(),
    ...(state ? { state } : {}),
    snapshot_identity: identity,
  });
  const fail = (code: string, reason: string, extra: Record<string, any> = {}): SnapshotApplyHandoffStatus => ({
    ok: false,
    code,
    reason,
    ...base(),
    ...extra,
  });
  const ok = (reason: string, extra: Record<string, any> = {}): SnapshotApplyHandoffStatus => ({
    ok: true,
    reason,
    ...base(),
    ...extra,
  });
  if (fileSize(snapshotPath) <= 0) {
    if (patches.length > 0) {
      return fail("ERR_DURABLE_ORPHAN_PATCHES", `durable snapshot is missing or empty while ${patches.length} patch file(s) exist`);
    }
    return ok("no durable snapshot");
  }
  state = readValidSnapshotApplyState(statePath) ?? undefined;
  const owner = readOwner(durableDir);
  if (owner && owner.expires_at_ms > Date.now()) {
    return fail("ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF", "SnapshotApply lease is still active; stop the sidecar before switching to native", {
      lease_active: true,
    });
  }
  if (!state) {
    if (patches.length > 0) {
      return fail("ERR_DURABLE_ORPHAN_PATCHES", `durable snapshot has ${patches.length} patch file(s) but no valid state.json`);
    }
    return ok("native database without SnapshotApply state");
  }
  try {
    identity = readSnapshotFileIdentity(snapshotPath);
  } catch (e: any) {
    return fail("ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF", `durable snapshot is not a valid SQLite database: ${e?.message ?? e}`);
  }
  if (hasDurableSnapshotSidecars(snapshotPath)) {
    return fail("ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF", "durable snapshot has SQLite sidecar files (-wal/-shm/-journal)");
  }
  const ahead = patches.filter((p) => p.seq > state!.seq);
  if (ahead.length > 0) {
    return fail(
      "ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF",
      `${ahead.length} pending patch(es) with seq > ${state.seq}; start SnapshotApply to replay them before switching to native`,
    );
  }
  if (!state.snapshot) {
    return fail(
      "ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING",
      `state.json seq ${state.seq} has no snapshot identity; cannot verify durable snapshot consistency`,
    );
  }
  if (!sameSnapshotContentIdentity(state.snapshot, identity)) {
    return fail(
      "ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF",
      "durable snapshot content differs from the identity recorded in state.json; refusing native handoff",
    );
  }
  return ok("clean SnapshotApply handoff state", { lease_active: false });
}

export function assertCleanSnapshotApplyHandoff(options: SnapshotApplyHandoffOptions): SnapshotApplyHandoffStatus {
  const status = inspectSnapshotApplyHandoff(options);
  if (!status.ok) {
    const err = new Error(`unclean SnapshotApply handoff: ${status.reason}`) as any;
    err.code = status.code ?? "ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF";
    err.handoff = status;
    throw err;
  }
  return status;
}

/**
 * Restore the local hot copy from the durable snapshot. When localPath already
 * exists as a regular file, overwrite it in place so its dev/ino stay stable;
 * external identity checks (OpenClaw leases, clean-close proofs, quarantine
 * generations) remain valid across container restarts. Crash safety comes from
 * the durable snapshot: an interrupted in-place restore is redone next open.
 */
export function restoreSnapshotFilePreservingIdentity(
  src: string,
  dest: string,
): { preserved_identity: boolean } {
  fs.mkdirSync(path.dirname(dest), { recursive: true });
  if (path.resolve(src) === path.resolve(dest)) return { preserved_identity: true };

  let before: fs.BigIntStats | undefined;
  try {
    const st = fs.lstatSync(dest, { bigint: true });
    if (st.isFile()) before = st;
  } catch (e: any) {
    if (e?.code !== "ENOENT") throw e;
  }

  if (before) {
    try {
      fs.copyFileSync(src, dest);
      fsyncFile(dest);
      const after = fs.lstatSync(dest, { bigint: true });
      if (after.isFile() && after.dev === before.dev && after.ino === before.ino) {
        return { preserved_identity: true };
      }
      return { preserved_identity: false };
    } catch {
      // Fall through to atomic replacement if in-place overwrite fails.
    }
  }

  unlinkQuiet(dest);
  copyFileAtomic(src, dest);
  return { preserved_identity: false };
}

const LOCAL_ALIGN_SCHEMA = 2;

interface FileStatIdentity {
  dev: string;
  ino: string;
  size: string;
  mtime_ns: string;
  ctime_ns: string;
}

interface LocalAlignMarker {
  schema: number;
  durable: {
    state_updated_at: string;
    seq: number;
    db_size: number;
    page_size: number;
    snapshot: FileStatIdentity;
    snapshot_change_counter: number;
    snapshot_header_sha256: string;
  };
  local: FileStatIdentity;
  local_change_counter: number;
  local_header_sha256: string;
  recorded_at: string;
}

export interface LocalAlignCheck {
  aligned: boolean;
  state?: SnapshotApplyState;
  reason: string;
}

/** Sidecar next to the local hot DB recording that the last close was clean and matched durable state. */
export function localAlignMarkerPath(localPath: string): string {
  return path.join(path.dirname(localPath), `.${path.basename(localPath)}.netvfs-align.json`);
}

function statIdentity(p: string): FileStatIdentity | null {
  try {
    const st = fs.lstatSync(p, { bigint: true });
    if (!st.isFile()) return null;
    return {
      dev: String(st.dev),
      ino: String(st.ino),
      size: String(st.size),
      mtime_ns: String(st.mtimeNs),
      ctime_ns: String(st.ctimeNs),
    };
  } catch {
    return null;
  }
}

function sameStatIdentity(a: FileStatIdentity | null, b: FileStatIdentity | null): boolean {
  return (
    !!a &&
    !!b &&
    a.dev === b.dev &&
    a.ino === b.ino &&
    a.size === b.size &&
    a.mtime_ns === b.mtime_ns &&
    a.ctime_ns === b.ctime_ns
  );
}

/**
 * Record the clean-close alignment marker. The marker is consumed by the next
 * open, so a crash before clean close always falls back to restoring the
 * durable snapshot. Returns false when the local DB still has a non-empty WAL
 * or journal, or when durable state is missing/ahead with pending patches.
 */
export function writeLocalAlignMarker(
  localPath: string,
  snapshotPath: string,
  statePath: string,
  patchesDir: string,
  expectedState?: Pick<SnapshotApplyState, "seq" | "db_size" | "page_size" | "updated_at">,
): boolean {
  try {
    const state = readJsonFile<SnapshotApplyState>(statePath);
    if (!state || !Number.isFinite(state.seq)) return false;
    if (
      expectedState &&
      (state.seq !== expectedState.seq ||
        state.db_size !== expectedState.db_size ||
        state.page_size !== expectedState.page_size ||
        String(state.updated_at ?? "") !== String(expectedState.updated_at ?? ""))
    ) {
      return false;
    }
    if (listPatchFiles(patchesDir).some((p) => p.seq > state.seq)) return false;
    if (fileSize(`${localPath}-wal`) > 0 || fileSize(`${localPath}-journal`) > 0) return false;
    const local = statIdentity(localPath);
    const snapshot = statIdentity(snapshotPath);
    if (!local || !snapshot) return false;
    const header = readSqliteHeaderInfo(snapshotPath);
    const localHeader = readSqliteHeaderInfo(localPath);
    if (
      state.snapshot &&
      (state.snapshot.size !== Number(snapshot.size) ||
        state.snapshot.change_counter !== header.change_counter ||
        state.snapshot.header_sha256 !== header.header_sha256)
    ) {
      return false;
    }
    const marker: LocalAlignMarker = {
      schema: LOCAL_ALIGN_SCHEMA,
      durable: {
        state_updated_at: String(state.updated_at ?? ""),
        seq: state.seq,
        db_size: state.db_size,
        page_size: state.page_size,
        snapshot,
        snapshot_change_counter: header.change_counter,
        snapshot_header_sha256: header.header_sha256,
      },
      local,
      local_change_counter: localHeader.change_counter,
      local_header_sha256: localHeader.header_sha256,
      recorded_at: new Date().toISOString(),
    };
    fs.writeFileSync(localAlignMarkerPath(localPath), JSON.stringify(marker, null, 2) + "\n");
    return true;
  } catch {
    return false;
  }
}

/** Validate that localPath is byte-identical (by stat identity) to its last clean close and durable state is unchanged. */
export function inspectLocalAlignMarker(
  localPath: string,
  snapshotPath: string,
  statePath: string,
  patchesDir: string,
): LocalAlignCheck {
  let marker: LocalAlignMarker;
  try {
    marker = JSON.parse(fs.readFileSync(localAlignMarkerPath(localPath), "utf8"));
  } catch (e: any) {
    return { aligned: false, reason: e?.code === "ENOENT" ? "no clean-close marker" : "unreadable marker" };
  }
  if (!marker || marker.schema !== LOCAL_ALIGN_SCHEMA || !marker.durable || !marker.local) {
    return { aligned: false, reason: "marker schema mismatch" };
  }
  let state: SnapshotApplyState;
  try {
    state = readJsonFile<SnapshotApplyState>(statePath);
  } catch {
    return { aligned: false, reason: "durable state unreadable" };
  }
  if (!state || !state.snapshot) {
    return { aligned: false, reason: "durable state identity missing" };
  }
  if (
    marker.durable.seq !== state.seq ||
    marker.durable.db_size !== state.db_size ||
    marker.durable.page_size !== state.page_size ||
    marker.durable.state_updated_at !== String(state.updated_at ?? "") ||
    marker.durable.snapshot_change_counter !== state.snapshot.change_counter ||
    marker.durable.snapshot_header_sha256 !== state.snapshot.header_sha256 ||
    marker.durable.snapshot.size !== String(state.snapshot.size)
  ) {
    return { aligned: false, reason: "durable state changed" };
  }
  if (listPatchFiles(patchesDir).some((p) => p.seq > state.seq)) {
    return { aligned: false, reason: "pending durable patches" };
  }
  if (hasDurableSnapshotSidecars(snapshotPath)) {
    return { aligned: false, reason: "durable snapshot sidecar files present" };
  }
  if (!sameStatIdentity(statIdentity(localPath), marker.local)) {
    return { aligned: false, reason: "local DB changed" };
  }
  let localHeader: SqliteHeaderInfo;
  try {
    localHeader = readSqliteHeaderInfo(localPath);
  } catch {
    return { aligned: false, reason: "local DB unreadable" };
  }
  if (
    localHeader.change_counter !== marker.local_change_counter ||
    localHeader.header_sha256 !== marker.local_header_sha256
  ) {
    return { aligned: false, reason: "local DB content changed" };
  }
  if (!sameStatIdentity(statIdentity(snapshotPath), marker.durable.snapshot)) {
    return { aligned: false, reason: "durable snapshot changed" };
  }
  let header: SqliteHeaderInfo;
  try {
    header = readSqliteHeaderInfo(snapshotPath);
  } catch {
    return { aligned: false, reason: "durable snapshot unreadable" };
  }
  if (
    header.change_counter !== marker.durable.snapshot_change_counter ||
    header.header_sha256 !== marker.durable.snapshot_header_sha256
  ) {
    return { aligned: false, reason: "durable snapshot content changed" };
  }
  if (fileSize(`${localPath}-wal`) > 0 || fileSize(`${localPath}-journal`) > 0) {
    return { aligned: false, reason: "local wal/journal pending" };
  }
  return { aligned: true, state, reason: "local DB aligned with durable state" };
}

function estimatePatchBytes(pageCount: number, pageSize: number): number {
  if (pageCount === 0) return 0;
  return PATCH_HEADER_BYTES + pageCount * (4 + pageSize) + CRC_BYTES;
}

export class SnapshotApplyDatabase {
  readonly localPath: string;
  readonly durableDir: string;
  readonly snapshotPath: string;
  readonly patchesDir: string;
  readonly statePath: string;
  readonly walPath: string;
  readonly mode: SnapshotApplyMode;
  readonly fastLocalPath: boolean;

  db!: GroupCommitDatabase;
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
  lastCheckpoint: any = null;
  lastGroupStats: GroupCommitStats | null = null;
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

  private opts: SnapshotApplyOptions;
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
  private stagedPages = new Map<number, Buffer>();
  private stagedCommits = 0;
  private stagedDbSize = 0;
  private stagedFirstCaptureAt = 0;
  private pendingCaptureMs = 0;
  private initialResyncDone = false;
  private resyncPending = false;
  private queryPlans = new Map<string, { uses_index: number; explain_plan: string } | null>();
  private startedAt = performance.now();

  constructor(opts: SnapshotApplyOptions) {
    if (!opts || !opts.localPath) throw new Error("SnapshotApplyDatabase requires localPath");
    if (!opts.durableDir) throw new Error("SnapshotApplyDatabase requires durableDir");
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
    this.metrics = createSqliteMetrics(opts.metrics);
    this.watchdog = new SyncWatchdog({
      maxStalenessMs: opts.syncStallTimeoutMs,
      onSyncError: opts.onSyncError,
      disabled: this.mode === "direct",
    });
  }

  static async open(opts: SnapshotApplyOptions): Promise<SnapshotApplyDatabase> {
    const db = new SnapshotApplyDatabase(opts);
    await db.init();
    return db;
  }

  async init(): Promise<void> {
    if (this.mode === "direct") {
      await this.initDirect();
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
        this.openLocalDb();
        this.pageSize = this.state.page_size || 4096;
        this.coldPhase(phases, "db_open", tOpen, {
          bottleneck: "local_io",
          note: "open local WAL hot DB",
        });
        if (this.opts.verifyRestore !== false && !this.restoreInfo.restore_skipped) {
          const tCheck = performance.now();
          const row = this.db.driver.prepare("PRAGMA quick_check").get() as any;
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
        // Bootstrap from an existing local DB or a fresh empty DB.
        unlinkQuiet(localAlignMarkerPath(this.localPath));
        const hadLocal = fileSize(this.localPath) > 0;
        const tOpen = performance.now();
        this.openLocalDb();
        this.coldPhase(phases, "local_open", tOpen, {
          bottleneck: "local_io",
          note: hadLocal ? "open existing local DB for bootstrap" : "create empty local DB",
        });
        const pageRow = this.db.driver.prepare("PRAGMA page_size").get() as any;
        this.pageSize = Number(pageRow?.page_size ?? Object.values(pageRow ?? {})[0] ?? 4096);
        const tCkpt = performance.now();
        await this.db.checkpoint("TRUNCATE");
        this.coldPhase(phases, "local_checkpoint", tCkpt, {
          bottleneck: "local_fsync",
          note: "PRAGMA wal_checkpoint(TRUNCATE) before bootstrap",
        });
        await this.db.close();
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
        this.openLocalDb();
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
        writePolicySnapshot(this.durableDir, this.policy, "snapshot-apply init");
      } catch {
        // policy snapshot is advisory
      }
      this.walState = emptyWalState();
      this.updateLocalUsage();
      if (!this.startPublisherWorker()) {
        if (this.opts.autoStart !== false) {
          const interval = Math.max(5, this.opts.tickIntervalMs ?? 20);
          this.timer = setInterval(() => {
            this.tick().catch((e: any) => {
              this.lastError = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
            });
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
        if (this.db && !this.closed) await this.db.close().catch(() => undefined);
      } catch {
        // ignore
      }
      try {
        const leaseSafe = this.stopLeaseHeartbeat();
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

  private dbName(): string {
    return path.basename(this.mode === "direct" ? this.snapshotPath : this.localPath);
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

  private async initDirect(): Promise<void> {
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
      this.openDirectDb();
      const pageRow = this.db.driver.prepare("PRAGMA page_size").get() as any;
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
        if (this.db && !this.closed) await this.db.close().catch(() => undefined);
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

  private openDirectDb(): void {
    const pragmas: GroupPragmas = {
      journalMode: "WAL",
      synchronous: "NORMAL",
      busyTimeoutMs: this.opts.busyTimeoutMs ?? 30000,
      tempStore: "MEMORY",
      cacheSizeKiB: this.opts.cacheSizeKiB ?? 16384,
      foreignKeys: this.opts.foreignKeys,
    };
    this.db = new GroupCommitDatabase(this.snapshotPath, {
      windowMs: 0,
      maxBatch: 1,
      pragmas,
      driverOptions: this.opts.driverOptions,
    });
  }

  private openLocalDb(): void {
    const pragmas: GroupPragmas = {
      journalMode: "WAL",
      synchronous: "NORMAL",
      busyTimeoutMs: this.opts.busyTimeoutMs ?? 30000,
      tempStore: "MEMORY",
      cacheSizeKiB: this.opts.cacheSizeKiB ?? 16384,
      foreignKeys: this.opts.foreignKeys,
      extra: ["PRAGMA wal_autocheckpoint = 0;"],
    };
    this.db = new GroupCommitDatabase(this.localPath, {
      windowMs: Math.max(0, this.policy.group_commit_window_ms),
      maxBatch: Math.max(1, Math.floor(this.policy.group_commit_max_batch)),
      pragmas,
      driverOptions: this.opts.driverOptions,
    });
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

  async write<T>(fn: (tx: any) => T, meta?: SnapshotApplyOpMeta): Promise<T> {
    await this.ensureCapacityForWrite();
    const t0 = performance.now();
    try {
      const res = await this.db.write(fn);
      if (this.mode !== "direct") this.noteCommittedWrite();
      const duration = this.runtimeOps || this.metrics ? performance.now() - t0 : 0;
      const opName = meta?.op_name ?? "write";
      if (this.metrics) {
        const category: SqliteMetricCategory = opName === "commit" ? "commit" : "write";
        this.metrics.record(category, opName, duration, {
          ok: true,
          rows: Number((res as any)?.changes ?? 0),
          sql: meta?.sql_text,
        });
      }
      if (this.runtimeOps) {
        const opId = this.runtimeOps.recordOp({
          phase: meta?.phase ?? "steady",
          op_group: meta?.op_group ?? "turn_write",
          op_name: opName,
          duration_ms: duration,
          sql_text: meta?.sql_text ?? null,
          rows_returned: Number((res as any)?.changes ?? 0),
          status: "ok",
        });
        this.runtimeOps.recordSpan(opId, {
          span_kind: "group_commit",
          source: "local_file",
          duration_ms: duration,
          bottleneck: "local_fsync",
          note: "write committed via GroupCommitDatabase WAL+NORMAL",
        });
      }
      return res;
    } catch (e: any) {
      const error = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
      const opName = meta?.op_name ?? "write";
      if (this.metrics) {
        const category: SqliteMetricCategory = opName === "commit" ? "commit" : "write";
        this.metrics.record(category, opName, performance.now() - t0, { ok: false, error, sql: meta?.sql_text });
      }
      if (this.runtimeOps) {
        this.runtimeOps.recordOp({
          phase: meta?.phase ?? "steady",
          op_group: meta?.op_group ?? "turn_write",
          op_name: opName,
          duration_ms: performance.now() - t0,
          sql_text: meta?.sql_text ?? null,
          status: "error",
          error,
        });
      }
      throw e;
    }
  }

  async read<T>(fn: (tx: any) => T, meta?: SnapshotApplyOpMeta): Promise<T> {
    if (this.closed || this.closing) throw new Error("SnapshotApplyDatabase is closed");
    const t0 = performance.now();
    try {
      const res = await this.db.read(fn);
      const duration = this.runtimeOps || this.metrics ? performance.now() - t0 : 0;
      const rowsReturned = Array.isArray(res) ? res.length : res === null || res === undefined ? 0 : 1;
      const opName = meta?.op_name ?? "read";
      if (this.metrics) {
        this.metrics.record("query", opName, duration, {
          ok: true,
          rows: rowsReturned,
          sql: meta?.sql_text,
        });
      }
      if (this.runtimeOps) {
        const opId = this.runtimeOps.recordOp({
          phase: meta?.phase ?? "steady",
          op_group: meta?.op_group ?? "history_read",
          op_name: opName,
          duration_ms: duration,
          sql_text: meta?.sql_text ?? null,
          rows_returned: rowsReturned,
          status: "ok",
        });
        let bottleneck: RuntimeBottleneck = "local_io";
        let planNote: string | null = null;
        if (meta?.sql_text) {
          const plan = this.queryPlanFor(meta.sql_text);
          if (plan) {
            planNote = plan.explain_plan;
            const upper = plan.explain_plan.toUpperCase();
            if (plan.uses_index === 0) bottleneck = "sql_scan";
            else if (upper.includes("TEMP B-TREE")) bottleneck = "temp_sort";
            else if (plan.uses_index === 1) bottleneck = "sql_table_lookup";
            else bottleneck = "sql_index_lookup";
            this.runtimeOps.recordQueryPlanResult(meta.sql_text, plan, rowsReturned, duration);
          }
        }
        this.runtimeOps.recordSpan(opId, {
          span_kind: bottleneck === "sql_scan" || bottleneck === "temp_sort" ? "sql_scan" : "sql_exec",
          source: "local_file",
          duration_ms: duration,
          bottleneck,
          note: planNote,
        });
      }
      return res;
    } catch (e: any) {
      const error = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
      const opName = meta?.op_name ?? "read";
      if (this.metrics) {
        this.metrics.record("query", opName, performance.now() - t0, {
          ok: false,
          error,
          sql: meta?.sql_text,
        });
      }
      if (this.runtimeOps) {
        this.runtimeOps.recordOp({
          phase: meta?.phase ?? "steady",
          op_group: meta?.op_group ?? "history_read",
          op_name: opName,
          duration_ms: performance.now() - t0,
          sql_text: meta?.sql_text ?? null,
          status: "error",
          error,
        });
      }
      throw e;
    }
  }

  private queryPlanFor(sql: string): { uses_index: number; explain_plan: string } | null {
    if (this.queryPlans.has(sql)) return this.queryPlans.get(sql) ?? null;
    let classified: { uses_index: number; explain_plan: string } | null = null;
    try {
      const stmt = this.db.driver.prepare(`EXPLAIN QUERY PLAN ${sql}`);
      const placeholderCount = (sql.match(/\?/g) || []).length;
      const rows = placeholderCount > 0 ? stmt.all(...Array(placeholderCount).fill(null)) : stmt.all();
      classified = classifyQueryPlan(rows);
    } catch {
      classified = null;
    }
    this.queryPlans.set(sql, classified);
    return classified;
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

  private async ensureCapacityForWrite(): Promise<void> {
    if (this.closed || this.closing) throw new Error("SnapshotApplyDatabase is closed");
    this.assertWriteAllowed();
    if (this.publisher) {
      if (this.workerNeedCheckpoint && !this.db.driver.isTransaction) {
        await this.checkpointLocal();
        this.syncWorkerState();
      }
      if (this.backpressured) await this.drainLocalPressure();
      return;
    }
    if (this.backpressured) await this.drainLocalPressure();
  }

  private noteCommittedWrite(): void {
    this.watchdog.notePending();
    this.lastCommittedGen++;
    this.publisher?.writeGen(this.lastCommittedGen);
  }

  private assertLeaseForWrite(): void {
    if (this.mode === "direct") return;
    if (this.fenced) {
      const err: any = new Error("writer is fenced");
      err.code = "ERR_FENCED";
      err.reason = "fenced";
      throw err;
    }
    if (this.heartbeat?.lost()) {
      const reason = this.heartbeat.lostReason();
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

  private captureUntilStopped(forceFlush: boolean): number {
    let flushed = 0;
    for (let i = 0; i < 4096; i++) {
      const progressed = this.captureOnce();
      const stagedBytes = this.stagedEstimatedBytes();
      if (
        this.stagedPages.size >= Math.max(1, Math.floor(this.policy.max_delta_pages)) ||
        stagedBytes >= Math.max(this.pageSize, Math.floor(this.policy.max_delta_bytes))
      ) {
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

  private updateLocalUsage(): void {
    if (this.mode === "direct") {
      const dbBytes = fileSize(this.snapshotPath);
      if (this.state) this.state = { ...this.state, db_size: dbBytes };
      const walBytes = fileSize(this.walPath);
      this.usage = {
        hotBytes: 0,
        walBytes,
        stagedBytes: 0,
        usedBytes: walBytes,
        limitBytes: 0,
        pressure: 0,
        dbLogicalBytes: dbBytes,
      };
      this.backpressured = false;
      return;
    }
    if (this.publisher) {
      this.syncWorkerState();
      return;
    }
    const hotBytes = fileAllocatedBytes(this.localPath);
    const walBytes = fileSize(this.walPath);
    const stagedBytes = this.stagedEstimatedBytes();
    const usedBytes = hotBytes + walBytes + stagedBytes;
    const limitBytes = Math.max(0, Math.floor(this.policy.local_storage_limit_bytes));
    const pressure = limitBytes > 0 ? usedBytes / limitBytes : 0;
    this.usage = {
      hotBytes,
      walBytes,
      stagedBytes,
      usedBytes,
      limitBytes,
      pressure,
      dbLogicalBytes: this.state?.db_size ?? 0,
    };
    if (pressure >= 0.95) this.backpressured = true;
    else if (pressure <= this.policy.local_low_water_ratio) this.backpressured = false;
  }

  private async checkpointLocal(): Promise<void> {
    if (this.db.driver.isTransaction) return;
    const t0 = performance.now();
    const pub = this.publisher;
    let paused = false;
    if (pub) {
      if (!this.fenced) await this.flush();
      pub.pause();
      paused = true;
    } else {
      // Drain every committed WAL frame before truncating the WAL.
      await this.db.flush();
      this.renewLeaseIfNeeded();
      this.captureUntilStopped(true);
      this.updateLocalUsage();
    }
    let checkpointError: any = null;
    try {
      this.lastCheckpoint = await this.db.checkpoint("TRUNCATE");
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
    if (pub) this.syncWorkerState();
    else this.updateLocalUsage();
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

  private async handleLocalPressure(): Promise<void> {
    this.updateLocalUsage();
    const high = this.policy.local_high_water_ratio;
    if (
      this.usage.limitBytes > 0 &&
      this.usage.pressure >= high &&
      (this.usage.walBytes > 0 || this.usage.pressure >= 0.8)
    ) {
      await this.checkpointLocal();
    }
  }

  private async drainLocalPressure(): Promise<void> {
    await this.flush();
    await this.handleLocalPressure();
    if (this.usage.pressure >= 0.95) {
      const err = new Error(
        `local storage budget exhausted (used=${this.usage.usedBytes} limit=${this.usage.limitBytes}, mode=snapshot-apply)`,
      );
      (err as any).code = "ERR_LOCAL_STORAGE_LIMIT";
      throw err;
    }
    this.backpressured = false;
  }

  async tick(): Promise<void> {
    if (this.mode === "direct") return;
    if (this.publisher) return;
    if (this.closed || this.closing || this.tickBusy) return;
    this.tickBusy = true;
    try {
      if (this.fenced) {
        this.watchdog.check();
        return;
      }
      this.renewLeaseIfNeeded();
      // Capture committed frames; flush at thresholds, elapsed window, or high pressure.
      let drained = false;
      for (let i = 0; i < 16; i++) {
        const progressed = this.captureOnce();
        const stagedBytes = this.stagedEstimatedBytes();
        const elapsed = this.stagedFirstCaptureAt ? Date.now() - this.stagedFirstCaptureAt : 0;
        const pressure =
          this.policy.local_storage_limit_bytes > 0
            ? this.localUsageNow().usedBytes / this.policy.local_storage_limit_bytes
            : 0;
        if (
          this.hasStaged() &&
          (this.stagedPages.size >= Math.max(1, Math.floor(this.policy.max_delta_pages)) ||
            stagedBytes >= Math.max(this.pageSize, Math.floor(this.policy.max_delta_bytes)) ||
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
      if (this.usage.pressure >= this.policy.local_high_water_ratio) await this.handleLocalPressure();
      if (this.backpressured) await this.drainLocalPressure();
      if (drained && !this.hasStaged() && !this.resyncPending) this.watchdog.noteSuccess();
      else if (this.hasStaged() || this.resyncPending) this.watchdog.notePending();
      this.watchdog.check();
    } catch (e: any) {
      this.lastError = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
      this.watchdog.noteFailure(e);
      if (e?.code === "ERR_FENCED") this.fenced = true;
    } finally {
      this.tickBusy = false;
    }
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

  /** Force capture + apply of all committed WAL frames. */
  async flush(): Promise<void> {
    if (this.closed) return;
    if (this.mode === "direct") {
      await this.db.flush();
      if (!this.db.driver.isTransaction) await this.db.checkpoint("TRUNCATE");
      this.updateLocalUsage();
      return;
    }
    if (this.publisher) {
      try {
        await this.db.flush();
        this.renewLeaseIfNeeded();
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
      await this.db.flush();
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

  /** Apply a policy override at runtime (for external controllers/tests). */
  updatePolicy(next: Partial<PolicyConfig>): void {
    this.policy = { ...this.policy, ...next };
    if (this.mode === "direct") return;
    this.db.updateBatching({
      windowMs: Math.max(0, this.policy.group_commit_window_ms),
      maxBatch: Math.max(1, Math.floor(this.policy.group_commit_max_batch)),
    });
    if (this.publisher) this.publisher.updatePolicy(this.policy);
    this.updateLocalUsage();
  }

  stats(): any {
    if (this.publisher) this.syncWorkerState();
    const group = this.db.stats();
    this.lastGroupStats = group;
    return {
      strategy: this.mode === "direct" ? "snapshot-direct" : "snapshot-apply",
      mode: this.mode,
      fastLocalPath: this.fastLocalPath,
      counters: { ...this.statsCounter },
      groupCommit: group,
      policy: this.policy,
      usage: this.usage,
      state: this.state,
      restoreInfo: this.restoreInfo,
      lastCheckpoint: this.lastCheckpoint,
      lastError: this.lastError,
      backpressured: this.backpressured,
      fenced: this.fenced,
      sync: this.watchdog.status(),
      uptime_ms: performance.now() - this.startedAt,
    };
  }

  getState(): SnapshotApplyState {
    if (this.publisher) this.syncWorkerState();
    if (this.mode === "direct") {
      const dbBytes = fileSize(this.snapshotPath);
      if (this.state) this.state = { ...this.state, db_size: dbBytes };
    }
    return { ...this.state };
  }

  /** Aggregate recorded runtime ops with bottleneck attribution. */
  runtimeOpsSummary(exportFile?: string | null): RuntimeOpsSummary {
    if (this.publisher) this.syncWorkerState();
    if (!this.runtimeOps) throw new Error("runtime ops recording is disabled");
    return this.runtimeOps.exportSummary(exportFile);
  }

  /** Dominant bottleneck breakdown for one op name (optionally per phase). */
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

  async close(): Promise<void> {
    if (this.closed) return;
    if (this.closing) return;
    this.closing = true;
    const tClose = performance.now();
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    let cleanClose = false;
    try {
      if (!this.fenced) await this.flush();
      cleanClose = !this.fenced;
    } finally {
      try {
        this.stopPublisherWorker();
      } catch {
        // ignore publisher stop failure during close
      }
      try {
        if (this.db) await this.db.close();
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

export async function openSnapshotApplyDatabase(
  opts: SnapshotApplyOptions,
): Promise<SnapshotApplyDatabase> {
  return SnapshotApplyDatabase.open(opts);
}

