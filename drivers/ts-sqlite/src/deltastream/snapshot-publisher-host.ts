/**
 * Host-side controller for the SnapshotApply publisher worker.
 *
 * Shared by SnapshotApplyDatabase (async) and SnapshotApplySyncDatabase
 * (sync). It owns the SharedArrayBuffer control block, worker lifecycle,
 * command/ACK protocol, state/usage/counter synchronization and telemetry
 * draining, so both facades can keep WAL capture + patch publication off the
 * main event loop with the same fencing and progress semantics.
 */
import path from "node:path";
import { fileURLToPath } from "node:url";
import { MessageChannel, Worker, receiveMessageOnPort } from "node:worker_threads";
import type { MessagePort } from "node:worker_threads";

import { formatSyncError } from "./sync-watchdog.ts";
import type { SnapshotApplyState, SnapshotApplyUsage } from "./snapshot-apply.ts";
import {
  SP_ACK_ID,
  SP_ACK_STATUS,
  SP_BACKPRESSURED,
  SP_CMD,
  SP_CMD_FLUSH,
  SP_CMD_ID,
  SP_CMD_PAUSE,
  SP_CMD_RESUME,
  SP_CMD_STOP,
  SP_CNT_CAPTURED_COMMITS,
  SP_CNT_CHAIN_RESETS,
  SP_CNT_METADATA_BYTES,
  SP_CNT_PAGES_APPLIED,
  SP_CNT_PATCHES_WRITTEN,
  SP_CNT_PATCH_JOURNAL_BYTES,
  SP_CNT_PRUNED_PATCHES,
  SP_CNT_RESYNC_PAGES,
  SP_CNT_RESYNCS,
  SP_CNT_SNAPSHOT_APPLY_BYTES,
  SP_CNT_WAL_FRAMES,
  SP_CTRL_WORDS,
  SP_ERROR_SEQ,
  SP_FENCED,
  SP_LAST_PUBLISH_AT_MS,
  SP_LAST_SYNC_OK_AT_MS,
  SP_NEED_CHECKPOINT,
  SP_NUM_WORDS,
  SP_POLICY_FLUSH_INTERVAL_MS,
  SP_POLICY_HIGH_PPM,
  SP_POLICY_LOCAL_LIMIT,
  SP_POLICY_LOW_PPM,
  SP_POLICY_MAX_BYTES,
  SP_POLICY_MAX_PAGES,
  SP_STATE_DB_SIZE,
  SP_STATE_PAGE_SIZE,
  SP_STATE_SEQ,
  SP_SYNCED_GEN,
  SP_TEXT_BYTES,
  SP_USAGE_HOT_BYTES,
  SP_USAGE_STAGED_BYTES,
  SP_USAGE_USED_BYTES,
  SP_USAGE_WAL_BYTES,
  SP_WORKER_DONE,
  SP_WRITE_GEN,
  type WorkerErrorPayload,
  type WorkerPatchTelemetry,
} from "./snapshot-publisher-shared.ts";
import type { Lease, PolicyConfig } from "./types.ts";

export interface PublisherCounterSnapshot {
  chainResets: number;
  capturedCommits: number;
  walFramesCaptured: number;
  patchesWritten: number;
  patchJournalBytes: number;
  pagesApplied: number;
  snapshotApplyBytes: number;
  metadataBytes: number;
  prunedPatches: number;
  resyncs: number;
  resyncedPages: number;
}

export interface PublisherHostOptions {
  durableDir: string;
  localPath: string;
  walPath: string;
  snapshotPath: string;
  patchesDir: string;
  statePath: string;
  pageSize: number;
  lease: Lease;
  state: SnapshotApplyState;
  autoStart: boolean;
  tickIntervalMs: number;
  policy: PolicyConfig;
  usage: SnapshotApplyUsage;
  telemetry: boolean;
  onTelemetry?: (ev: WorkerPatchTelemetry) => void;
  onWorkerError?: (err: Error) => void;
}

export interface PublisherSyncResult {
  state: SnapshotApplyState | null;
  usage: SnapshotApplyUsage | null;
  backpressured: boolean;
  needCheckpoint: boolean;
  fenced: boolean;
  error: Error | null;
  counterDeltas: Partial<PublisherCounterSnapshot>;
  syncedGen: number;
  lastSyncOkMs: number;
}

/** Write-path probe: ctrl flags and sync progress without BigInt/object churn. */
export interface PublisherGateResult {
  error: Error | null;
  fenced: boolean;
  backpressured: boolean;
  needCheckpoint: boolean;
  syncedGen: number;
  lastSyncOkMs: number;
}

export interface PublisherStopResult {
  stopped: boolean;
  sync: PublisherSyncResult | null;
}

const COUNTER_SLOTS: Array<[number, keyof PublisherCounterSnapshot]> = [
  [SP_CNT_CHAIN_RESETS, "chainResets"],
  [SP_CNT_CAPTURED_COMMITS, "capturedCommits"],
  [SP_CNT_WAL_FRAMES, "walFramesCaptured"],
  [SP_CNT_PATCHES_WRITTEN, "patchesWritten"],
  [SP_CNT_PATCH_JOURNAL_BYTES, "patchJournalBytes"],
  [SP_CNT_PAGES_APPLIED, "pagesApplied"],
  [SP_CNT_SNAPSHOT_APPLY_BYTES, "snapshotApplyBytes"],
  [SP_CNT_METADATA_BYTES, "metadataBytes"],
  [SP_CNT_PRUNED_PATCHES, "prunedPatches"],
  [SP_CNT_RESYNCS, "resyncs"],
  [SP_CNT_RESYNC_PAGES, "resyncedPages"],
];

export const PUBLISHER_COUNTER_KEYS: Array<keyof PublisherCounterSnapshot> = COUNTER_SLOTS.map(
  ([, key]) => key,
);

const EMPTY_COUNTER_DELTAS: Partial<PublisherCounterSnapshot> = Object.freeze({});

/** Read a BigInt64 shared slot as a Number through 32-bit atomics (little-endian). */
function readSharedNumber(words: Int32Array, slot: number): number {
  const i = slot * 2;
  let hi = Atomics.load(words, i + 1) >>> 0;
  let lo = Atomics.load(words, i) >>> 0;
  const hi2 = Atomics.load(words, i + 1) >>> 0;
  if (hi2 !== hi) {
    hi = hi2;
    lo = Atomics.load(words, i) >>> 0;
  }
  return hi * 0x100000000 + lo;
}

export class PublisherWorkerHost {
  private worker: Worker | null = null;
  private ctrl: Int32Array | null = null;
  private nums: BigInt64Array | null = null;
  private nums32: Int32Array | null = null;
  private textInt: Int32Array | null = null;
  private textBytes: Uint8Array | null = null;
  private port: MessagePort | null = null;
  private exited = false;
  private cmdSeq = 0;
  private lastErrorSeq = 0;
  private pageSize: number;
  private policy: PolicyConfig;
  private cachedUsage: SnapshotApplyUsage | null = null;
  private readonly gateResult: PublisherGateResult = {
    error: null,
    fenced: false,
    backpressured: false,
    needCheckpoint: false,
    syncedGen: 0,
    lastSyncOkMs: 0,
  };
  private readonly opts: PublisherHostOptions;
  private readonly counterSnapshot: PublisherCounterSnapshot = {
    chainResets: 0,
    capturedCommits: 0,
    walFramesCaptured: 0,
    patchesWritten: 0,
    patchJournalBytes: 0,
    pagesApplied: 0,
    snapshotApplyBytes: 0,
    metadataBytes: 0,
    prunedPatches: 0,
    resyncs: 0,
    resyncedPages: 0,
  };

  constructor(opts: PublisherHostOptions) {
    this.opts = opts;
    this.pageSize = opts.pageSize;
    this.policy = { ...opts.policy };
  }

  get running(): boolean {
    return !!this.ctrl && !!this.worker;
  }

  needCheckpoint(): boolean {
    return !!this.ctrl && Atomics.load(this.ctrl, SP_NEED_CHECKPOINT) === 1;
  }

  /**
   * Cheap write-path probe: error/fencing/backpressure/checkpoint flags plus
   * sync progress. Reuses one result object and 32-bit atomic loads, so a
   * write does not allocate BigInts or usage/delta objects.
   */
  gate(): PublisherGateResult {
    const out = this.gateResult;
    const ctrl = this.ctrl;
    if (!ctrl) {
      out.error = null;
      out.fenced = false;
      out.backpressured = false;
      out.needCheckpoint = false;
      out.syncedGen = 0;
      out.lastSyncOkMs = 0;
      return out;
    }
    out.error = this.takeError(false);
    out.fenced = Atomics.load(ctrl, SP_FENCED) === 1;
    out.backpressured = Atomics.load(ctrl, SP_BACKPRESSURED) === 1;
    out.needCheckpoint = Atomics.load(ctrl, SP_NEED_CHECKPOINT) === 1;
    const n32 = this.nums32;
    const nums = this.nums;
    if (n32) {
      out.syncedGen = readSharedNumber(n32, SP_SYNCED_GEN);
      out.lastSyncOkMs = readSharedNumber(n32, SP_LAST_SYNC_OK_AT_MS);
    } else if (nums) {
      out.syncedGen = Number(Atomics.load(nums, SP_SYNCED_GEN));
      out.lastSyncOkMs = Number(Atomics.load(nums, SP_LAST_SYNC_OK_AT_MS));
    } else {
      out.syncedGen = 0;
      out.lastSyncOkMs = 0;
    }
    return out;
  }

  start(): boolean {
    if (this.worker) return true;
    try {
      const here = fileURLToPath(import.meta.url);
      const ext = path.extname(here) || ".js";
      const workerUrl = new URL(`./snapshot-publisher-worker${ext}`, import.meta.url);
      const ctrlBuf = new SharedArrayBuffer(SP_CTRL_WORDS * Int32Array.BYTES_PER_ELEMENT);
      const numsBuf = new SharedArrayBuffer(SP_NUM_WORDS * BigInt64Array.BYTES_PER_ELEMENT);
      const textBuf = new SharedArrayBuffer(SP_TEXT_BYTES);
      const ctrl = new Int32Array(ctrlBuf);
      const nums = new BigInt64Array(numsBuf);
      const nums32 = new Int32Array(numsBuf);
      const textInt = new Int32Array(textBuf);
      const textBytes = new Uint8Array(textBuf);
      const state = this.opts.state;
      Atomics.store(nums, SP_STATE_SEQ, BigInt(state.seq));
      Atomics.store(nums, SP_STATE_DB_SIZE, BigInt(state.db_size));
      Atomics.store(nums, SP_STATE_PAGE_SIZE, BigInt(state.page_size || this.pageSize));
      Atomics.store(nums, SP_LAST_PUBLISH_AT_MS, BigInt(Date.parse(state.updated_at) || Date.now()));
      this.writePolicyShared(nums);
      this.writeUsageShared(nums, this.opts.usage);
      let telemetryPort: MessagePort | null = null;
      let workerTelemetryPort: MessagePort | null = null;
      if (this.opts.telemetry) {
        const channel = new MessageChannel();
        telemetryPort = channel.port1;
        workerTelemetryPort = channel.port2;
        (telemetryPort as any).unref?.();
      }
      const worker = new Worker(workerUrl, {
        workerData: {
          durableDir: this.opts.durableDir,
          localPath: this.opts.localPath,
          walPath: this.opts.walPath,
          snapshotPath: this.opts.snapshotPath,
          patchesDir: this.opts.patchesDir,
          statePath: this.opts.statePath,
          pageSize: this.pageSize,
          lease: { ...this.opts.lease },
          state: { ...state },
          autoStart: this.opts.autoStart,
          tickIntervalMs: Math.max(5, this.opts.tickIntervalMs),
          ctrl: ctrlBuf,
          nums: numsBuf,
          text: textBuf,
          telemetryPort: workerTelemetryPort,
        },
        transferList: workerTelemetryPort ? [workerTelemetryPort] : [],
      });
      (worker as any).unref?.();
      worker.on("exit", () => {
        this.exited = true;
        Atomics.store(ctrl, SP_WORKER_DONE, 1);
        Atomics.notify(ctrl, SP_WORKER_DONE);
      });
      worker.on("error", (err: any) => {
        this.exited = true;
        try {
          this.opts.onWorkerError?.(err);
        } catch {
          // ignore callback errors
        }
      });
      this.worker = worker;
      this.ctrl = ctrl;
      this.nums = nums;
      this.nums32 = nums32;
      this.textInt = textInt;
      this.textBytes = textBytes;
      this.port = telemetryPort;
      this.exited = false;
      this.cmdSeq = 0;
      this.lastErrorSeq = 0;
      return true;
    } catch (e: any) {
      this.stop(null);
      this.opts.onWorkerError?.(e);
      return false;
    }
  }

  writeGen(gen: number): void {
    if (this.nums) Atomics.store(this.nums, SP_WRITE_GEN, BigInt(gen));
  }

  updatePolicy(policy: PolicyConfig): void {
    this.policy = { ...policy };
    if (this.nums) this.writePolicyShared(this.nums);
  }

  private writePolicyShared(nums: BigInt64Array): void {
    const p = this.policy;
    Atomics.store(nums, SP_POLICY_MAX_PAGES, BigInt(Math.max(1, Math.floor(Number(p.max_delta_pages) || 1))));
    Atomics.store(nums, SP_POLICY_MAX_BYTES, BigInt(Math.max(1, Math.floor(Number(p.max_delta_bytes) || this.pageSize))));
    Atomics.store(nums, SP_POLICY_FLUSH_INTERVAL_MS, BigInt(Math.max(0, Math.floor(Number(p.delta_flush_interval_ms) || 0))));
    Atomics.store(nums, SP_POLICY_LOCAL_LIMIT, BigInt(Math.max(0, Math.floor(Number(p.local_storage_limit_bytes) || 0))));
    Atomics.store(nums, SP_POLICY_HIGH_PPM, BigInt(Math.round(Number(p.local_high_water_ratio) * 1_000_000)));
    Atomics.store(nums, SP_POLICY_LOW_PPM, BigInt(Math.round(Number(p.local_low_water_ratio) * 1_000_000)));
  }

  private writeUsageShared(nums: BigInt64Array, usage: SnapshotApplyUsage | null): void {
    if (!usage) return;
    Atomics.store(nums, SP_USAGE_HOT_BYTES, BigInt(Math.floor(usage.hotBytes || 0)));
    Atomics.store(nums, SP_USAGE_WAL_BYTES, BigInt(Math.floor(usage.walBytes || 0)));
    Atomics.store(nums, SP_USAGE_STAGED_BYTES, BigInt(Math.floor(usage.stagedBytes || 0)));
    Atomics.store(nums, SP_USAGE_USED_BYTES, BigInt(Math.floor(usage.usedBytes || 0)));
  }

  private decodeError(): Error | null {
    if (!this.textInt || !this.textBytes) return null;
    const len = Math.min(Atomics.load(this.textInt, 0), SP_TEXT_BYTES - 4);
    if (len <= 0) return null;
    try {
      const raw = Buffer.from(this.textBytes.subarray(4, 4 + len)).toString("utf8");
      const payload = JSON.parse(raw) as WorkerErrorPayload;
      const err: any = new Error(payload.message || payload.code || "publisher worker error");
      if (payload.code) err.code = payload.code;
      if (payload.reason) err.reason = payload.reason;
      return err;
    } catch {
      return null;
    }
  }

  private takeError(force = false): Error | null {
    if (!this.ctrl) return null;
    const seq = Atomics.load(this.ctrl, SP_ERROR_SEQ);
    if (!force && seq === this.lastErrorSeq) return null;
    this.lastErrorSeq = seq;
    return this.decodeError();
  }

  /** Merge shared state, usage, counters, telemetry and any worker error. */
  sync(prevState: SnapshotApplyState | null): PublisherSyncResult | null {
    const ctrl = this.ctrl;
    const nums = this.nums;
    if (!ctrl || !nums) return null;
    const error = this.takeError(false);
    const fenced = Atomics.load(ctrl, SP_FENCED) === 1;
    let deltas: Partial<PublisherCounterSnapshot> | null = null;
    for (const [idx, key] of COUNTER_SLOTS) {
      const cur = Number(Atomics.load(nums, idx));
      const prev = this.counterSnapshot[key];
      if (cur !== prev) {
        (deltas ??= {})[key] = cur - prev;
        this.counterSnapshot[key] = cur;
      }
    }
    const s1 = Number(Atomics.load(nums, SP_STATE_SEQ));
    const dbSize = Number(Atomics.load(nums, SP_STATE_DB_SIZE));
    const sharedPageSize = Number(Atomics.load(nums, SP_STATE_PAGE_SIZE)) || this.pageSize;
    const publishedAt = Number(Atomics.load(nums, SP_LAST_PUBLISH_AT_MS));
    const s2 = Number(Atomics.load(nums, SP_STATE_SEQ));
    let state: SnapshotApplyState | null = null;
    if (s1 === s2 && (!prevState || s1 !== prevState.seq || dbSize !== prevState.db_size)) {
      state = {
        seq: s1,
        db_size: dbSize,
        page_size: sharedPageSize,
        updated_at: new Date(publishedAt || Date.now()).toISOString(),
      };
    }
    const hotBytes = Number(Atomics.load(nums, SP_USAGE_HOT_BYTES));
    const walBytes = Number(Atomics.load(nums, SP_USAGE_WAL_BYTES));
    const stagedBytes = Number(Atomics.load(nums, SP_USAGE_STAGED_BYTES));
    const usedBytes = Number(Atomics.load(nums, SP_USAGE_USED_BYTES));
    const limitBytes = Math.max(0, Math.floor(Number(Atomics.load(nums, SP_POLICY_LOCAL_LIMIT)) || 0));
    const prevUsage = this.cachedUsage;
    let usage: SnapshotApplyUsage | null = null;
    if (
      !prevUsage ||
      prevUsage.hotBytes !== hotBytes ||
      prevUsage.walBytes !== walBytes ||
      prevUsage.stagedBytes !== stagedBytes ||
      prevUsage.usedBytes !== usedBytes ||
      prevUsage.limitBytes !== limitBytes ||
      prevUsage.dbLogicalBytes !== dbSize
    ) {
      usage = {
        hotBytes,
        walBytes,
        stagedBytes,
        usedBytes,
        limitBytes,
        pressure: limitBytes > 0 ? usedBytes / limitBytes : 0,
        dbLogicalBytes: dbSize,
      };
      this.cachedUsage = usage;
    }
    this.drainTelemetry();
    return {
      state,
      usage,
      backpressured: Atomics.load(ctrl, SP_BACKPRESSURED) === 1,
      needCheckpoint: Atomics.load(ctrl, SP_NEED_CHECKPOINT) === 1,
      fenced,
      error,
      counterDeltas: deltas ?? EMPTY_COUNTER_DELTAS,
      syncedGen: Number(Atomics.load(nums, SP_SYNCED_GEN)),
      lastSyncOkMs: Number(Atomics.load(nums, SP_LAST_SYNC_OK_AT_MS)),
    };
  }

  private drainTelemetry(): void {
    const port = this.port;
    if (!port) return;
    for (;;) {
      const got = receiveMessageOnPort(port);
      if (!got) break;
      const ev = got.message as WorkerPatchTelemetry;
      if (ev && ev.type === "patch") {
        try {
          this.opts.onTelemetry?.(ev);
        } catch {
          // telemetry failures must not break provider sync
        }
      }
    }
  }

  command(cmd: number): void {
    const ctrl = this.ctrl;
    const worker = this.worker;
    if (!ctrl || !worker) throw new Error("publisher worker is not running");
    const cmdId = ++this.cmdSeq;
    Atomics.store(ctrl, SP_ACK_STATUS, 0);
    Atomics.store(ctrl, SP_CMD, cmd);
    Atomics.store(ctrl, SP_CMD_ID, cmdId);
    Atomics.notify(ctrl, SP_CMD_ID);
    for (;;) {
      const ack = Atomics.load(ctrl, SP_ACK_ID);
      if (ack >= cmdId) break;
      if (Atomics.load(ctrl, SP_WORKER_DONE) === 1 || this.exited || worker.threadId === -1) {
        const err: any = new Error("publisher worker exited before acknowledging command");
        err.code = "ERR_SYNC_WORKER_EXIT";
        throw err;
      }
      Atomics.wait(ctrl, SP_ACK_ID, ack, 100);
    }
    if (Atomics.load(ctrl, SP_ACK_STATUS) !== 0) {
      const err =
        this.takeError(true) ??
        Object.assign(new Error("publisher worker command failed"), { code: "ERR_PUBLISHER_COMMAND" });
      throw err;
    }
  }

  flush(): void {
    this.command(SP_CMD_FLUSH);
  }

  pause(): void {
    this.command(SP_CMD_PAUSE);
  }

  resume(): void {
    this.command(SP_CMD_RESUME);
  }

  stop(prevState: SnapshotApplyState | null): PublisherStopResult {
    const worker = this.worker;
    const ctrl = this.ctrl;
    if (!worker) {
      this.closePort();
      return { stopped: true, sync: null };
    }
    let stopped = ctrl ? Atomics.load(ctrl, SP_WORKER_DONE) === 1 : this.exited;
    if (!stopped && ctrl) {
      try {
        this.command(SP_CMD_STOP);
      } catch {
        // fall through to wait/terminate
      }
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline) {
        if (Atomics.load(ctrl, SP_WORKER_DONE) === 1) {
          stopped = true;
          break;
        }
        if (worker.threadId === -1) {
          stopped = true;
          break;
        }
        Atomics.wait(ctrl, SP_WORKER_DONE, 0, Math.min(50, Math.max(1, deadline - Date.now())));
      }
    }
    const sync = this.sync(prevState);
    this.closePort();
    try {
      void worker.terminate().catch(() => undefined);
    } catch {
      // ignore terminate failure
    }
    this.worker = null;
    this.ctrl = null;
    this.nums = null;
    this.nums32 = null;
    this.textInt = null;
    this.textBytes = null;
    this.cachedUsage = null;
    this.exited = true;
    return { stopped, sync };
  }

  private closePort(): void {
    try {
      this.port?.close();
    } catch {
      // ignore port close failure
    }
    this.port = null;
  }
}

export function formatPublisherStartError(e: any): string {
  return `publisher worker start failed: ${formatSyncError(e)}`;
}
