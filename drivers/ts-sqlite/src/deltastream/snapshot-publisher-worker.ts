/**
 * Background WAL-capture / patch-publish worker for SnapshotApplySyncDatabase.
 *
 * The main thread writes the local WAL through SQLite. This worker reads
 * committed WAL frames, coalesces pages into patch-ahead journals, applies
 * page deltas to the durable snapshot.db on NFS and advances state.json. It
 * uses a small shared-memory control block so main-thread blockers (Atomics.wait,
 * tight synchronous loops, slow syscalls elsewhere) cannot starve publication,
 * while flush()/checkpoint still synchronize without relying on the event loop.
 */
import fs from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { workerData } from "node:worker_threads";
import type { MessagePort } from "node:worker_threads";

import { atomicWriteFile, verifyFence } from "./durable.ts";
import {
  snapshotHeaderIdentityFromBytes,
  snapshotIdentityForPath,
  type SnapshotApplyState,
  type SnapshotHeaderIdentity,
} from "./snapshot-apply.ts";
import {
  applyPagesToSnapshot,
  estimatePatchBytes,
  patchFileName,
  pruneAppliedPatches,
} from "./snapshot-patch-io.ts";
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
  SP_ERROR_SEQ,
  SP_FENCED,
  SP_FENCED_REASON,
  SP_LAST_PUBLISH_AT_MS,
  SP_LAST_SYNC_OK_AT_MS,
  SP_NEED_CHECKPOINT,
  SP_POLICY_FLUSH_INTERVAL_MS,
  SP_POLICY_HIGH_PPM,
  SP_POLICY_LOCAL_LIMIT,
  SP_POLICY_LOW_PPM,
  SP_POLICY_MAX_BYTES,
  SP_POLICY_MAX_PAGES,
  SP_REASON_CODES,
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
import type { Lease } from "./types.ts";
import { captureWalChanges, emptyWalState, encodeDeltaSegment, resyncLocalDb } from "./wal.ts";
import type { WalCaptureState } from "./wal.ts";

interface PublisherWorkerData {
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
  ctrl: SharedArrayBuffer;
  nums: SharedArrayBuffer;
  text: SharedArrayBuffer;
  telemetryPort?: MessagePort;
}

const data = workerData as PublisherWorkerData;
const flags = new Int32Array(data.ctrl);
const nums = new BigInt64Array(data.nums);
const textInt = new Int32Array(data.text);
const textBytes = new Uint8Array(data.text);
const telemetryPort = data.telemetryPort ?? null;
const leaseCopy: Lease = { ...data.lease };

const {
  durableDir,
  localPath,
  walPath,
  snapshotPath,
  patchesDir,
  statePath,
  pageSize,
  autoStart,
  tickIntervalMs,
} = data;

let state: SnapshotApplyState = { ...data.state };
let snapshotHeader: SnapshotHeaderIdentity | null = state.snapshot
  ? { change_counter: state.snapshot.change_counter, header_sha256: state.snapshot.header_sha256 }
  : null;
let walState: WalCaptureState = emptyWalState();
let stagedPages: Map<number, Buffer> = new Map();
let stagedCommits = 0;
let stagedDbSize = 0;
let stagedFirstCaptureAt = 0;
let pendingCaptureMs = 0;
let initialResyncDone = false;
let resyncPending = false;
let fenced = false;
let paused = false;
let stopped = false;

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

function policyNow(): {
  maxPages: number;
  maxBytes: number;
  flushIntervalMs: number;
  localLimitBytes: number;
  highWater: number;
  lowWater: number;
} {
  return {
    maxPages: Math.max(1, Number(Atomics.load(nums, SP_POLICY_MAX_PAGES))),
    maxBytes: Math.max(pageSize, Number(Atomics.load(nums, SP_POLICY_MAX_BYTES))),
    flushIntervalMs: Math.max(0, Number(Atomics.load(nums, SP_POLICY_FLUSH_INTERVAL_MS))),
    localLimitBytes: Math.max(0, Number(Atomics.load(nums, SP_POLICY_LOCAL_LIMIT))),
    highWater: Number(Atomics.load(nums, SP_POLICY_HIGH_PPM)) / 1_000_000,
    lowWater: Number(Atomics.load(nums, SP_POLICY_LOW_PPM)) / 1_000_000,
  };
}

function stagedEstimatedBytes(): number {
  return estimatePatchBytes(stagedPages.size, pageSize);
}

function hasStaged(): boolean {
  return stagedPages.size > 0 || stagedDbSize > 0;
}

function localUsage(): {
  hotBytes: number;
  walBytes: number;
  stagedBytes: number;
  usedBytes: number;
  pressure: number;
  limitBytes: number;
} {
  const pol = policyNow();
  const hotBytes = fileAllocatedBytes(localPath);
  const walBytes = fileSize(walPath);
  const stagedBytes = stagedEstimatedBytes() + (resyncPending ? pageSize : 0);
  const usedBytes = hotBytes + walBytes + stagedBytes;
  return {
    hotBytes,
    walBytes,
    stagedBytes,
    usedBytes,
    pressure: pol.localLimitBytes > 0 ? usedBytes / pol.localLimitBytes : 0,
    limitBytes: pol.localLimitBytes,
  };
}

function updateUsageShared(): void {
  const pol = policyNow();
  const usage = localUsage();
  Atomics.store(nums, SP_USAGE_HOT_BYTES, BigInt(Math.floor(usage.hotBytes)));
  Atomics.store(nums, SP_USAGE_WAL_BYTES, BigInt(Math.floor(usage.walBytes)));
  Atomics.store(nums, SP_USAGE_STAGED_BYTES, BigInt(Math.floor(usage.stagedBytes)));
  Atomics.store(nums, SP_USAGE_USED_BYTES, BigInt(Math.floor(usage.usedBytes)));
  Atomics.store(flags, SP_BACKPRESSURED, usage.pressure >= 0.95 ? 1 : 0);
  Atomics.store(
    flags,
    SP_NEED_CHECKPOINT,
    usage.pressure >= pol.highWater && pol.highWater > 0 ? 1 : 0,
  );
}

function resetStaged(): void {
  stagedPages = new Map();
  stagedCommits = 0;
  stagedDbSize = 0;
  stagedFirstCaptureAt = 0;
}

function writeSharedState(next: SnapshotApplyState): void {
  Atomics.store(nums, SP_STATE_DB_SIZE, BigInt(next.db_size));
  Atomics.store(nums, SP_STATE_PAGE_SIZE, BigInt(next.page_size));
  Atomics.store(nums, SP_LAST_PUBLISH_AT_MS, BigInt(Date.parse(next.updated_at) || Date.now()));
  Atomics.store(nums, SP_STATE_SEQ, BigInt(next.seq));
}

function reportError(e: any): void {
  const code = typeof e?.code === "string" ? e.code : String(e?.name || "Error");
  const payload: WorkerErrorPayload = {
    code,
    message: String(e?.message ?? e),
  };
  if (e?.reason !== undefined) payload.reason = String(e.reason);
  const buf = Buffer.from(JSON.stringify(payload), "utf8");
  const len = Math.min(buf.length, SP_TEXT_BYTES - 4);
  textBytes.set(buf.subarray(0, len), 4);
  Atomics.store(textInt, 0, len);
  Atomics.add(flags, SP_ERROR_SEQ, 1);
  if (code === "ERR_FENCED") {
    fenced = true;
    const reason = payload.reason ?? "";
    Atomics.store(flags, SP_FENCED_REASON, SP_REASON_CODES[reason] ?? 5);
    Atomics.store(flags, SP_FENCED, 1);
  }
}

function captureOnce(): boolean {
  if (fenced) return false;
  const pol = policyNow();
  const remainingPages = Math.max(1, pol.maxPages - stagedPages.size);
  const remainingBytes = Math.max(pageSize, pol.maxBytes - stagedEstimatedBytes());
  const prevState = walState;
  const tCapture = performance.now();
  const res = captureWalChanges(walPath, prevState, {
    maxPages: remainingPages,
    maxBytes: remainingBytes,
  });
  const captureMs = performance.now() - tCapture;

  const needResync =
    !initialResyncDone || resyncPending || (res.chainReset && prevState.valid);
  let resync: { pages: Map<number, Buffer>; dbSize: number } | null = null;
  if (needResync) {
    const rr = resyncLocalDb(localPath, snapshotPath, pageSize);
    if (rr.kind === "unstable") {
      resyncPending = true;
      return false;
    }
    resyncPending = false;
    initialResyncDone = true;
    if (rr.kind === "done") {
      resync = { pages: rr.pages, dbSize: rr.dbSize };
      Atomics.add(nums, SP_CNT_RESYNCS, 1n);
      Atomics.add(nums, SP_CNT_RESYNC_PAGES, BigInt(rr.pages.size));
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
  walState = gapWithoutNewHeader ? emptyWalState() : res.state;
  if (res.chainReset) Atomics.add(nums, SP_CNT_CHAIN_RESETS, 1n);

  let progressed = false;
  if (resync) {
    const maxPage = Math.ceil(resync.dbSize / pageSize);
    for (const pgno of Array.from(stagedPages.keys())) {
      if (pgno > maxPage) stagedPages.delete(pgno);
    }
    for (const [pgno, page] of resync.pages) stagedPages.set(pgno, page);
    const sizeChanged = resync.dbSize !== state.db_size;
    stagedDbSize = sizeChanged ? resync.dbSize : 0;
    if (stagedFirstCaptureAt === 0 && hasStaged()) stagedFirstCaptureAt = Date.now();
    progressed = resync.pages.size > 0 || sizeChanged;
  }

  if (res.pages.size === 0 && res.dbSizeBytes === 0 && res.commits === 0) return progressed;
  pendingCaptureMs += captureMs;
  if (stagedFirstCaptureAt === 0) stagedFirstCaptureAt = Date.now();
  for (const [pgno, page] of res.pages) stagedPages.set(pgno, page);
  stagedCommits += res.commits;
  Atomics.add(nums, SP_CNT_CAPTURED_COMMITS, BigInt(res.commits));
  Atomics.add(nums, SP_CNT_WAL_FRAMES, BigInt(res.frames));
  if (res.dbSizeBytes > 0) stagedDbSize = res.dbSizeBytes;
  return true;
}

function flushPatch(): boolean {
  const pages = stagedPages;
  const dbSize = stagedDbSize > 0 ? stagedDbSize : state.db_size;
  if (pages.size === 0 && (stagedDbSize <= 0 || dbSize === state.db_size)) {
    resetStaged();
    return false;
  }
  const chk = verifyFence(durableDir, leaseCopy, Date.now());
  if (!chk.ok) {
    const err: any = new Error(`lease lost: ${chk.reason}`);
    err.code = "ERR_FENCED";
    err.reason = chk.reason;
    throw err;
  }
  const tFlush = performance.now();
  const captureMs = pendingCaptureMs;
  const seq = state.seq + 1;
  const tEncode = performance.now();
  const buf = encodeDeltaSegment(pageSize, dbSize, pages);
  const encodeMs = performance.now() - tEncode;
  const file = path.join(patchesDir, patchFileName(seq));
  const tJournal = performance.now();
  atomicWriteFile(file, buf);
  const journalMs = performance.now() - tJournal;
  Atomics.add(nums, SP_CNT_PATCHES_WRITTEN, 1n);
  Atomics.add(nums, SP_CNT_PATCH_JOURNAL_BYTES, BigInt(buf.length));
  Atomics.add(nums, SP_CNT_PAGES_APPLIED, BigInt(pages.size));
  const tApply = performance.now();
  const applyBytes = applyPagesToSnapshot(snapshotPath, dbSize, pages, pageSize);
  const applyMs = performance.now() - tApply;
  Atomics.add(nums, SP_CNT_SNAPSHOT_APPLY_BYTES, BigInt(applyBytes));
  const page1 = pages.get(1);
  if (page1 && page1.length >= 100) {
    snapshotHeader = snapshotHeaderIdentityFromBytes(page1);
  }
  const identity = snapshotIdentityForPath(snapshotPath, snapshotHeader ?? undefined);
  snapshotHeader = {
    change_counter: identity.change_counter,
    header_sha256: identity.header_sha256,
  };
  const nextState: SnapshotApplyState = {
    seq,
    db_size: dbSize,
    page_size: pageSize,
    updated_at: new Date().toISOString(),
    snapshot: identity,
  };
  const stateText = JSON.stringify(nextState, null, 2) + "\n";
  const tState = performance.now();
  atomicWriteFile(statePath, stateText);
  const stateMs = performance.now() - tState;
  const stateBytes = Buffer.byteLength(stateText);
  Atomics.add(nums, SP_CNT_METADATA_BYTES, BigInt(stateBytes));
  state = nextState;
  const tPrune = performance.now();
  Atomics.add(
    nums,
    SP_CNT_PRUNED_PATCHES,
    BigInt(pruneAppliedPatches(patchesDir, state.seq, 1)),
  );
  const pruneMs = performance.now() - tPrune;
  const flushMs = performance.now() - tFlush + captureMs;
  writeSharedState(nextState);
  if (telemetryPort) {
    const ev: WorkerPatchTelemetry = {
      type: "patch",
      seq,
      flushMs,
      captureMs,
      encodeMs,
      journalMs,
      applyMs,
      stateMs,
      pruneMs,
      pages: pages.size,
      patchBytes: buf.length,
      applyBytes,
      stateBytes,
      completedAtMs: Date.now(),
    };
    try {
      telemetryPort.postMessage(ev);
    } catch {
      // port closed while shutting down
    }
  }
  pendingCaptureMs = 0;
  resetStaged();
  updateUsageShared();
  return true;
}

function shouldFlush(pol: ReturnType<typeof policyNow>, pressure: number): boolean {
  if (!hasStaged()) return false;
  const stagedBytes = stagedEstimatedBytes();
  const elapsed = stagedFirstCaptureAt ? Date.now() - stagedFirstCaptureAt : 0;
  return (
    stagedPages.size >= pol.maxPages ||
    stagedBytes >= pol.maxBytes ||
    elapsed >= pol.flushIntervalMs ||
    pressure >= pol.highWater
  );
}

function markSynced(genBefore: number): void {
  Atomics.store(nums, SP_SYNCED_GEN, BigInt(genBefore));
  Atomics.store(nums, SP_LAST_SYNC_OK_AT_MS, BigInt(Date.now()));
}

function drainAllAndFlush(): void {
  if (fenced) {
    const code = Atomics.load(flags, SP_FENCED_REASON);
    const reason = code === 1 ? "owner_missing" : code === 2 ? "owner_changed" : code === 3 ? "lease_expired" : "fenced";
    const err: any = new Error(`lease lost: ${reason}`);
    err.code = "ERR_FENCED";
    err.reason = reason;
    throw err;
  }
  const genBefore = Number(Atomics.load(nums, SP_WRITE_GEN));
  for (let i = 0; i < 1_000_000; i++) {
    const pol = policyNow();
    if (
      stagedPages.size >= pol.maxPages ||
      stagedEstimatedBytes() >= pol.maxBytes
    ) {
      flushPatch();
    }
    const progressed = captureOnce();
    if (!progressed) break;
  }
  let resyncAttempts = 0;
  while (resyncPending && resyncAttempts < 256) {
    resyncAttempts++;
    captureOnce();
  }
  if (resyncPending) {
    throw new Error("local database kept changing during resync");
  }
  if (hasStaged()) flushPatch();
  markSynced(genBefore);
  updateUsageShared();
}

function autoTick(): void {
  if (paused || stopped || fenced) return;
  const genBefore = Number(Atomics.load(nums, SP_WRITE_GEN));
  let drained = false;
  for (let i = 0; i < 16; i++) {
    const progressed = captureOnce();
    const pol = policyNow();
    const usage = localUsage();
    if (shouldFlush(pol, usage.pressure)) flushPatch();
    if (!progressed) {
      drained = true;
      break;
    }
  }
  updateUsageShared();
  if (drained && !hasStaged() && !resyncPending) markSynced(genBefore);
}

function ack(cmdId: number, status: number): void {
  Atomics.store(flags, SP_ACK_STATUS, status);
  Atomics.store(flags, SP_ACK_ID, cmdId);
  Atomics.notify(flags, SP_ACK_ID);
}

function handleCommand(cmd: number, cmdId: number): void {
  try {
    if (cmd === SP_CMD_FLUSH) {
      drainAllAndFlush();
      ack(cmdId, 0);
      return;
    }
    if (cmd === SP_CMD_PAUSE) {
      paused = true;
      ack(cmdId, 0);
      return;
    }
    if (cmd === SP_CMD_RESUME) {
      paused = false;
      walState = emptyWalState();
      resetStaged();
      initialResyncDone = false;
      resyncPending = false;
      pendingCaptureMs = 0;
      Atomics.store(nums, SP_SYNCED_GEN, BigInt(Number(Atomics.load(nums, SP_WRITE_GEN))));
      Atomics.store(nums, SP_LAST_SYNC_OK_AT_MS, BigInt(Date.now()));
      updateUsageShared();
      ack(cmdId, 0);
      return;
    }
    if (cmd === SP_CMD_STOP) {
      stopped = true;
      ack(cmdId, 0);
      return;
    }
    ack(cmdId, 0);
  } catch (e: any) {
    reportError(e);
    ack(cmdId, 1);
  }
}

try {
  writeSharedState(state);
  updateUsageShared();
  let lastCmdId = 0;
  for (;;) {
    const cmdId = Atomics.load(flags, SP_CMD_ID);
    if (cmdId !== lastCmdId) {
      const cmd = Atomics.load(flags, SP_CMD);
      lastCmdId = cmdId;
      handleCommand(cmd, cmdId);
    }
    if (stopped) break;
    if (!paused && autoStart) {
      try {
        autoTick();
      } catch (e: any) {
        reportError(e);
      }
    }
    const waitMs = !paused && autoStart ? tickIntervalMs : undefined;
    if (Atomics.load(flags, SP_CMD_ID) === lastCmdId) {
      if (waitMs === undefined) Atomics.wait(flags, SP_CMD_ID, lastCmdId);
      else Atomics.wait(flags, SP_CMD_ID, lastCmdId, waitMs);
    }
  }
} catch (e: any) {
  reportError(e);
} finally {
  try {
    telemetryPort?.close();
  } catch {
    // ignore port close failure
  }
  Atomics.store(flags, SP_WORKER_DONE, 1);
  Atomics.notify(flags, SP_WORKER_DONE);
}
