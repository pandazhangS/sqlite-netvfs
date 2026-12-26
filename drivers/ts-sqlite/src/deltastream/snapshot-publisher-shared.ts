/**
 * Shared memory protocol between SnapshotApplySyncDatabase and its background
 * WAL-capture / patch-publish worker.
 *
 * The worker owns WAL parsing, staged pages, patch journal writes and snapshot
 * page applies. Main thread only needs the shared atomics for fencing, sync
 * progress, watchdog success detection, usage/backpressure and policy updates,
 * so a busy main event loop cannot stall durable publication.
 */

export const SP_CMD_NONE = 0;
export const SP_CMD_FLUSH = 1;
export const SP_CMD_PAUSE = 2;
export const SP_CMD_RESUME = 3;
export const SP_CMD_STOP = 4;

export const SP_CMD = 0;
export const SP_CMD_ID = 1;
export const SP_ACK_ID = 2;
export const SP_ACK_STATUS = 3;
export const SP_WORKER_DONE = 4;
export const SP_FENCED = 5;
export const SP_FENCED_REASON = 6;
export const SP_BACKPRESSURED = 7;
export const SP_NEED_CHECKPOINT = 8;
export const SP_ERROR_SEQ = 9;
export const SP_CTRL_WORDS = 16;

export const SP_REASON_CODES: Record<string, number> = {
  owner_missing: 1,
  owner_changed: 2,
  lease_expired: 3,
  renew_failed: 4,
  fenced: 5,
};

export const SP_REASON_NAMES: Record<number, string> = {
  1: "owner_missing",
  2: "owner_changed",
  3: "lease_expired",
  4: "renew_failed",
  5: "fenced",
};

export const SP_WRITE_GEN = 0;
export const SP_SYNCED_GEN = 1;
export const SP_STATE_SEQ = 2;
export const SP_STATE_DB_SIZE = 3;
export const SP_STATE_PAGE_SIZE = 4;
export const SP_LAST_PUBLISH_AT_MS = 5;
export const SP_LAST_SYNC_OK_AT_MS = 6;
export const SP_USAGE_HOT_BYTES = 7;
export const SP_USAGE_WAL_BYTES = 8;
export const SP_USAGE_STAGED_BYTES = 9;
export const SP_USAGE_USED_BYTES = 10;
export const SP_POLICY_MAX_PAGES = 11;
export const SP_POLICY_MAX_BYTES = 12;
export const SP_POLICY_FLUSH_INTERVAL_MS = 13;
export const SP_POLICY_LOCAL_LIMIT = 14;
export const SP_POLICY_HIGH_PPM = 15;
export const SP_POLICY_LOW_PPM = 16;

export const SP_CNT_PATCHES_WRITTEN = 20;
export const SP_CNT_PATCH_JOURNAL_BYTES = 21;
export const SP_CNT_PAGES_APPLIED = 22;
export const SP_CNT_SNAPSHOT_APPLY_BYTES = 23;
export const SP_CNT_METADATA_BYTES = 24;
export const SP_CNT_PRUNED_PATCHES = 25;
export const SP_CNT_CHAIN_RESETS = 26;
export const SP_CNT_CAPTURED_COMMITS = 27;
export const SP_CNT_WAL_FRAMES = 28;
export const SP_CNT_RESYNCS = 29;
export const SP_CNT_RESYNC_PAGES = 30;
export const SP_NUM_WORDS = 40;

export const SP_TEXT_BYTES = 4096;

export interface WorkerPatchTelemetry {
  type: "patch";
  seq: number;
  flushMs: number;
  captureMs: number;
  encodeMs: number;
  journalMs: number;
  applyMs: number;
  stateMs: number;
  pruneMs: number;
  pages: number;
  patchBytes: number;
  applyBytes: number;
  stateBytes: number;
  completedAtMs: number;
}

export interface WorkerErrorPayload {
  code: string;
  message: string;
  reason?: string;
}
