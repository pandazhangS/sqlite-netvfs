/**
 * SQLite WAL parsing and the deltastream binary delta/shard formats.
 *
 * SQLite WAL: 32-byte header + frames of (24-byte frame header + page_size).
 * Frame headers and header integers are big-endian; the cumulative checksum
 * words are little-endian for magic 0x377f0682 and big-endian for 0x377f0683.
 * Only complete committed transactions (frames up to a commit frame with
 * non-zero dbSize) are ever turned into deltas.
 *
 * Delta segment layout (DSDELTA1, little-endian):
 *   0   8  magic "DSDELTA1"
 *   8   4  u32 version (1)
 *   12  4  u32 page_size
 *   16  4  u32 page_count
 *   20  4  u32 reserved (0)
 *   24  8  u64 db_size (bytes)
 *   32  ... records sorted by ascending 1-based pgno:
 *          u32 pgno + page_size bytes
 *   end 4  u32 crc32 of all preceding bytes
 *
 * Shard file layout (DSSHARD1, little-endian):
 *   0   8  magic "DSSHARD1"
 *   8   4  u32 version (1)
 *   12  4  u32 page_size
 *   16  4  u32 page_count
 *   20  4  u32 reserved (0)
 *   24  8  u64 first_pgno (1-based)
 *   32  ... page_count * page_size raw page bytes
 *   end 4  u32 crc32 of all preceding bytes
 */
import crypto from "node:crypto";
import fs from "node:fs";

export const WAL_HDR = 32;
export const FRAME_HDR = 24;
export const WAL_MAGIC = 0x377f0682;
export const WAL_VERSION = 3007000;
const SQLITE_MAGIC = Buffer.from("SQLite format 3\0", "ascii");

export const DELTA_MAGIC = "DSDELTA1";
export const SHARD_MAGIC = "DSSHARD1";
export const DELTA_HEADER_BYTES = 32;
export const SHARD_HEADER_BYTES = 32;
export const CRC_BYTES = 4;

export function sha256Hex(buf: Buffer): string {
  return crypto.createHash("sha256").update(buf).digest("hex");
}

export function sha256Bytes(buf: Buffer): Buffer {
  return crypto.createHash("sha256").update(buf).digest();
}

// ---------------------------------------------------------------------------
// CRC32 (IEEE 802.3, same polynomial as zlib) for the C VFS to verify files.

const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    table[n] = c >>> 0;
  }
  return table;
})();

export function crc32(buf: Buffer, seed = 0): number {
  let c = (seed ^ 0xffffffff) >>> 0;
  for (let i = 0; i < buf.length; i++) c = (CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8)) >>> 0;
  return (c ^ 0xffffffff) >>> 0;
}

// ---------------------------------------------------------------------------
// SQLite WAL parsing

export function checksumUsesBE(magic: number): boolean {
  return (magic & 1) === 1;
}

const HOST_LE = new Uint8Array(new Uint32Array([1]).buffer)[0] === 1;

export function walChecksum(
  data: Buffer,
  init: [number, number] | null,
  be: boolean,
): [number, number] {
  let s1 = (init ? init[0] : 0) >>> 0;
  let s2 = (init ? init[1] : 0) >>> 0;
  if (data.length % 8 !== 0) throw new Error(`walChecksum length ${data.length} not multiple of 8`);
  if (!be && HOST_LE && (data.byteOffset & 3) === 0) {
    const words = new Uint32Array(data.buffer, data.byteOffset, data.length >>> 2);
    for (let i = 0; i < words.length; i += 2) {
      s1 = (s1 + words[i] + s2) >>> 0;
      s2 = (s2 + words[i + 1] + s1) >>> 0;
    }
    return [s1, s2];
  }
  for (let p = 0; p < data.length; p += 8) {
    const w0 = be ? data.readUInt32BE(p) : data.readUInt32LE(p);
    const w1 = be ? data.readUInt32BE(p + 4) : data.readUInt32LE(p + 4);
    s1 = (s1 + w0 + s2) >>> 0;
    s2 = (s2 + w1 + s1) >>> 0;
  }
  return [s1, s2];
}

export interface WalHeader {
  magic: number;
  version: number;
  pageSize: number;
  ckptSeq: number;
  salt: Buffer;
  checksum: [number, number];
  be: boolean;
}

export function parseWalHeader(buf: Buffer): WalHeader {
  if (!buf || buf.length < WAL_HDR) throw new Error("short WAL header");
  const magic = buf.readUInt32BE(0);
  const version = buf.readUInt32BE(4);
  const pageSize = buf.readUInt32BE(8);
  const ckptSeq = buf.readUInt32BE(12);
  const salt = Buffer.from(buf.subarray(16, 24));
  const checksum: [number, number] = [buf.readUInt32BE(24), buf.readUInt32BE(28)];
  if ((magic & 0xfffffffe) !== WAL_MAGIC) throw new Error(`bad WAL magic 0x${magic.toString(16)}`);
  if (version !== WAL_VERSION) throw new Error(`bad WAL version ${version}`);
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0) {
    throw new Error(`bad WAL page size ${pageSize}`);
  }
  const be = checksumUsesBE(magic);
  const calc = walChecksum(buf.subarray(0, 24), null, be);
  if (calc[0] !== checksum[0] || calc[1] !== checksum[1]) {
    throw new Error("WAL header checksum mismatch");
  }
  return { magic, version, pageSize, ckptSeq, salt, checksum, be };
}

export interface WalFrameInfo {
  ok: boolean;
  reason?: string;
  pgno?: number;
  dbSize?: number;
  checksum?: [number, number];
}

export function validateFrameHeader(
  buf: Buffer,
  off: number,
  wal: { pageSize: number; salt: Buffer; be: boolean },
  prevCks: [number, number],
): WalFrameInfo {
  const pgno = buf.readUInt32BE(off);
  const dbSize = buf.readUInt32BE(off + 4);
  const salt = buf.subarray(off + 8, off + 16);
  const stored: [number, number] = [buf.readUInt32BE(off + 16), buf.readUInt32BE(off + 20)];
  if (pgno === 0) return { ok: false, reason: "page number 0" };
  if (!wal.salt.equals(salt)) return { ok: false, reason: "salt mismatch" };
  const frameData = buf.subarray(off + FRAME_HDR, off + FRAME_HDR + wal.pageSize);
  let cks = walChecksum(buf.subarray(off, off + 8), prevCks, wal.be);
  cks = walChecksum(frameData, cks, wal.be);
  if (cks[0] !== stored[0] || cks[1] !== stored[1]) {
    return { ok: false, reason: "frame checksum mismatch" };
  }
  return { ok: true, pgno, dbSize, checksum: cks };
}

export interface WalCaptureState {
  valid: boolean;
  /** Byte offset of the next unread frame. */
  offset: number;
  saltHex: string;
  magic: number;
  pageSize: number;
  be: boolean;
  checksum: [number, number];
  frameIndex: number;
}

export function emptyWalState(): WalCaptureState {
  return {
    valid: false,
    offset: WAL_HDR,
    saltHex: "",
    magic: 0,
    pageSize: 0,
    be: false,
    checksum: [0, 0],
    frameIndex: 0,
  };
}

export interface WalCaptureResult {
  state: WalCaptureState;
  /** Latest page image per modified 1-based page number, across committed frames. */
  pages: Map<number, Buffer>;
  /** Logical DB size in bytes at the last captured commit (0 if none). */
  dbSizeBytes: number;
  commits: number;
  frames: number;
  /** True when the WAL chain restarted (new salt / truncated WAL). */
  chainReset: boolean;
  /** WAL file size observed (0 if absent). */
  walSize: number;
}

export interface CaptureLimits {
  /** Stop after crossing this many distinct pages (at a commit boundary). */
  maxPages?: number;
  /** Hard cap on frames inspected per call. */
  maxFrames?: number;
  /** Stop after pages bytes reach this threshold (at a commit boundary). */
  maxBytes?: number;
}

/**
 * Read newly committed WAL frames and coalesce the modified pages into a
 * page -> latest-image map. Only frames up to the last complete commit frame
 * are consumed; the returned state points at the next unread frame, and
 * uncommitted/torn frames stay for a later attempt.
 *
 * The WAL is opened read-only so a streaming capture never creates files or
 * interferes with the writer connection.
 */
export function captureWalChanges(
  walPath: string,
  prevState: WalCaptureState,
  limits: CaptureLimits = {},
): WalCaptureResult {
  const empty = (state: WalCaptureState, chainReset = false, walSize = 0): WalCaptureResult => ({
    state,
    pages: new Map(),
    dbSizeBytes: 0,
    commits: 0,
    frames: 0,
    chainReset,
    walSize,
  });

  let fd: number;
  try {
    fd = fsOpenRead(walPath);
  } catch (e: any) {
    if (e && e.code === "ENOENT") return empty(prevState, prevState.valid, 0);
    throw e;
  }
  try {
    const size = fsFstatSize(fd);
    if (size < WAL_HDR) return empty(prevState, prevState.valid, size);

    const hdrBuf = Buffer.allocUnsafe(WAL_HDR);
    if (fsReadFull(fd, hdrBuf, 0, WAL_HDR, 0) < WAL_HDR) return empty(prevState, false, size);
    let header: WalHeader;
    try {
      header = parseWalHeader(hdrBuf);
    } catch {
      // A torn header is retried on the next tick.
      return empty(prevState, false, size);
    }

    const sameChain =
      prevState.valid &&
      prevState.magic === header.magic &&
      prevState.pageSize === header.pageSize &&
      prevState.saltHex === header.salt.toString("hex") &&
      prevState.offset >= WAL_HDR &&
      prevState.offset <= size;
    const chainReset = !sameChain;
    const startOffset = sameChain ? prevState.offset : WAL_HDR;
    const startCks: [number, number] = sameChain ? prevState.checksum : header.checksum;
    const startFrameIndex = sameChain ? prevState.frameIndex : 0;

    const baseState: WalCaptureState = {
      valid: true,
      offset: startOffset,
      saltHex: header.salt.toString("hex"),
      magic: header.magic,
      pageSize: header.pageSize,
      be: header.be,
      checksum: startCks.slice() as [number, number],
      frameIndex: startFrameIndex,
    };
    if (size <= startOffset) {
      return empty(baseState, chainReset, size);
    }

    const frameSize = FRAME_HDR + header.pageSize;
    const maxPages = Math.max(1, limits.maxPages ?? 1024 * 1024);
    const maxBytes = limits.maxBytes ?? Number.MAX_SAFE_INTEGER;
    const hardScanCap = limits.maxFrames ?? 16_000_000;

    // Validate and coalesce frames as we scan. A transaction only becomes
    // visible at its commit frame (dbSize > 0), so uncommitted page images are
    // held in `pending` and merged into `committed` at each commit boundary.
    // A single transaction bigger than maxPages/maxBytes is still captured
    // whole at its commit frame so the stream can never stall on it.
    const committed = new Map<number, Buffer>();
    let pending = new Map<number, Buffer>();
    let scanOffset = startOffset;
    let scanCks: [number, number] = startCks.slice() as [number, number];
    let framesSeen = 0;
    let lastCommitFrame = -1;
    let lastCommitCks: [number, number] | null = null;
    let lastCommitDbSizePages = 0;
    let commits = 0;
    const frameBuf = Buffer.allocUnsafe(frameSize);
    const walInfo = { pageSize: header.pageSize, salt: header.salt, be: header.be };

    while (scanOffset + frameSize <= size && framesSeen < hardScanCap) {
      if (fsReadFull(fd, frameBuf, 0, frameSize, scanOffset) < frameSize) break;
      const v = validateFrameHeader(frameBuf, 0, walInfo, scanCks);
      if (!v.ok || v.pgno === undefined || v.dbSize === undefined || !v.checksum) break;
      pending.set(v.pgno, Buffer.from(frameBuf.subarray(FRAME_HDR)));
      scanCks = v.checksum;
      framesSeen++;
      scanOffset += frameSize;
      if (v.dbSize > 0) {
        for (const [pgno, data] of pending) committed.set(pgno, data);
        pending = new Map();
        commits++;
        lastCommitFrame = framesSeen - 1;
        lastCommitCks = scanCks.slice() as [number, number];
        lastCommitDbSizePages = v.dbSize;
        if (committed.size >= maxPages || committed.size * header.pageSize >= maxBytes) break;
      }
    }

    if (lastCommitFrame < 0 || !lastCommitCks) {
      // Header may have reset, but there is no new committed frame to consume.
      return empty(baseState, chainReset, size);
    }

    const consumedFrames = lastCommitFrame + 1;
    const nextOffset = startOffset + consumedFrames * frameSize;
    const nextState: WalCaptureState = {
      valid: true,
      offset: nextOffset,
      saltHex: header.salt.toString("hex"),
      magic: header.magic,
      pageSize: header.pageSize,
      be: header.be,
      checksum: lastCommitCks,
      frameIndex: startFrameIndex + consumedFrames,
    };
    return {
      state: nextState,
      pages: committed,
      dbSizeBytes: lastCommitDbSizePages * header.pageSize,
      commits,
      frames: consumedFrames,
      chainReset,
      walSize: size,
    };
  } finally {
    fsClose(fd);
  }
}

export type LocalDbResyncResult =
  | { kind: "skipped" }
  | { kind: "unstable" }
  | {
      kind: "done";
      pages: Map<number, Buffer>;
      dbSize: number;
      scannedPages: number;
    };

/**
 * Reconcile the local hot DB main file with the durable snapshot after a WAL
 * chain reset, WAL truncation, or on first attach. Returns every differing
 * page and the real local DB size so checkpointed pages and VACUUM shrinks are
 * not lost to a WAL reset.
 */
export function resyncLocalDb(
  localDbPath: string,
  snapshotPath: string,
  expectedPageSize: number,
): LocalDbResyncResult {
  let fd: number;
  try {
    fd = fs.openSync(localDbPath, "r");
  } catch (e: any) {
    if (e && e.code === "ENOENT") return { kind: "skipped" };
    throw e;
  }
  try {
    const stBefore = fs.fstatSync(fd);
    if (stBefore.size < 100) return { kind: "skipped" };
    const headerBefore = Buffer.allocUnsafe(100);
    if (fsReadFull(fd, headerBefore, 0, 100, 0) < 100) return { kind: "unstable" };
    if (!headerBefore.subarray(0, 16).equals(SQLITE_MAGIC)) return { kind: "skipped" };
    const rawPs = headerBefore.readUInt16BE(16);
    const headerPageSize = rawPs === 1 ? 65536 : rawPs;
    if (
      headerPageSize < 512 ||
      headerPageSize > 65536 ||
      (headerPageSize & (headerPageSize - 1)) !== 0
    ) {
      throw new Error(`invalid SQLite page size ${headerPageSize} in ${localDbPath}`);
    }
    if (expectedPageSize > 0 && headerPageSize !== expectedPageSize) {
      throw new Error(
        `local DB page_size ${headerPageSize} does not match snapshot page_size ${expectedPageSize}`,
      );
    }
    const pageSize = expectedPageSize > 0 ? expectedPageSize : headerPageSize;
    if (stBefore.size < pageSize) return { kind: "skipped" };
    if (stBefore.size % pageSize !== 0) return { kind: "unstable" };
    const localPages = stBefore.size / pageSize;

    let snapFd: number;
    try {
      snapFd = fs.openSync(snapshotPath, "r");
    } catch (e: any) {
      throw new Error(`open ${snapshotPath}: ${e?.message ?? e}`);
    }
    try {
      const snapSize = fs.fstatSync(snapFd).size;
      const pages = new Map<number, Buffer>();
      const localBuf = Buffer.allocUnsafe(pageSize);
      const snapBuf = Buffer.allocUnsafe(pageSize);
      for (let pgno = 1; pgno <= localPages; pgno++) {
        const off = (pgno - 1) * pageSize;
        if (fsReadFull(fd, localBuf, 0, pageSize, off) < pageSize) return { kind: "unstable" };
        const hasSnap =
          off + pageSize <= snapSize && fsReadFull(snapFd, snapBuf, 0, pageSize, off) === pageSize;
        if (!hasSnap || !snapBuf.equals(localBuf)) {
          pages.set(pgno, Buffer.from(localBuf));
        }
      }
      const stAfter = fs.fstatSync(fd);
      if (
        stAfter.size !== stBefore.size ||
        stAfter.mtimeMs !== stBefore.mtimeMs ||
        stAfter.ctimeMs !== stBefore.ctimeMs
      ) {
        return { kind: "unstable" };
      }
      const headerAfter = Buffer.allocUnsafe(100);
      if (
        fsReadFull(fd, headerAfter, 0, 100, 0) < 100 ||
        !headerAfter.equals(headerBefore)
      ) {
        return { kind: "unstable" };
      }
      return { kind: "done", pages, dbSize: stBefore.size, scannedPages: localPages };
    } finally {
      fs.closeSync(snapFd);
    }
  } finally {
    fs.closeSync(fd);
  }
}

// Small wrappers keep the read path explicit and easy to stub in tests.
function fsOpenRead(p: string): number {
  return fs.openSync(p, "r");
}
function fsFstatSize(fd: number): number {
  return fs.fstatSync(fd).size;
}
function fsReadFull(fd: number, buf: Buffer, off: number, len: number, pos: number): number {
  let done = 0;
  while (done < len) {
    const n = fs.readSync(fd, buf, off + done, len - done, pos + done);
    if (n <= 0) break;
    done += n;
  }
  return done;
}
function fsClose(fd: number): void {
  fs.closeSync(fd);
}

// ---------------------------------------------------------------------------
// Delta segment encoding/decoding

export interface DeltaMeta {
  pageSize: number;
  pageCount: number;
  dbSize: number;
}

export interface DecodedDelta {
  meta: DeltaMeta;
  pages: Map<number, Buffer>;
}

export function encodeDeltaSegment(
  pageSize: number,
  dbSize: number,
  pages: Map<number, Buffer> | Array<[number, Buffer]>,
): Buffer {
  const entries = Array.isArray(pages)
    ? [...pages].sort((a, b) => a[0] - b[0])
    : [...pages.entries()].sort((a, b) => a[0] - b[0]);
  for (const [pgno, data] of entries) {
    if (!Number.isInteger(pgno) || pgno < 1) throw new Error(`invalid page number ${pgno}`);
    if (data.length !== pageSize) {
      throw new Error(`page ${pgno} has ${data.length} bytes, expected ${pageSize}`);
    }
  }
  const total = DELTA_HEADER_BYTES + entries.length * (4 + pageSize) + CRC_BYTES;
  const out = Buffer.allocUnsafe(total);
  out.write(DELTA_MAGIC, 0, "ascii");
  out.writeUInt32LE(1, 8);
  out.writeUInt32LE(pageSize >>> 0, 12);
  out.writeUInt32LE(entries.length >>> 0, 16);
  out.writeUInt32LE(0, 20);
  out.writeBigUInt64LE(BigInt(dbSize), 24);
  let off = DELTA_HEADER_BYTES;
  for (const [pgno, data] of entries) {
    out.writeUInt32LE(pgno >>> 0, off);
    data.copy(out, off + 4, 0, pageSize);
    off += 4 + pageSize;
  }
  out.writeUInt32LE(crc32(out.subarray(0, off)), off);
  return out;
}

export function decodeDeltaSegment(buf: Buffer, expectedPageSize?: number): DecodedDelta {
  if (buf.length < DELTA_HEADER_BYTES + CRC_BYTES) throw new Error("delta segment too short");
  if (buf.toString("ascii", 0, 8) !== DELTA_MAGIC) throw new Error("bad delta magic");
  const version = buf.readUInt32LE(8);
  if (version !== 1) throw new Error(`unsupported delta version ${version}`);
  const pageSize = buf.readUInt32LE(12);
  const pageCount = buf.readUInt32LE(16);
  const dbSize = Number(buf.readBigUInt64LE(24));
  if (expectedPageSize !== undefined && pageSize !== expectedPageSize) {
    throw new Error(`delta page size ${pageSize} != expected ${expectedPageSize}`);
  }
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0) {
    throw new Error(`bad delta page size ${pageSize}`);
  }
  const expectedLength = DELTA_HEADER_BYTES + pageCount * (4 + pageSize) + CRC_BYTES;
  if (buf.length !== expectedLength) {
    throw new Error(`delta length ${buf.length} != expected ${expectedLength}`);
  }
  const storedCrc = buf.readUInt32LE(buf.length - CRC_BYTES);
  const calcCrc = crc32(buf.subarray(0, buf.length - CRC_BYTES));
  if (storedCrc !== calcCrc) throw new Error("delta crc32 mismatch");
  const pages = new Map<number, Buffer>();
  let off = DELTA_HEADER_BYTES;
  let prev = 0;
  for (let i = 0; i < pageCount; i++) {
    const pgno = buf.readUInt32LE(off);
    if (pgno <= prev) throw new Error(`delta pages not strictly sorted at ${pgno}`);
    prev = pgno;
    pages.set(pgno, Buffer.from(buf.subarray(off + 4, off + 4 + pageSize)));
    off += 4 + pageSize;
  }
  return { meta: { pageSize, pageCount, dbSize }, pages };
}

/**
 * Look up a single page in an encoded delta segment without decoding all pages.
 * Returns the page bytes or null. Throws on malformed header/CRC only when the
 * file is small enough to verify; the C VFS uses the same record layout.
 */
export function lookupDeltaPage(buf: Buffer, pgno: number, expectedPageSize?: number): Buffer | null {
  if (buf.length < DELTA_HEADER_BYTES + CRC_BYTES) throw new Error("delta segment too short");
  if (buf.toString("ascii", 0, 8) !== DELTA_MAGIC) throw new Error("bad delta magic");
  const pageSize = buf.readUInt32LE(12);
  if (expectedPageSize !== undefined && pageSize !== expectedPageSize) return null;
  const pageCount = buf.readUInt32LE(16);
  const recSize = 4 + pageSize;
  let lo = 0;
  let hi = pageCount - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const off = DELTA_HEADER_BYTES + mid * recSize;
    const p = buf.readUInt32LE(off);
    if (p === pgno) return buf.subarray(off + 4, off + 4 + pageSize);
    if (p < pgno) lo = mid + 1;
    else hi = mid - 1;
  }
  return null;
}

// ---------------------------------------------------------------------------
// Shard file encoding/decoding

export interface DecodedShard {
  pageSize: number;
  firstPgno: number;
  pageCount: number;
  pages: Buffer[];
}

export function encodeShardFile(firstPgno: number, pageSize: number, pages: Buffer[]): Buffer {
  for (const p of pages) {
    if (p.length !== pageSize) throw new Error(`shard page has ${p.length} bytes, expected ${pageSize}`);
  }
  const total = SHARD_HEADER_BYTES + pages.length * pageSize + CRC_BYTES;
  const out = Buffer.allocUnsafe(total);
  out.write(SHARD_MAGIC, 0, "ascii");
  out.writeUInt32LE(1, 8);
  out.writeUInt32LE(pageSize >>> 0, 12);
  out.writeUInt32LE(pages.length >>> 0, 16);
  out.writeUInt32LE(0, 20);
  out.writeBigUInt64LE(BigInt(firstPgno), 24);
  let off = SHARD_HEADER_BYTES;
  for (const p of pages) {
    p.copy(out, off, 0, pageSize);
    off += pageSize;
  }
  out.writeUInt32LE(crc32(out.subarray(0, off)), off);
  return out;
}

export function decodeShardFile(buf: Buffer, expectedPageSize?: number): DecodedShard {
  if (buf.length < SHARD_HEADER_BYTES + CRC_BYTES) throw new Error("shard file too short");
  if (buf.toString("ascii", 0, 8) !== SHARD_MAGIC) throw new Error("bad shard magic");
  const version = buf.readUInt32LE(8);
  if (version !== 1) throw new Error(`unsupported shard version ${version}`);
  const pageSize = buf.readUInt32LE(12);
  const pageCount = buf.readUInt32LE(16);
  const firstPgno = Number(buf.readBigUInt64LE(24));
  if (expectedPageSize !== undefined && pageSize !== expectedPageSize) {
    throw new Error(`shard page size ${pageSize} != expected ${expectedPageSize}`);
  }
  const expectedLength = SHARD_HEADER_BYTES + pageCount * pageSize + CRC_BYTES;
  if (buf.length !== expectedLength) {
    throw new Error(`shard length ${buf.length} != expected ${expectedLength}`);
  }
  const storedCrc = buf.readUInt32LE(buf.length - CRC_BYTES);
  const calcCrc = crc32(buf.subarray(0, buf.length - CRC_BYTES));
  if (storedCrc !== calcCrc) throw new Error("shard crc32 mismatch");
  const pages: Buffer[] = [];
  let off = SHARD_HEADER_BYTES;
  for (let i = 0; i < pageCount; i++) {
    pages.push(Buffer.from(buf.subarray(off, off + pageSize)));
    off += pageSize;
  }
  return { pageSize, firstPgno, pageCount, pages };
}

export function shardPageCount(shard: ShardRefLike): number {
  return shard.pages;
}

interface ShardRefLike {
  pages: number;
}
