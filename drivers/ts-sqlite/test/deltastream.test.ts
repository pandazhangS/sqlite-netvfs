import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import { GroupCommitDatabase } from "../src/group-commit.ts";
import { DeltaStreamDatabase, openDeltaStreamDatabase } from "../src/deltastream/delta-stream.ts";
import {
  acquireLease,
  makeBaseManifest,
  pruneDurable,
  publishManifest,
  readLatestManifest,
  readOwner,
  releaseLease,
  writeCatalog,
  writeDeltaFile,
  writeShardFile,
} from "../src/deltastream/durable.ts";
import {
  applyVirtualPlanToHeatMap,
  buildVirtualShardPlan,
  scoreShard,
} from "../src/deltastream/prefetch.ts";
import { BoundedPageCache, RemotePageStore } from "../src/deltastream/shard-store.ts";
import {
  DEFAULT_POLICY,
  type Manifest,
  type PolicyConfig,
  type ShardHeat,
  type WindowRow,
} from "../src/deltastream/types.ts";
import {
  captureWalChanges,
  decodeDeltaSegment,
  decodeShardFile,
  emptyWalState,
  encodeDeltaSegment,
  encodeShardFile,
  resyncLocalDb,
  lookupDeltaPage,
} from "../src/deltastream/wal.ts";
import { recommendPolicy } from "../src/deltastream/metrics.ts";

function tempDir(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function removeDir(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // best effort on Windows when handles are still unwinding
  }
}

function bytesUnder(dir: string): number {
  let total = 0;
  const stack = [dir];
  while (stack.length) {
    const cur = stack.pop()!;
    let entries: fs.Dirent[] = [];
    try {
      entries = fs.readdirSync(cur, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const e of entries) {
      const p = path.join(cur, e.name);
      if (e.isDirectory()) stack.push(p);
      else if (e.isFile()) total += fs.statSync(p).size;
    }
  }
  return total;
}

function fileSize(p: string): number {
  try {
    return fs.statSync(p).size;
  } catch {
    return 0;
  }
}

function row(overrides: Partial<WindowRow> = {}): WindowRow {
  return {
    window_start_ms: 0,
    window_ms: 1000,
    commits: 0,
    commit_p50_ms: 0,
    commit_p95_ms: 0,
    commit_max_ms: 0,
    reads: 0,
    read_p95_ms: 0,
    session_opens: 0,
    session_hits: 0,
    session_misses: 0,
    open_p50_ms: 0,
    open_p95_ms: 0,
    cold_load_p50_ms: 0,
    shard_accesses: 0,
    shard_fetches: 0,
    shard_hits: 0,
    wal_lag_ms_max: 0,
    wal_lag_bytes_max: 0,
    pending_delta_bytes_max: 0,
    pending_uploads_max: 0,
    delta_flush_ms: 0,
    delta_bytes: 0,
    delta_chain_count: 0,
    snapshot_compaction_ms: 0,
    compacted_shards: 0,
    restore_ms: 0,
    restore_bytes: 0,
    db_bytes: 0,
    local_used_bytes: 0,
    local_limit_bytes: DEFAULT_POLICY.local_storage_limit_bytes,
    local_pressure: 0,
    rss_bytes: 0,
    preloaded_shards: 0,
    preloaded_bytes: 0,
    preload_wasted: 0,
    preload_used: 0,
    ...overrides,
  };
}

function heat(overrides: Partial<ShardHeat> = {}): ShardHeat {
  return {
    accesses: 0,
    reads: 0,
    writes: 0,
    fetches: 0,
    cache_hits: 0,
    bytes: 0,
    last_access_ms: 0,
    ...overrides,
  };
}

test("delta and shard binary codecs round-trip and reject corruption", () => {
  const p1 = crypto.randomBytes(4096);
  const p3 = crypto.randomBytes(4096);
  const pages = new Map<number, Buffer>([
    [3, p3],
    [1, p1],
  ]);
  const delta = encodeDeltaSegment(4096, 16384, pages);
  const decoded = decodeDeltaSegment(delta, 4096);
  assert.equal(decoded.meta.dbSize, 16384);
  assert.deepEqual([...decoded.pages.keys()], [1, 3]);
  assert.ok(decoded.pages.get(1)!.equals(p1));
  assert.ok(decoded.pages.get(3)!.equals(p3));
  assert.ok(lookupDeltaPage(delta, 3, 4096)!.equals(p3));
  assert.equal(lookupDeltaPage(delta, 2, 4096), null);
  assert.throws(() => decodeDeltaSegment(delta, 8192), /page size/);

  const badDelta = Buffer.from(delta);
  badDelta[badDelta.length - 5] ^= 0x40;
  assert.throws(() => decodeDeltaSegment(badDelta, 4096), /crc32/);

  const shard = encodeShardFile(65, 4096, [p1, p3]);
  const decodedShard = decodeShardFile(shard, 4096);
  assert.equal(decodedShard.firstPgno, 65);
  assert.equal(decodedShard.pageCount, 2);
  assert.ok(decodedShard.pages[0].equals(p1));
  const badShard = Buffer.from(shard);
  badShard[40] ^= 1;
  assert.throws(() => decodeShardFile(badShard, 4096), /crc32/);
});

test("local DB resync diffs changed pages and allows VACUUM shrink", async () => {
  const dir = tempDir("ds-resync-");
  const localPath = path.join(dir, "local.db");
  const snapshotPath = path.join(dir, "snapshot.db");
  const PS = 4096;
  try {
    const snapshot = Buffer.concat([
      Buffer.alloc(PS, 1),
      Buffer.alloc(PS, 2),
      Buffer.alloc(PS, 3),
      Buffer.alloc(PS, 4),
    ]);
    const header = Buffer.alloc(PS, 1);
    header.write("SQLite format 3\0", 0, "ascii");
    header.writeUInt16BE(PS, 16);
    const local = Buffer.concat([header, Buffer.alloc(PS, 22), Buffer.alloc(PS, 3)]);
    fs.writeFileSync(snapshotPath, snapshot);
    fs.writeFileSync(localPath, local);

    const rr = resyncLocalDb(localPath, snapshotPath, PS);
    assert.equal(rr.kind, "done");
    if (rr.kind === "done") {
      assert.equal(rr.dbSize, 3 * PS);
      assert.equal(rr.scannedPages, 3);
      assert.deepEqual([...rr.pages.keys()].sort(), [1, 2]);
    }
  } finally {
    removeDir(dir);
  }
});

test("WAL capture coalesces committed frames and ignores torn tails", async () => {
  const dir = tempDir("ds-wal-");
  const dbPath = path.join(dir, "wal.db");
  const db = new GroupCommitDatabase(dbPath, {
    windowMs: 1,
    maxBatch: 16,
    pragmas: {
      journalMode: "WAL",
      synchronous: "NORMAL",
      extra: ["PRAGMA wal_autocheckpoint = 0;"],
    },
  });
  try {
    db.driver.exec("CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT)");
    await Promise.all(
      Array.from({ length: 12 }, (_, i) => db.write((tx) => tx.run("INSERT INTO kv(v) VALUES(?)", `v${i}`))),
    );
    await db.flush();
    const walPath = `${dbPath}-wal`;
    assert.ok(fileSize(walPath) > 32, "WAL should contain frames");

    const copy = path.join(dir, "wal.copy");
    fs.copyFileSync(walPath, copy);
    const first = captureWalChanges(copy, emptyWalState(), { maxPages: 512 });
    assert.ok(first.commits >= 1);
    assert.ok(first.frames >= first.commits);
    assert.ok(first.pages.size > 0);
    assert.ok(first.dbSizeBytes >= 4096);
    assert.equal(first.chainReset, true);

    // A second read at the returned offset sees no new committed frames.
    const idle = captureWalChanges(copy, first.state, {});
    assert.equal(idle.commits, 0);
    assert.equal(idle.pages.size, 0);
    assert.equal(idle.chainReset, false);

    // Append a torn partial frame: only the already-committed prefix stays valid.
    fs.appendFileSync(copy, Buffer.from([0xde, 0xad, 0xbe, 0xef, 1, 2, 3]));
    const afterTorn = captureWalChanges(copy, first.state, {});
    assert.equal(afterTorn.commits, 0);
    assert.equal(afterTorn.pages.size, 0);
  } finally {
    await db.close();
    removeDir(dir);
  }
});

test("WAL capture consumes an oversized single transaction without stalling", async () => {
  const dir = tempDir("ds-wal-big-");
  const dbPath = path.join(dir, "big.db");
  const db = new GroupCommitDatabase(dbPath, {
    windowMs: 1,
    maxBatch: 16,
    pragmas: {
      journalMode: "WAL",
      synchronous: "NORMAL",
      extra: ["PRAGMA wal_autocheckpoint = 0;"],
    },
  });
  try {
    const payload = crypto.randomBytes(1200);
    // One transaction that alone touches far more pages than maxPages/maxBytes.
    await db.write((tx) => {
      tx.exec("CREATE TABLE big(id INTEGER PRIMARY KEY, v BLOB)");
      const stmt = tx.prepare("INSERT INTO big(v) VALUES(?)");
      for (let i = 0; i < 60; i++) stmt.run(payload);
    });
    await db.flush();
    const walCopy = path.join(dir, "wal.copy");
    fs.copyFileSync(`${dbPath}-wal`, walCopy);
    const res = captureWalChanges(walCopy, emptyWalState(), { maxPages: 2, maxBytes: 8192 });
    assert.ok(res.commits >= 1);
    assert.ok(res.dbSizeBytes > 0);
    assert.ok(res.pages.size >= 2, "oversized transaction must not be dropped");
    assert.equal(res.chainReset, true);
    const next = captureWalChanges(walCopy, res.state, { maxPages: 2, maxBytes: 8192 });
    assert.equal(next.commits, 0);
  } finally {
    await db.close();
    removeDir(dir);
  }
});

test("DeltaStream writes page deltas, restores a second instance, and records metrics", async () => {
  const dir = tempDir("ds-basic-");
  const local1 = path.join(dir, "hot1.db");
  const local2 = path.join(dir, "hot2.db");
  const durableDir = path.join(dir, "durable");
  let ds: DeltaStreamDatabase | null = null;
  try {
    ds = await openDeltaStreamDatabase({
      localPath: local1,
      durableDir,
      autoStart: false,
      policy: { delta_flush_interval_ms: 0, max_delta_pages: 128, pages_per_shard: 32 },
    });
    assert.equal(ds.restoreInfo.source, "empty");
    await ds.write((tx) => tx.exec("CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT NOT NULL)"));
    await Promise.all(
      Array.from({ length: 25 }, (_, i) => ds!.write((tx) => tx.run("INSERT INTO kv(id, v) VALUES(?, ?)", i, `v${i}`))),
    );
    await ds.flush();
    const st = ds.stats();
    assert.ok(st.counters.uploads >= 1, "expected at least one delta upload");
    assert.ok(st.counters.deltaBytesUploaded > 0);
    assert.ok(ds.getManifest().deltas.length >= 1);
    assert.ok(ds.getManifest().db_size > 0);
    assert.ok(fs.existsSync(path.join(durableDir, "LATEST")));
    await ds.close();
    ds = null;

    ds = await openDeltaStreamDatabase({
      localPath: local2,
      durableDir,
      autoStart: false,
      policy: { delta_flush_interval_ms: 0 },
    });
    assert.equal(ds.mode, "full");
    assert.equal(ds.restoreInfo.source, "durable");
    const rows = await ds.read((tx) => tx.all("SELECT id, v FROM kv ORDER BY id"));
    assert.equal(rows.length, 25);
    assert.equal(rows[0].v, "v0");
    assert.equal(rows[24].v, "v24");
    const integrity = ds.db.driver.prepare("PRAGMA integrity_check").get() as any;
    assert.equal(Object.values(integrity)[0], "ok");
    await ds.close();
    ds = null;
  } finally {
    if (ds) await ds.close().catch(() => undefined);
    removeDir(dir);
  }
});

test("incremental group commit batches commits and coalesces repeated page writes", async () => {
  const dir = tempDir("ds-gc-");
  const localPath = path.join(dir, "hot.db");
  const durableDir = path.join(dir, "durable");
  const ds = await openDeltaStreamDatabase({
    localPath,
    durableDir,
    autoStart: false,
    policy: { group_commit_window_ms: 5, group_commit_max_batch: 64, delta_flush_interval_ms: 0 },
  });
  try {
    await ds.write((tx) => tx.exec("CREATE TABLE hot(id INTEGER PRIMARY KEY, v TEXT)"));
    await ds.flush();
    const before = ds.db.stats();
    const payload = "x".repeat(256);
    await Promise.all(
      Array.from({ length: 48 }, (_, i) => ds.write((tx) => tx.run("INSERT INTO hot(v) VALUES(?)", payload + i))),
    );
    await ds.flush();
    const after = ds.db.stats();
    assert.equal(after.ops - before.ops, 48);
    assert.ok(
      after.batches - before.batches < 24,
      `expected batched commits, got ${after.batches - before.batches} batches for 48 writes`,
    );

    // Sequential commits inside one delta window reuse the same pages; the
    // staged delta keeps only the latest image per page.
    const cBefore = { ...ds.stats().counters };
    for (let i = 0; i < 12; i++) {
      await ds.write((tx) => tx.run("INSERT INTO hot(v) VALUES(?)", payload + i));
    }
    await ds.flush();
    const cAfter = ds.stats().counters;
    assert.ok(
      cAfter.walFramesCaptured - cBefore.walFramesCaptured >
        cAfter.deltaPagesUploaded - cBefore.deltaPagesUploaded,
      "repeated page images across commits should coalesce into fewer delta pages",
    );

    assert.equal(ds.db.windowMs, 5);
    assert.equal(ds.db.maxBatch, 64);
    ds.db.updateBatching({ windowMs: 1, maxBatch: 8 });
    assert.equal(ds.db.windowMs, 1);
    assert.equal(ds.db.maxBatch, 8);

    let insideCount = -1;
    const p1 = ds.write((tx) => tx.run("INSERT INTO hot(v) VALUES('exclusive-1')"));
    const ex = ds.db.exclusive(() => {
      insideCount = (ds.db.driver.prepare("SELECT COUNT(*) AS n FROM hot").get() as any).n;
    });
    const p2 = ds.write((tx) => tx.run("INSERT INTO hot(v) VALUES('exclusive-2')"));
    await Promise.all([p1, ex, p2]);
    assert.ok(insideCount >= 60, `queued writes should drain before exclusive callback, saw ${insideCount}`);
    await ds.flush();
    const finalCount = (ds.db.driver.prepare("SELECT COUNT(*) AS n FROM hot").get() as any).n;
    assert.equal(finalCount, 62);
  } finally {
    await ds.close();
    removeDir(dir);
  }
});

test("timed incremental group commit uploads fewer bytes and manifests than per-commit deltas", async () => {
  const dir = tempDir("ds-coalesce-");
  const work = async (
    name: string,
    policy: Partial<PolicyConfig>,
    perCommit: boolean,
  ): Promise<{ bytes: number; uploads: number; deltaBytes: number; manifests: number }> => {
    const localPath = path.join(dir, `${name}.db`);
    const durableDir = path.join(dir, `${name}-durable`);
    const ds = await openDeltaStreamDatabase({
      localPath,
      durableDir,
      autoStart: false,
      policy: { pages_per_shard: 8, delta_flush_interval_ms: 0, ...policy },
    });
    try {
      await ds.write((tx) => {
        tx.exec("CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER, body TEXT)");
        tx.exec("CREATE INDEX idx_messages_session ON messages(session_id)");
      });
      await ds.flush();
      await ds.compact();
      const bytesBefore = bytesUnder(durableDir);
      const uploadsBefore = ds.stats().counters.uploads;
      const deltaBytesBefore = ds.stats().counters.deltaBytesUploaded;
      const manifestBefore = ds.getManifest().revision;
      for (let round = 0; round < 4; round++) {
        if (perCommit) {
          for (let i = 0; i < 8; i++) {
            await ds.write((tx) =>
              tx.run(
                "INSERT INTO messages(session_id, body) VALUES(?, ?)",
                round % 2,
                `m-${round}-${i}-` + "y".repeat(512),
              ),
            );
            await ds.flush();
          }
        } else {
          const writes = Array.from({ length: 8 }, (_, i) =>
            ds.write((tx) =>
              tx.run("INSERT INTO messages(session_id, body) VALUES(?, ?)", round % 2, `m-${round}-${i}-` + "y".repeat(512)),
            ),
          );
          await Promise.all(writes);
          await ds.flush();
        }
      }
      const s = ds.stats();
      return {
        bytes: bytesUnder(durableDir) - bytesBefore,
        uploads: s.counters.uploads - uploadsBefore,
        deltaBytes: s.counters.deltaBytesUploaded - deltaBytesBefore,
        manifests: s.revision - manifestBefore,
      };
    } finally {
      await ds.close();
    }
  };

  try {
    const batched = await work(
      "batched",
      { group_commit_window_ms: 5, group_commit_max_batch: 64, delta_flush_interval_ms: 0 },
      false,
    );
    const perCommit = await work(
      "percommit",
      { group_commit_window_ms: 0, group_commit_max_batch: 1, delta_flush_interval_ms: 0 },
      true,
    );
    assert.ok(batched.uploads < perCommit.uploads, `${batched.uploads} !< ${perCommit.uploads}`);
    assert.ok(
      batched.bytes < perCommit.bytes * 0.75,
      `batched durable bytes ${batched.bytes} should be well below per-commit ${perCommit.bytes}`,
    );
    assert.ok(batched.manifests < perCommit.manifests);
  } finally {
    removeDir(dir);
  }
});

test("deltastream cuts durable write bytes versus periodic full snapshots on the same workload", async () => {
  const dir = tempDir("ds-wa-");
  try {
    const rounds = 5;
    const perRound = 8;
    const baselineRows = 220;
    const blob = crypto.randomBytes(4096);
    const small = "z".repeat(768);
    const schema = `
      CREATE TABLE events(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER, payload BLOB);
      CREATE INDEX idx_events_session ON events(session_id);
    `;
    const populate = (tx: any) => {
      const stmt = tx.prepare("INSERT INTO events(session_id, payload) VALUES(?, ?)");
      for (let i = 0; i < baselineRows; i++) stmt.run(i % 16, blob);
    };

    // 1) Previous design: local hot SQLite + periodic full snapshot to shared dir.
    const oldDbPath = path.join(dir, "old", "hot.db");
    const oldSnapDir = path.join(dir, "old", "snapshots");
    fs.mkdirSync(oldSnapDir, { recursive: true });
    const oldDb = new GroupCommitDatabase(oldDbPath, {
      windowMs: 5,
      maxBatch: 64,
      pragmas: {
        journalMode: "WAL",
        synchronous: "NORMAL",
        extra: ["PRAGMA wal_autocheckpoint = 0;"],
      },
    });
    let snapshotBytes = 0;
    let snapshots = 0;
    try {
      oldDb.driver.exec(schema);
      await oldDb.write(populate);
      await oldDb.flush();
      for (let round = 0; round < rounds; round++) {
        await Promise.all(
          Array.from({ length: perRound }, (_, i) =>
            oldDb.write((tx) => tx.run("INSERT INTO events(session_id, payload) VALUES(?, ?)", round, small + i)),
          ),
        );
        await oldDb.flush();
        const snapTmp = path.join(oldSnapDir, `.tmp-${round}.db`);
        const snapFinal = path.join(oldSnapDir, `snapshot-${round}.db`);
        // Separate read connection for online VACUUM INTO (matches bench snapshot worker).
        const { DatabaseSync } = await import("node:sqlite");
        const snapConn = new DatabaseSync(oldDbPath, { readOnly: true });
        try {
          snapConn.prepare("VACUUM INTO ?").run(snapTmp);
        } finally {
          snapConn.close();
        }
        fs.renameSync(snapTmp, snapFinal);
        snapshotBytes += fs.statSync(snapFinal).size;
        snapshots++;
      }
    } finally {
      await oldDb.close();
    }

    // 2) DeltaStream: local hot SQLite + page deltas + incremental manifest.
    const localPath = path.join(dir, "new", "hot.db");
    const durableDir = path.join(dir, "new", "durable");
    const ds = await openDeltaStreamDatabase({
      localPath,
      durableDir,
      autoStart: false,
      policy: {
        group_commit_window_ms: 5,
        group_commit_max_batch: 64,
        delta_flush_interval_ms: 50,
        pages_per_shard: 32,
      },
    });
    let deltaBytes = 0;
    let uploads = 0;
    let dbSize = 0;
    try {
      await ds.write((tx) => {
        tx.exec(schema);
      });
      await ds.write(populate);
      await ds.flush();
      await ds.compact();
      const durableBefore = bytesUnder(durableDir);
      const countersBefore = { ...ds.stats().counters };
      for (let round = 0; round < rounds; round++) {
        await Promise.all(
          Array.from({ length: perRound }, (_, i) =>
            ds.write((tx) => tx.run("INSERT INTO events(session_id, payload) VALUES(?, ?)", round, small + i)),
          ),
        );
        await ds.flush();
      }
      const c = ds.stats().counters;
      deltaBytes = bytesUnder(durableDir) - durableBefore;
      uploads = c.uploads - countersBefore.uploads;
      dbSize = ds.getManifest().db_size;
      const totalDeltaUploaded = c.deltaBytesUploaded - countersBefore.deltaBytesUploaded;
      assert.ok(totalDeltaUploaded > 0);
      assert.ok(deltaBytes >= totalDeltaUploaded);
    } finally {
      await ds.close();
    }

    assert.equal(snapshots, rounds);
    assert.ok(
      snapshotBytes / snapshots > 512 * 1024,
      `snapshot too small: ${snapshotBytes / snapshots}`,
    );
    assert.ok(dbSize > 512 * 1024, `deltastream DB too small: ${dbSize}`);
    assert.equal(uploads, rounds, "one timed delta segment per round in this workload");
    assert.ok(
      deltaBytes * 10 < snapshotBytes,
      `expected >=10x fewer durable bytes: delta=${deltaBytes} snapshot=${snapshotBytes}`,
    );
  } finally {
    removeDir(dir);
  }
});

test("checkpoint truncates the local WAL and subsequent deltas still restore cleanly", async () => {
  const dir = tempDir("ds-ckpt-");
  const local1 = path.join(dir, "hot1.db");
  const local2 = path.join(dir, "hot2.db");
  const durableDir = path.join(dir, "durable");
  let ds: DeltaStreamDatabase | null = null;
  try {
    ds = await openDeltaStreamDatabase({
      localPath: local1,
      durableDir,
      autoStart: false,
      policy: { delta_flush_interval_ms: 0 },
    });
    await ds.write((tx) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"));
    await ds.write((tx) => tx.run("INSERT INTO t(v) VALUES('before')"));
    await ds.flush();
    const walBefore = fileSize(`${local1}-wal`);
    assert.ok(walBefore > 0);
    await ds.checkpoint();
    assert.ok(ds.stats().counters.checkpoints >= 1);
    assert.equal(fs.existsSync(`${local1}-wal`) ? fileSize(`${local1}-wal`) : 0, 0);
    await ds.write((tx) => tx.run("INSERT INTO t(v) VALUES('after')"));
    await ds.flush();
    assert.ok(ds.stats().counters.uploads >= 2);
    await ds.close();
    ds = null;

    ds = await openDeltaStreamDatabase({
      localPath: local2,
      durableDir,
      autoStart: false,
      policy: { delta_flush_interval_ms: 0 },
    });
    const rows = await ds.read((tx) => tx.all("SELECT v FROM t ORDER BY id"));
    assert.deepEqual(rows.map((r: any) => r.v), ["before", "after"]);
    assert.equal(Object.values(ds.db.driver.prepare("PRAGMA integrity_check").get() as any)[0], "ok");
    await ds.close();
    ds = null;
  } finally {
    if (ds) await ds.close().catch(() => undefined);
    removeDir(dir);
  }
});

test("compaction folds deltas into base shards and reuses untouched shards", async () => {
  const dir = tempDir("ds-compact-");
  const localPath = path.join(dir, "hot.db");
  const durableDir = path.join(dir, "durable");
  let ds: DeltaStreamDatabase | null = null;
  try {
    ds = await openDeltaStreamDatabase({
      localPath,
      durableDir,
      autoStart: false,
      policy: { pages_per_shard: 8, delta_flush_interval_ms: 0 },
    });
    const blob = crypto.randomBytes(900);
    await ds.write((tx) => tx.exec("CREATE TABLE big(id INTEGER PRIMARY KEY AUTOINCREMENT, v BLOB)"));
    await ds.write((tx) => {
      const stmt = tx.prepare("INSERT INTO big(v) VALUES(?)");
      for (let i = 0; i < 120; i++) stmt.run(blob);
    });
    await ds.flush();
    const first = await ds.compact();
    assert.ok(first);
    const m1 = ds.getManifest();
    assert.equal(m1.deltas.length, 0);
    assert.ok(m1.shards.length >= 4, `expected multiple base shards, got ${m1.shards.length}`);
    const firstBytes = m1.shards.reduce((n, s) => n + s.bytes, 0);
    assert.ok(firstBytes > 64 * 1024);

    // Append to the tail only; untouched shards should keep their references.
    await ds.write((tx) => {
      const stmt = tx.prepare("INSERT INTO big(v) VALUES(?)");
      for (let i = 0; i < 3; i++) stmt.run(blob);
    });
    await ds.flush();
    const second = await ds.compact();
    assert.ok(second);
    const m2 = ds.getManifest();
    assert.ok(m2.generation > m1.generation);
    assert.equal(m2.deltas.length, 0);
    let sameRefs = 0;
    for (let i = 0; i < Math.min(m1.shards.length, m2.shards.length); i++) {
      if (m1.shards[i].sha256 === m2.shards[i].sha256) sameRefs++;
    }
    assert.ok(sameRefs >= m1.shards.length - 2, `expected most shards reused, only ${sameRefs} same`);
    assert.ok(
      second.bytes_uploaded * 2 < firstBytes,
      `compaction re-uploaded ${second.bytes_uploaded} of ${firstBytes}`,
    );
    await ds.close();
    ds = null;

    // Restore from the compacted base shards.
    const restored = await openDeltaStreamDatabase({
      localPath: path.join(dir, "restored.db"),
      durableDir,
      autoStart: false,
    });
    try {
      const n = (restored.db.driver.prepare("SELECT COUNT(*) AS n FROM big").get() as any).n;
      assert.equal(n, 123);
      assert.equal(Object.values(restored.db.driver.prepare("PRAGMA integrity_check").get() as any)[0], "ok");
      assert.equal(restored.getManifest().deltas.length, 0);
    } finally {
      await restored.close();
    }
  } finally {
    if (ds) await ds.close().catch(() => undefined);
    removeDir(dir);
  }
});

test("virtual shard planner classifies hot/cold tiers and respects prefetch budgets", () => {
  const now = Date.now();
  const pagesPerShard = 8;
  const pageSize = 4096;
  const bytes = 32 + pagesPerShard * pageSize + 4;
  const shardCount = 24;
  const shards = Array.from({ length: shardCount }, (_, i) => ({
    file: `shards/s-${String(i).padStart(4, "0")}.bin`,
    sha256: String(i).padStart(64, "0"),
    bytes,
    pages: pagesPerShard,
  }));
  const manifest = {
    db_size: shardCount * pagesPerShard * pageSize,
    page_size: pageSize,
    pages_per_shard: pagesPerShard,
    shards,
  };
  const heatMap = new Map<number, ShardHeat & { tier?: string }>();
  heatMap.set(0, heat({ accesses: 1, reads: 1, last_access_ms: now - 60_000 }));
  heatMap.set(3, heat({ accesses: 40, reads: 40, last_access_ms: now - 1000 }));
  heatMap.set(7, heat({ accesses: 25, writes: 25, last_access_ms: now - 1000 }));
  heatMap.set(12, heat({ accesses: 5, reads: 5, last_access_ms: now - 48 * 60 * 60 * 1000 }));
  const policy: PolicyConfig = {
    ...DEFAULT_POLICY,
    pages_per_shard: pagesPerShard,
    prefetch_max_shards: 8,
    prefetch_budget_bytes: bytes * 2,
    hot_tier_coverage: 0.8,
    cold_tier_after_ms: 6 * 60 * 60 * 1000,
  };
  const plan = buildVirtualShardPlan({ manifest: manifest as any, heat: heatMap, policy, now, pageSize });
  assert.equal(plan.total_shards, shardCount);
  assert.ok(plan.hot_shards.includes(0));
  assert.ok(plan.hot_shards.includes(3));
  assert.ok(plan.hot_shards.includes(7));
  assert.ok(plan.cold_shards.includes(12));
  assert.ok(plan.prefetch_shards[0].shard === 0, "shard 0 (schema/header) must prefetch first");
  assert.ok(plan.prefetch_shards.length <= 2);
  assert.ok(plan.prefetch_bytes <= policy.prefetch_budget_bytes);
  assert.ok(plan.hot_bytes > 0 && plan.cold_bytes > 0);

  applyVirtualPlanToHeatMap(heatMap, plan);
  assert.equal(heatMap.get(3)!.tier, "hot");
  assert.equal(heatMap.get(12)!.tier, "cold");

  // Writes are weighted 2x reads for the same access count.
  const readScore = scoreShard(5, bytes, pagesPerShard, heat({ reads: 10, accesses: 10, last_access_ms: now }), policy, now);
  const writeScore = scoreShard(5, bytes, pagesPerShard, heat({ writes: 10, accesses: 10, last_access_ms: now }), policy, now);
  assert.ok(writeScore.score > readScore.score);

  // Catalog surfaces hot and prefetch lines for the C shardvfs extension.
  const catalogPath = path.join(tempDir("ds-catalog-"), "hot.db.dscatalog");
  const durableDir = path.dirname(catalogPath);
  try {
    writeCatalog(catalogPath, {
      durableDir,
      manifest: {
        schema: 1,
        kind: "deltastream-manifest",
        revision: 1,
        generation: 1,
        epoch: 1,
        created_at: new Date().toISOString(),
        page_size: pageSize,
        pages_per_shard: pagesPerShard,
        db_size: manifest.db_size,
        shards,
        deltas: [],
        last_delta_seq: 0,
        prev_revision: null,
        prev_manifest: null,
        writer: { token: "t", hostname: "h", pid: 1 },
      },
      pageSize,
      pagesPerShard,
      cacheLimitBytes: 1024 * 1024,
      prefetchBudgetBytes: policy.prefetch_budget_bytes,
      prefetchShards: plan.prefetch_shards.map((p) => p.shard),
      hotShards: plan.hot_shards,
    });
    const text = fs.readFileSync(catalogPath, "utf8");
    assert.ok(text.startsWith("DSLT1\n"));
    assert.ok(text.includes("\nhot 3\n"));
    assert.ok(text.includes("\nprefetch 0\n"));
  } finally {
    removeDir(durableDir);
  }
});

test("bounded page cache evicts cold pages and remote store serves delta pages over base shards", async () => {
  const dir = tempDir("ds-cache-");
  const localPath = path.join(dir, "hot.db");
  const durableDir = path.join(dir, "durable");
  let ds: DeltaStreamDatabase | null = null;
  try {
    ds = await openDeltaStreamDatabase({
      localPath,
      durableDir,
      autoStart: false,
      policy: { pages_per_shard: 4, delta_flush_interval_ms: 0 },
    });
    const blob = crypto.randomBytes(700);
    await ds.write((tx) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v BLOB)"));
    await ds.write((tx) => {
      const stmt = tx.prepare("INSERT INTO t(v) VALUES(?)");
      for (let i = 0; i < 60; i++) stmt.run(blob);
    });
    await ds.flush();
    await ds.compact();
    const manifest = ds.getManifest();
    const pageSize = manifest.page_size;
    const dbPages = Math.ceil(manifest.db_size / pageSize);
    assert.ok(dbPages > 8, `need multiple pages, got ${dbPages}`);

    // Compare remote page reads with the restored database image.
    const restoredPath = path.join(dir, "restored.db");
    const { restoreDatabaseFromManifest } = await import("../src/deltastream/shard-store.ts");
    restoreDatabaseFromManifest({ durableDir, manifest, targetPath: restoredPath, verify: true });
    const raw = fs.readFileSync(restoredPath);
    const store = new RemotePageStore(durableDir, manifest);
    const cache = new BoundedPageCache(store, pageSize * 6);
    for (let p = 1; p <= Math.min(dbPages, 14); p++) {
      const page = cache.getPage(p)!;
      assert.ok(page, `page ${p}`);
      assert.ok(page.equals(raw.subarray((p - 1) * pageSize, p * pageSize)), `page ${p} mismatch`);
    }
    assert.ok(cache.stats.evictions > 0, "cache should evict beyond its capacity");
    assert.ok(cache.pages.size <= 6);
    assert.ok(cache.stats.misses > 0 && cache.stats.hits >= 0);

    const prefetchedPages = cache.prefetchShard(0);
    assert.ok(prefetchedPages > 0);
    assert.ok(cache.stats.prefetched_pages >= prefetchedPages);
    assert.equal(cache.markAllClean() >= 0, true);

    // New delta page should resolve from the delta segment before the base shard.
    await ds.write((tx) => tx.run("INSERT INTO t(v) VALUES(?)", Buffer.from("delta-tailed")));
    await ds.flush();
    const updated = ds.getManifest();
    assert.ok(updated.deltas.length > 0);
    const last = updated.deltas[updated.deltas.length - 1];
    const deltaBuf = fs.readFileSync(path.join(durableDir, last.file));
    const delta = decodeDeltaSegment(deltaBuf, pageSize);
    const updatedStore = new RemotePageStore(durableDir, updated);
    for (const [pgno, page] of delta.pages) {
      const res = updatedStore.readPageWithSource(pgno);
      assert.equal(res.source, "delta");
      assert.ok(res.page!.equals(page));
    }
    await ds.close();
    ds = null;
  } finally {
    if (ds) await ds.close().catch(() => undefined);
    removeDir(dir);
  }
});

test("adaptive policy couples batching to local budget and stays stable when idle", async () => {
  // Pure controller checks.
  const low = recommendPolicy(DEFAULT_POLICY, row({ commits: 20, local_used_bytes: 4 * 1024 * 1024 }));
  assert.ok(low.policy.group_commit_window_ms > DEFAULT_POLICY.group_commit_window_ms);
  assert.ok(low.policy.group_commit_max_batch > DEFAULT_POLICY.group_commit_max_batch);
  assert.ok(low.policy.delta_flush_interval_ms > DEFAULT_POLICY.delta_flush_interval_ms);
  assert.equal(low.actions.heavyBatching, true);

  const idle = recommendPolicy(DEFAULT_POLICY, row({ local_used_bytes: 1024 * 1024 }));
  assert.equal(idle.changes.length, 0, "idle windows must not creep thresholds upward");

  const high = recommendPolicy(
    DEFAULT_POLICY,
    row({ commits: 20, local_used_bytes: Math.floor(DEFAULT_POLICY.local_storage_limit_bytes * 0.86) }),
  );
  assert.ok(high.policy.group_commit_window_ms < DEFAULT_POLICY.group_commit_window_ms);
  assert.ok(high.policy.group_commit_max_batch < DEFAULT_POLICY.group_commit_max_batch);
  assert.equal(high.actions.flushNow, true);
  assert.equal(high.actions.trimCache, true);
  assert.equal(high.actions.checkpointNow, true);

  const critical = recommendPolicy(
    DEFAULT_POLICY,
    row({ commits: 5, local_used_bytes: Math.floor(DEFAULT_POLICY.local_storage_limit_bytes * 0.97) }),
  );
  assert.equal(critical.actions.backpressure, true);

  const wasted = recommendPolicy(DEFAULT_POLICY, row({ preloaded_shards: 12, preload_wasted: 9 }));
  assert.ok(wasted.policy.prefetch_budget_bytes < DEFAULT_POLICY.prefetch_budget_bytes);
  assert.ok(wasted.policy.prefetch_max_shards < DEFAULT_POLICY.prefetch_max_shards);

  const rss = recommendPolicy(DEFAULT_POLICY, row({ rss_bytes: DEFAULT_POLICY.rss_limit_bytes + 1024 }));
  assert.ok(rss.policy.cache_high_water_bytes < DEFAULT_POLICY.cache_high_water_bytes);
  assert.equal(rss.actions.trimCache, true);

  // Runtime application: policy is persisted, batching updated, metrics tables filled.
  const dir = tempDir("ds-policy-");
  let ds: DeltaStreamDatabase | null = null;
  try {
    ds = await openDeltaStreamDatabase({
      localPath: path.join(dir, "hot.db"),
      durableDir: path.join(dir, "durable"),
      autoStart: false,
      policy: {
        group_commit_window_ms: 1,
        group_commit_max_batch: 16,
        delta_flush_interval_ms: 100,
        local_storage_limit_bytes: 8 * 1024 * 1024,
      },
    });
    await ds.write((tx) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"));
    await ds.write((tx) => tx.run("INSERT INTO t(v) VALUES('a')"));
    await ds.flush();
    await ds.applyPolicyNow();
    const st = ds.stats();
    assert.ok(st.lastDecision);
    assert.ok(st.policy.group_commit_window_ms > 1, "policy should grow under low pressure + activity");
    assert.equal(ds.db.windowMs, st.policy.group_commit_window_ms);
    const policyRow = ds.metricsDb
      .prepare("SELECT config_json FROM deltastream_policy WHERE id = 1")
      .get() as any;
    assert.ok(policyRow, "policy row should be persisted");
    assert.equal(JSON.parse(policyRow.config_json).group_commit_max_batch, st.policy.group_commit_max_batch);
    const windowRows = ds.metricsDb
      .prepare("SELECT COUNT(*) AS n FROM deltastream_metrics_window")
      .get() as any;
    assert.ok(windowRows.n >= 1);
    await ds.close();
    ds = null;

    // Reopen: durable policy/metadata loads without failing.
    ds = await openDeltaStreamDatabase({
      localPath: path.join(dir, "hot2.db"),
      durableDir: path.join(dir, "durable"),
      autoStart: false,
    });
    assert.ok(ds.policy.group_commit_window_ms >= 1);
    await ds.close();
    ds = null;
  } finally {
    if (ds) await ds.close().catch(() => undefined);
    removeDir(dir);
  }
});

test("local storage pressure shrinks batching, checkpoints, and backpressures writes", async () => {
  const dir = tempDir("ds-pressure-");
  let ds: DeltaStreamDatabase | null = null;
  try {
    ds = await openDeltaStreamDatabase({
      localPath: path.join(dir, "hot.db"),
      durableDir: path.join(dir, "durable"),
      autoStart: false,
      policy: {
        local_storage_limit_bytes: 256 * 1024,
        local_high_water_ratio: 0.5,
        local_low_water_ratio: 0.25,
        group_commit_window_ms: 4,
        group_commit_max_batch: 32,
        delta_flush_interval_ms: 50,
      },
    });
    await ds.write((tx) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)"));
    await ds.write((tx) => {
      const stmt = tx.prepare("INSERT INTO t(v) VALUES(?)");
      const blob = crypto.randomBytes(1024);
      for (let i = 0; i < 400; i++) stmt.run(blob);
    });
    await ds.flush();
    await ds.applyPolicyNow();
    assert.ok(ds.usage.usedBytes > ds.usage.limitBytes, "test setup should exceed the local limit");
    assert.ok(ds.policy.group_commit_window_ms < 4, "high pressure must shrink batching");
    assert.ok(ds.policy.group_commit_max_batch < 32);
    assert.equal(ds.stats().lastDecision?.actions.trimCache, true);
    assert.equal(ds.backpressured, true);
    await assert.rejects(
      ds.write((tx) => tx.run("INSERT INTO t(v) VALUES('blocked')")),
      (err: any) => err.code === "ERR_LOCAL_STORAGE_LIMIT",
    );

    // Raising the budget releases backpressure and writes resume.
    ds.policy.local_storage_limit_bytes = 16 * 1024 * 1024;
    await ds.applyPolicyNow();
    assert.equal(ds.backpressured, false);
    await ds.write((tx) => tx.run("INSERT INTO t(v) VALUES('allowed')"));
    await ds.flush();
    const row = ds.db.driver.prepare("SELECT COUNT(*) AS n FROM t").get() as any;
    assert.equal(row.n, 401);
  } finally {
    if (ds) await ds.close().catch(() => undefined);
    removeDir(dir);
  }
});

test("lease fencing, manifest revisions, GC retention and corruption detection", async () => {
  const dir = tempDir("ds-durable-");
  try {
    const durable = path.join(dir, "durable");
    fs.mkdirSync(durable, { recursive: true });
    const lease1 = acquireLease(durable, { token: "w1", ttlMs: 5000 });
    assert.throws(
      () => acquireLease(durable, { token: "w2", ttlMs: 5000 }),
      (err: any) => err.code === "ERR_LEASE_HELD",
    );
    const lease2 = acquireLease(durable, { token: "w2", ttlMs: 5000, takeover: true });
    assert.ok(lease2.epoch > lease1.epoch);
    const stale = makeBaseManifest(lease1, 4096, 64, 1);
    assert.throws(
      () => publishManifest(durable, stale, lease1),
      (err: any) => err.code === "ERR_FENCED",
    );

    // Publish four revisions with distinct delta/shard files; GC keeps newest two.
    const filesByRev: Array<{ delta: string; shard: string }> = [];
    for (let rev = 1; rev <= 4; rev++) {
      const page = Buffer.alloc(4096, rev);
      const deltaBuf = encodeDeltaSegment(4096, 4096, new Map([[1, page]]));
      const delta = writeDeltaFile(durable, lease2.epoch, rev, deltaBuf, {
        pages: 1,
        commits: 1,
        db_size: 4096,
      });
      const shardBuf = encodeShardFile(1, 4096, [page]);
      const shard = writeShardFile(durable, shardBuf, 1);
      const manifest: Manifest = {
        ...makeBaseManifest(lease2, 4096, 64, rev),
        generation: rev,
        db_size: 4096,
        shards: [{ file: shard.file, sha256: shard.sha256, bytes: shard.bytes, pages: 1 }],
        deltas: [delta],
        last_delta_seq: rev,
        prev_revision: rev > 1 ? rev - 1 : null,
      };
      publishManifest(durable, manifest, lease2);
      filesByRev.push({ delta: delta.file, shard: shard.file });
    }
    const pruned = pruneDurable(durable, { keepRevisions: 2 });
    assert.ok(pruned.manifests >= 2);
    assert.ok(!fs.existsSync(path.join(durable, filesByRev[0].delta)));
    assert.ok(!fs.existsSync(path.join(durable, filesByRev[1].shard)));
    assert.ok(fs.existsSync(path.join(durable, filesByRev[2].delta)));
    assert.ok(fs.existsSync(path.join(durable, filesByRev[3].shard)));
    assert.equal(readLatestManifest(durable)!.manifest.revision, 4);
    releaseLease(durable, lease2);
    assert.equal(readOwner(durable), null);

    // Tampered delta is rejected by restore (sha/crc verification).
    const local1 = path.join(dir, "hot1.db");
    const durable2 = path.join(dir, "durable2");
    let ds = await openDeltaStreamDatabase({
      localPath: local1,
      durableDir: durable2,
      autoStart: false,
      policy: { delta_flush_interval_ms: 0 },
    });
    await ds.write((tx) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"));
    await ds.write((tx) => tx.run("INSERT INTO t(v) VALUES('safe')"));
    await ds.flush();
    const deltaEntry = ds.getManifest().deltas[0];
    await ds.close();
    const deltaPath = path.join(durable2, deltaEntry.file);
    const tampered = fs.readFileSync(deltaPath);
    tampered[tampered.length - 8] ^= 0xff;
    fs.writeFileSync(deltaPath, tampered);
    await assert.rejects(
      openDeltaStreamDatabase({
        localPath: path.join(dir, "hot2.db"),
        durableDir: durable2,
        autoStart: false,
      }),
      /sha256|crc|corrupt/i,
    );
  } finally {
    removeDir(dir);
  }
});

test(
  "sharded mode against the compiled shardvfs extension",
  { skip: !process.env.SHARDVFS_SO || !fs.existsSync(process.env.SHARDVFS_SO) },
  async () => {
    const dir = tempDir("ds-vfs-");
    let ds: DeltaStreamDatabase | null = null;
    try {
      ds = await openDeltaStreamDatabase({
        localPath: path.join(dir, "local", "hot.db"),
        durableDir: path.join(dir, "durable"),
        shardvfsSo: process.env.SHARDVFS_SO,
        mode: "sharded",
        autoStart: false,
        policy: { pages_per_shard: 8, cache_high_water_bytes: 64 * 1024, prefetch_budget_bytes: 64 * 1024 },
      });
      await ds.write((tx) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"));
      await ds.write((tx) => tx.run("INSERT INTO t(v) VALUES('sharded')"));
      await ds.flush();
      const rowCount = await ds.read((tx) => tx.get("SELECT COUNT(*) AS n FROM t"));
      assert.equal(rowCount.n, 1);
      assert.equal(ds.mode, "sharded");
    } finally {
      if (ds) await ds.close().catch(() => undefined);
      removeDir(dir);
    }
  },
);
