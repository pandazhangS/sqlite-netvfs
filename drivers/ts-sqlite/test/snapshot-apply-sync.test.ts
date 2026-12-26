import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  listPatchFiles,
  localAlignMarkerPath,
  openOpenClawSnapshotApplyDatabaseSync,
  openSnapshotApplyDatabaseSync,
  type SnapshotApplySyncDatabase,
} from "../src/index.ts";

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

function quickCheck(file: string): string {
  const db = new DatabaseSync(file, { readOnly: true });
  try {
    const row = db.prepare("PRAGMA quick_check").get();
    return String((row as any)?.quick_check ?? Object.values(row ?? {})[0] ?? "");
  } finally {
    db.close();
  }
}

function snapshotRows(file: string, sql: string): any[] {
  const db = new DatabaseSync(file, { readOnly: true });
  try {
    return db.prepare(sql).all() as any[];
  } finally {
    db.close();
  }
}

function openDb(dir: string, name: string, extra: Record<string, any> = {}): SnapshotApplySyncDatabase {
  return openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, `${name}-local`, "hot.db"),
    fastLocalPath: true,
    durableDir: path.join(dir, `${name}-durable`),
    leaseTtlMs: 5000,
    tickIntervalMs: 10,
    autoStart: false,
    policy: {
      delta_flush_interval_ms: 20,
      max_delta_pages: 256,
      max_delta_bytes: 1024 * 1024,
      local_storage_limit_bytes: 64 * 1024 * 1024,
    },
    ...extra,
  });
}

test("SnapshotApplySync exposes DatabaseSync prepare/exec and restores on cold open", () => {
  const dir = tempDir("nv-snapsync-basic-");
  const durableDir = path.join(dir, "basic-durable");
  const db = openDb(dir, "basic");
  try {
    assert.equal(db.isOpen, true);
    assert.equal(db.restoreInfo.source, "empty");

    db.exec("CREATE TABLE sessions(id INTEGER PRIMARY KEY, title TEXT NOT NULL)");
    db.exec("CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER, body TEXT)");
    const insSession = db.prepare("INSERT INTO sessions(id, title) VALUES(?, ?)");
    insSession.run(1, "hello");
    const info = db.prepare("INSERT INTO messages(session_id, body) VALUES(?, ?)").run(1, "world");
    assert.equal(Number(info.changes), 1);
    db.exec("BEGIN IMMEDIATE");
    db.prepare("INSERT INTO messages(session_id, body) VALUES(?, ?)").run(1, "second");
    db.exec("COMMIT");
    db.flush();

    assert.ok(db.getState().seq >= 1, "state seq advanced after flush");
    assert.ok(listPatchFiles(db.patchesDir).length <= 1, "applied patches are pruned");
    assert.equal(quickCheck(db.snapshotPath), "ok");
    const rows = snapshotRows(db.snapshotPath, "SELECT body FROM messages ORDER BY id");
    assert.deepEqual(
      rows.map((r) => r.body),
      ["world", "second"],
    );
  } finally {
    db.close();
  }

  const restored = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "basic-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    assert.equal(restored.restoreInfo.source, "durable");
    assert.equal(restored.isOpen, true);
    const row = restored.prepare("SELECT body FROM messages ORDER BY id LIMIT 1").get() as any;
    assert.equal(row.body, "world");
    const all = restored.prepare("SELECT body FROM messages ORDER BY id").all() as any[];
    assert.deepEqual(
      all.map((r) => r.body),
      ["world", "second"],
    );
    const count = restored.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any;
    assert.equal(Number(count.n), 1);
    const stmt = restored.prepare("SELECT body FROM messages WHERE session_id = ?");
    assert.deepEqual(
      stmt.all(1).map((r: any) => r.body),
      ["world", "second"],
    );
  } finally {
    restored.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync replays a pending patch after a simulated crash before apply/state advance", () => {
  const dir = tempDir("nv-snapsync-recover-");
  const durableDir = path.join(dir, "recover-durable");
  const localPath = path.join(dir, "recover-local", "hot.db");
  const db = openSnapshotApplyDatabaseSync({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  let backupSnapshot: string;
  let backupState: string;
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO t(id, v) VALUES(1, 'one')").run();
    db.flush();
    const stateAfterFirst = db.getState();
    assert.ok(stateAfterFirst.seq >= 1);
    backupSnapshot = path.join(dir, "backup.db");
    backupState = path.join(dir, "backup-state.json");
    fs.copyFileSync(db.snapshotPath, backupSnapshot);
    fs.copyFileSync(db.statePath, backupState);

    db.prepare("INSERT INTO t(id, v) VALUES(2, 'two')").run();
    db.flush();
    assert.ok(db.getState().seq > stateAfterFirst.seq);
  } finally {
    db.close();
  }

  const patches = listPatchFiles(path.join(durableDir, "patches"));
  assert.equal(patches.length, 1, "only the latest applied patch is retained");
  assert.ok(patches[0].seq > JSON.parse(fs.readFileSync(backupState, "utf8")).seq);

  // Roll the durable snapshot back to the pre-patch image, keeping the newer patch file.
  fs.copyFileSync(backupSnapshot, path.join(durableDir, "snapshot.db"));
  fs.copyFileSync(backupState, path.join(durableDir, "state.json"));

  const recovered = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "recover-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    assert.equal(recovered.restoreInfo.source, "durable");
    assert.equal(recovered.restoreInfo.recovered_patches, 1);
    assert.ok(recovered.restoreInfo.recovered_pages > 0);
    const rows = recovered.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "one"],
        [2, "two"],
      ],
    );
    assert.equal(recovered.getState().seq, patches[0].seq);
    assert.equal(quickCheck(recovered.snapshotPath), "ok");
  } finally {
    recovered.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync enforces the single-writer lease and allows reopen after close", () => {
  const dir = tempDir("nv-snapsync-lease-");
  const durableDir = path.join(dir, "lease-durable");
  const first = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "lease-local-1", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    first.exec("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    first.flush();
    assert.throws(
      () =>
        openSnapshotApplyDatabaseSync({
          localPath: path.join(dir, "lease-local-2", "hot.db"),
          fastLocalPath: true,
          durableDir,
          leaseTtlMs: 5000,
          autoStart: false,
        }),
      (e: any) => e?.code === "ERR_LEASE_HELD",
    );
  } finally {
    first.close();
  }

  const second = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "lease-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    second.prepare("INSERT INTO t(id) VALUES(1)").run();
    second.flush();
    assert.equal(second.fenced, false);
    assert.equal(second.getState().seq >= 1, true);
    assert.equal(quickCheck(second.snapshotPath), "ok");
  } finally {
    second.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync records runtime ops, query plans and bottleneck attribution from sync queries", () => {
  const dir = tempDir("nv-snapsync-ops-");
  const durableDir = path.join(dir, "ops-durable");
  const exportPath = path.join(dir, "ops-summary.json");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "ops-local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: { dbPath: path.join(dir, "ops-local", "runtime-ops.db"), exportPath },
  });
  try {
    db.exec("CREATE TABLE sessions(id INTEGER PRIMARY KEY, agent TEXT, updated_at INTEGER, summary TEXT)");
    db.exec(
      "CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER, ts INTEGER, role TEXT, content TEXT)",
    );
    db.exec("CREATE INDEX idx_messages_session_ts ON messages(session_id, ts)");
    db.exec("BEGIN IMMEDIATE");
    const insSession = db.prepare("INSERT INTO sessions(id, agent, updated_at, summary) VALUES(?, ?, ?, ?)");
    const insMessage = db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)");
    for (let i = 1; i <= 20; i++) {
      insSession.run(i, `agent-${i % 4}`, 1000 + i, `summary ${i}`);
    }
    for (let m = 1; m <= 120; m++) {
      insMessage.run(
        (m % 20) + 1,
        2000 + m,
        m % 2 ? "user" : "assistant",
        `message body ${m} `.repeat(5),
      );
    }
    db.exec("COMMIT");
    db.flush();

    const recentSql = "SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20";
    const recent = db.prepare(recentSql).all() as any[];
    assert.equal(recent.length, 20);

    const msgSql = "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50";
    const history = db.prepare(msgSql).all(1) as any[];
    assert.ok(history.length > 0);

    const summary = db.runtimeOpsSummary();
    assert.ok(summary.ops.some((o) => o.op_name === "cold_start" && o.phase === "cold_start"));
    assert.ok(summary.cold_start.some((p) => p.phase === "lease_acquire"));
    assert.ok(summary.cold_start.some((p) => p.phase === "import_snapshot"));
    assert.ok(summary.ops.some((o) => o.op_name === "insert_session" && o.op_group === "turn_write"));
    assert.ok(summary.ops.some((o) => o.op_name === "insert_message"));
    assert.ok(summary.ops.some((o) => o.op_name === "patch_apply" && o.op_group === "maintenance"));
    assert.ok(summary.history_reads.some((o) => o.op_name === "query_recent_sessions"));
    assert.ok(summary.history_reads.some((o) => o.op_name === "query_session_last50"));
    assert.ok(summary.query_plans.length >= 2);
    const recentPlan = summary.query_plans.find((p) => p.sql_text === recentSql);
    assert.ok(recentPlan, "query plan recorded for recent sessions");
    assert.equal(recentPlan!.uses_index, 0, "ORDER BY updated_at without index is a scan");
    const msgPlan = summary.query_plans.find((p) => p.sql_text === msgSql);
    assert.ok(msgPlan);
    assert.equal(msgPlan!.uses_index, 1, "(session_id, ts) index requires table lookup for content");

    const recentCause = db.runtimeOpsRootCause("query_recent_sessions");
    assert.equal(recentCause.dominant, "sql_scan");
    const msgCause = db.runtimeOpsRootCause("query_session_last50");
    assert.equal(msgCause.dominant, "sql_table_lookup");
    const coldCause = db.runtimeOpsRootCause("cold_start");
    assert.ok(
      ["nfs_write", "metadata_rpc", "nfs_read", "local_io", "local_fsync", "verify_cpu"].includes(
        coldCause.dominant || "",
      ),
    );
  } finally {
    db.close();
  }

  assert.equal(fs.existsSync(exportPath), true, "summary exported on close");
  const exported = JSON.parse(fs.readFileSync(exportPath, "utf8"));
  const patchApply = exported.root_causes.find((r: any) => r.op_name === "patch_apply");
  assert.ok(patchApply);
  assert.ok(["nfs_write", "local_io", "metadata_rpc"].includes(patchApply.dominant));
  assert.ok(patchApply.breakdown.some((b: any) => b.bottleneck === "nfs_write" && b.pct > 0));
  removeDir(dir);
});

test("OpenClaw sync SnapshotApply adapter rejects unsupported storage and uses local WAL", () => {
  const dir = tempDir("nv-snapsync-adapter-");
  assert.throws(
    () =>
      openOpenClawSnapshotApplyDatabaseSync(
        path.join(dir, "local", "hot.db"),
        path.join(dir, "durable"),
        { storageKind: "unsupported", autoStart: false, leaseTtlMs: 5000 },
      ),
    /SSHFS/,
  );
  const db = openOpenClawSnapshotApplyDatabaseSync(
    path.join(dir, "local", "hot.db"),
    path.join(dir, "durable"),
    { storageKind: "shared_network", fastLocalPath: true, autoStart: false, leaseTtlMs: 5000, tickIntervalMs: 10 },
  );
  try {
    db.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO kv(k, v) VALUES('boot', 'ok')").run();
    const journal = db.prepare("PRAGMA journal_mode").get() as any;
    assert.equal(String(journal.journal_mode).toLowerCase(), "wal");
    db.flush();
    assert.equal(quickCheck(db.snapshotPath), "ok");
    const rows = snapshotRows(db.snapshotPath, "SELECT v FROM kv WHERE k = 'boot'");
    assert.equal(rows[0].v, "ok");
    assert.equal(db.fenced, false);
  } finally {
    db.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync defaults to direct SQLite on a local durable path", () => {
  const dir = tempDir("nv-snapsync-direct-");
  const localPath = path.join(dir, "local", "hot.db");
  const durableDir = path.join(dir, "durable");
  const db = openSnapshotApplyDatabaseSync({
    localPath,
    durableDir,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(db.mode, "direct");
    assert.equal(db.restoreInfo.mode, "direct");
    assert.equal(db.restoreInfo.source, "empty");
    assert.equal(fs.existsSync(path.dirname(localPath)), false, "local hot dir is untouched");
    assert.equal(fs.existsSync(db.patchesDir), false);
    assert.equal(fs.existsSync(db.statePath), false);
    assert.equal(fs.existsSync(path.join(durableDir, "owner.json")), false);
    assert.equal(fs.existsSync(db.snapshotPath), true, "database is written directly at durableDir/snapshot.db");

    const journal = db.prepare("PRAGMA journal_mode").get() as any;
    assert.equal(String(journal.journal_mode).toLowerCase(), "wal");
    db.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO kv(k, v) VALUES('boot', 'ok')").run();
    db.flush();
    assert.equal(quickCheck(db.snapshotPath), "ok");
    assert.deepEqual(
      snapshotRows(db.snapshotPath, "SELECT v FROM kv WHERE k = 'boot'").map((r) => r.v),
      ["ok"],
    );
    assert.equal(db.getState().seq, 0);
  } finally {
    db.close();
  }

  const restored = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "other", "hot.db"),
    durableDir,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(restored.mode, "direct");
    assert.equal(restored.restoreInfo.source, "durable");
    const row = restored.prepare("SELECT v FROM kv WHERE k = 'boot'").get() as any;
    assert.equal(row.v, "ok");
  } finally {
    restored.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync fastLocalPath keeps the local-hot layout on a local durable path", () => {
  const dir = tempDir("nv-snapsync-fastlocal-");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "local", "hot.db"),
    durableDir: path.join(dir, "durable"),
    fastLocalPath: true,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(db.mode, "snapshot-apply");
    assert.equal(db.restoreInfo.mode, "snapshot-apply");
    assert.equal(fs.existsSync(db.statePath), true);
    assert.equal(fs.existsSync(db.patchesDir), true);
  } finally {
    db.close();
  }
  removeDir(dir);
});

test("OpenClaw sync SnapshotApply adapter defaults to direct writes on a local durable path", () => {
  const dir = tempDir("nv-snapsync-adapter-direct-");
  const localPath = path.join(dir, "local", "hot.db");
  const durableDir = path.join(dir, "durable");
  const db = openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, {
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(db.mode, "direct");
    assert.equal(db.restoreInfo.mode, "direct");
    assert.equal(fs.existsSync(path.dirname(localPath)), false);
    db.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO kv(k, v) VALUES('a', '1')").run();
    db.flush();
    assert.equal(quickCheck(db.snapshotPath), "ok");
  } finally {
    db.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync cold restore preserves local file identity when the hot file exists", () => {
  const dir = tempDir("nv-snapsync-identity-");
  const localPath = path.join(dir, "identity-local", "hot.db");
  const durableDir = path.join(dir, "identity-durable");
  const open = () =>
    openSnapshotApplyDatabaseSync({
      localPath,
      fastLocalPath: true,
      durableDir,
      leaseTtlMs: 5000,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });

  const first = open();
  try {
    assert.equal(first.restoreInfo.source, "empty");
    first.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    first.prepare("INSERT INTO t(id, v) VALUES(1, 'kept')").run();
    first.flush();
  } finally {
    first.close();
  }
  const before = fs.statSync(localPath, { bigint: true });

  const second = open();
  try {
    assert.equal(second.restoreInfo.source, "durable");
    assert.equal(second.restoreInfo.local_identity_preserved, true);
    const row = second.prepare("SELECT v FROM t WHERE id = 1").get() as any;
    assert.equal(row.v, "kept");
    const during = fs.statSync(localPath, { bigint: true });
    assert.equal(during.dev, before.dev);
    assert.equal(during.ino, before.ino);
  } finally {
    second.close();
  }
  removeDir(dir);

  // A missing hot file still restores through the atomic path and reports replacement.
  const dir2 = tempDir("nv-snapsync-identity-new-");
  const localPath2 = path.join(dir2, "identity-local", "hot.db");
  const durableDir2 = path.join(dir2, "identity-durable");
  const seed = openSnapshotApplyDatabaseSync({
    localPath: localPath2,
    fastLocalPath: true,
    durableDir: durableDir2,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    seed.exec("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    seed.prepare("INSERT INTO t(id) VALUES(1)").run();
    seed.flush();
  } finally {
    seed.close();
  }
  removeDir(path.dirname(localPath2));
  const replaced = openSnapshotApplyDatabaseSync({
    localPath: localPath2,
    fastLocalPath: true,
    durableDir: durableDir2,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    assert.equal(replaced.restoreInfo.source, "durable");
    assert.equal(replaced.restoreInfo.local_identity_preserved, false);
    assert.equal(Number((replaced.prepare("SELECT COUNT(*) AS n FROM t").get() as any).n), 1);
  } finally {
    replaced.close();
  }
  removeDir(dir2);
});

test("SnapshotApplySync waits out another pod's force-deleted lease and takes over after expiry", () => {
  const dir = tempDir("nv-snapsync-lease-wait-");
  const durableDir = path.join(dir, "wait-durable");
  const seed = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "wait-local-1", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    seed.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    seed.prepare("INSERT INTO t(id, v) VALUES(1, 'seed')").run();
    seed.flush();
  } finally {
    seed.close();
  }

  const now = Date.now();
  fs.writeFileSync(
    path.join(durableDir, "owner.json"),
    JSON.stringify({
      token: "old-pod-token",
      epoch: 77,
      hostname: "old-openclaw-pod",
      pid: 1,
      boot_id: "old-boot",
      pid_ns: "pid:[4026539999]",
      acquired_at_ms: now,
      expires_at_ms: now + 200,
      ttl_ms: 10000,
    }),
  );

  const t0 = Date.now();
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "wait-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    leaseWaitMs: 3000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  const elapsed = Date.now() - t0;
  try {
    assert.ok(elapsed >= 150, `expected to wait for lease expiry, elapsed=${elapsed}ms`);
    assert.ok(elapsed < 2500, `lease wait took too long: ${elapsed}ms`);
    assert.equal(db.restoreInfo.source, "durable");
    const row = db.prepare("SELECT v FROM t WHERE id = 1").get() as any;
    assert.equal(row.v, "seed");
  } finally {
    db.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync fails fast when another pod keeps renewing its lease", () => {
  const dir = tempDir("nv-snapsync-lease-timeout-");
  const durableDir = path.join(dir, "timeout-durable");
  fs.mkdirSync(durableDir, { recursive: true });
  fs.writeFileSync(
    path.join(durableDir, "owner.json"),
    JSON.stringify({
      token: "live-other-pod-token",
      epoch: 5,
      hostname: "other-openclaw-pod",
      pid: 1,
      acquired_at_ms: Date.now(),
      expires_at_ms: Date.now() + 60000,
      ttl_ms: 60000,
    }),
  );
  const t0 = Date.now();
  assert.throws(
    () =>
      openSnapshotApplyDatabaseSync({
        localPath: path.join(dir, "timeout-local", "hot.db"),
        fastLocalPath: true,
        durableDir,
        leaseTtlMs: 5000,
        leaseWaitMs: 150,
        autoStart: false,
        runtimeOps: false,
        metrics: false,
      }),
    (e: any) => e?.code === "ERR_LEASE_HELD",
  );
  const elapsed = Date.now() - t0;
  assert.ok(elapsed >= 100 && elapsed < 2000, `expected bounded wait, elapsed=${elapsed}ms`);
  removeDir(dir);
});

test("SnapshotApplySync fences an open writer after force-deleting owner.json and leases", () => {
  const dir = tempDir("nv-snapsync-lease-delete-");
  const durableDir = path.join(dir, "delete-durable");
  const first = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "delete-local-1", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  let second: SnapshotApplySyncDatabase | undefined;
  try {
    first.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    first.prepare("INSERT INTO t(v) VALUES('before-delete')").run();
    first.flush();

    fs.rmSync(path.join(durableDir, "owner.json"), { force: true });
    fs.rmSync(path.join(durableDir, "leases"), { recursive: true, force: true });

    first.prepare("INSERT INTO t(v) VALUES('stale-write')").run();
    assert.throws(
      () => first.flush(),
      (e: any) => e?.code === "ERR_FENCED",
      "force-deleted lease must fence the old writer",
    );
    assert.equal(first.fenced, true);

    second = openSnapshotApplyDatabaseSync({
      localPath: path.join(dir, "delete-local-2", "hot.db"),
      fastLocalPath: true,
      durableDir,
      leaseTtlMs: 5000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });
    assert.equal(second.restoreInfo.source, "durable");
    second.prepare("INSERT INTO t(v) VALUES('from-new-owner')").run();
    second.flush();
    assert.equal(quickCheck(second.snapshotPath), "ok");

    const ownerBeforeClose = JSON.parse(
      fs.readFileSync(path.join(durableDir, "owner.json"), "utf8"),
    );
    assert.equal(ownerBeforeClose.pid, process.pid);
    first.close();
    assert.equal(
      fs.existsSync(path.join(durableDir, "owner.json")),
      true,
      "closing the fenced writer must not delete the new owner's lease",
    );
    const ownerAfterClose = JSON.parse(
      fs.readFileSync(path.join(durableDir, "owner.json"), "utf8"),
    );
    assert.equal(ownerAfterClose.token, ownerBeforeClose.token);
    assert.equal(ownerAfterClose.epoch, ownerBeforeClose.epoch);
  } finally {
    try {
      first.close();
    } catch {
      // already closed
    }
    second?.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync recovers after a same-host child process is SIGKILLed mid-write", async () => {
  const dir = tempDir("nv-snapsync-kill-");
  const durableDir = path.join(dir, "kill-durable");
  const localPath = path.join(dir, "kill-local", "hot.db");
  const childScript = path.join(dir, "holder.mjs");
  const moduleUrl = new URL("../src/index.ts", import.meta.url).href;
  fs.writeFileSync(
    childScript,
    `import { openSnapshotApplyDatabaseSync } from ${JSON.stringify(moduleUrl)};
const [localPath, durableDir] = process.argv.slice(2);
const db = openSnapshotApplyDatabaseSync({
  localPath,
  durableDir,
  fastLocalPath: true,
  autoStart: false,
  leaseTtlMs: 60000,
  leaseWaitMs: 0,
  runtimeOps: false,
  metrics: false,
});
db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
db.prepare("INSERT INTO t(v) VALUES('flushed-before-kill')").run();
db.flush();
db.prepare("INSERT INTO t(v) VALUES('unflushed-at-kill')").run();
console.log("READY");
setInterval(() => {}, 1000);
`,
  );

  const child = spawn(process.execPath, [childScript, localPath, durableDir], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr.on("data", (chunk) => {
    stderr += String(chunk);
  });
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`child did not become ready: ${stderr}`));
    }, 15000);
    let stdout = "";
    child.stdout.on("data", (chunk) => {
      stdout += String(chunk);
      if (stdout.includes("READY")) {
        clearTimeout(timer);
        resolve();
      }
    });
    child.once("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.once("exit", (code, signal) => {
      if (!stdout.includes("READY")) {
        clearTimeout(timer);
        reject(new Error(`child exited before READY code=${code} signal=${signal}: ${stderr}`));
      }
    });
  });

  const ownerBeforeKill = JSON.parse(fs.readFileSync(path.join(durableDir, "owner.json"), "utf8"));
  assert.equal(ownerBeforeKill.pid, child.pid);
  assert.equal(ownerBeforeKill.ttl_ms, 60000);
  child.kill("SIGKILL");
  await new Promise<void>((resolve) => child.once("exit", () => resolve()));

  const t0 = Date.now();
  const recovered = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "kill-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 60000,
    leaseWaitMs: 0,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  const elapsed = Date.now() - t0;
  try {
    assert.ok(elapsed < 2000, `dead same-host owner should be reclaimed immediately, elapsed=${elapsed}ms`);
    assert.equal(recovered.restoreInfo.source, "durable");
    const rows = recovered.prepare("SELECT v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => r.v),
      ["flushed-before-kill"],
    );
    assert.equal(quickCheck(recovered.snapshotPath), "ok");
  } finally {
    recovered.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync does not write an alignment marker after its lease was stolen", () => {
  const dir = tempDir("nv-snapsync-stolen-mark-");
  const localPath = path.join(dir, "stale-local", "hot.db");
  const durableDir = path.join(dir, "stale-durable");
  const open = (p: string) =>
    openSnapshotApplyDatabaseSync({
      localPath: p,
      fastLocalPath: true,
      durableDir,
      leaseTtlMs: 5000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });
  const seed = open(localPath);
  try {
    seed.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    seed.prepare("INSERT INTO t(id, v) VALUES(1, 'one')").run();
    seed.flush();
  } finally {
    seed.close();
  }

  const stale = open(localPath);
  assert.equal(stale.restoreInfo.restore_skipped, true);
  fs.rmSync(path.join(durableDir, "owner.json"), { force: true });
  fs.rmSync(path.join(durableDir, "leases"), { recursive: true, force: true });

  const other = open(path.join(dir, "other-local", "hot.db"));
  try {
    other.prepare("INSERT INTO t(id, v) VALUES(2, 'two')").run();
    other.flush();
  } finally {
    other.close();
  }
  try {
    stale.close();
  } catch {
    // a fenced flush during close is acceptable
  }
  assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), false, "stale writer must not record alignment");

  const recovered = open(localPath);
  try {
    assert.equal(recovered.restoreInfo.restore_skipped, undefined);
    assert.equal(recovered.restoreInfo.source, "durable");
    assert.ok(recovered.restoreInfo.bytes > 0);
    assert.deepEqual(
      (recovered.prepare("SELECT v FROM t ORDER BY id").all() as any[]).map((r) => r.v),
      ["one", "two"],
    );
  } finally {
    recovered.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync skips cold restore after a clean close and re-restores when local or durable state changes", () => {
  const dir = tempDir("nv-snapsync-align-");
  const localPath = path.join(dir, "align-local", "hot.db");
  const durableDir = path.join(dir, "align-durable");
  const open = () =>
    openSnapshotApplyDatabaseSync({
      localPath,
      fastLocalPath: true,
      durableDir,
      leaseTtlMs: 5000,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });

  const seed = open();
  try {
    seed.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    seed.prepare("INSERT INTO t(id, v) VALUES(1, 'base')").run();
    seed.flush();
  } finally {
    seed.close();
  }
  assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), true, "clean close records alignment marker");
  const before = fs.statSync(localPath, { bigint: true });

  const fast = open();
  try {
    assert.equal(fast.restoreInfo.restore_skipped, true);
    assert.equal(fast.restoreInfo.source, "durable");
    assert.equal(fast.restoreInfo.bytes, 0);
    assert.equal(fast.restoreInfo.local_identity_preserved, true);
    assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), false, "marker consumed on open");
    assert.deepEqual(
      (fast.prepare("SELECT v FROM t WHERE id = 1").all() as any[]).map((r) => r.v),
      ["base"],
    );
    const during = fs.statSync(localPath, { bigint: true });
    assert.equal(during.ino, before.ino);
  } finally {
    fast.close();
  }
  assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), true);

  // Local file changed outside the driver: marker is rejected, durable snapshot restores in place.
  const raw = new DatabaseSync(localPath);
  try {
    raw.exec("INSERT INTO t(id, v) VALUES(2, 'external')");
  } finally {
    raw.close();
  }
  const afterLocalEdit = open();
  try {
    assert.equal(afterLocalEdit.restoreInfo.restore_skipped, undefined);
    assert.equal(afterLocalEdit.restoreInfo.source, "durable");
    assert.ok(afterLocalEdit.restoreInfo.bytes > 0);
    assert.equal(afterLocalEdit.restoreInfo.local_identity_preserved, true);
    assert.deepEqual(
      (afterLocalEdit.prepare("SELECT v FROM t ORDER BY id").all() as any[]).map((r) => r.v),
      ["base"],
    );
  } finally {
    afterLocalEdit.close();
  }

  // Another pod publishes to durable: this pod's marker is stale and restore picks up the new data.
  const other = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "align-local-other", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    other.prepare("INSERT INTO t(id, v) VALUES(3, 'other')").run();
    other.flush();
  } finally {
    other.close();
  }
  const synced = open();
  try {
    assert.equal(synced.restoreInfo.restore_skipped, undefined);
    assert.equal(synced.restoreInfo.source, "durable");
    assert.ok(synced.restoreInfo.bytes > 0);
    assert.equal(synced.restoreInfo.local_identity_preserved, true);
    assert.deepEqual(
      (synced.prepare("SELECT v FROM t ORDER BY id").all() as any[]).map((r) => r.v),
      ["base", "other"],
    );
  } finally {
    synced.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync restores from durable when a reopened pod crashes before clean close", async () => {
  const dir = tempDir("nv-snapsync-crash-align-");
  const localPath = path.join(dir, "crash-local", "hot.db");
  const durableDir = path.join(dir, "crash-durable");
  const readyPath = path.join(dir, "child-ready");
  const childScript = path.join(dir, "holder.mjs");
  const moduleUrl = new URL("../src/index.ts", import.meta.url).href;

  const seed = openSnapshotApplyDatabaseSync({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    seed.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    seed.prepare("INSERT INTO t(id, v) VALUES(1, 'durable')").run();
    seed.flush();
  } finally {
    seed.close();
  }
  assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), true);

  fs.writeFileSync(
    childScript,
    `import fs from "node:fs";
import { openSnapshotApplyDatabaseSync } from ${JSON.stringify(moduleUrl)};
const [localPath, durableDir, readyPath] = process.argv.slice(2);
const db = openSnapshotApplyDatabaseSync({
  localPath,
  durableDir,
  fastLocalPath: true,
  autoStart: false,
  leaseTtlMs: 60000,
  leaseWaitMs: 0,
  runtimeOps: false,
  metrics: false,
});
db.prepare("INSERT INTO t(id, v) VALUES(2, 'unflushed-at-kill')").run();
fs.writeFileSync(readyPath, String(db.restoreInfo.restore_skipped));
setInterval(() => {}, 1000);
`,
  );

  const child = spawn(process.execPath, [childScript, localPath, durableDir, readyPath], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  child.stderr.on("data", (chunk) => {
    stderr += String(chunk);
  });
  const deadline = Date.now() + 15000;
  while (!fs.existsSync(readyPath)) {
    if (Date.now() > deadline) {
      child.kill();
      throw new Error(`child did not become ready: ${stderr}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert.equal(fs.readFileSync(readyPath, "utf8"), "true", "child consumed the clean-close marker");
  assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), false);
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("child exit timeout")), 5000);
    child.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
    child.kill("SIGKILL");
  });

  const t0 = Date.now();
  const recovered = openSnapshotApplyDatabaseSync({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 60000,
    leaseWaitMs: 0,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  const elapsed = Date.now() - t0;
  try {
    assert.ok(elapsed < 3000, `same-host dead owner reclaimed quickly, elapsed=${elapsed}ms`);
    assert.equal(recovered.restoreInfo.restore_skipped, undefined);
    assert.equal(recovered.restoreInfo.source, "durable");
    assert.ok(recovered.restoreInfo.bytes > 0);
    assert.equal(recovered.restoreInfo.local_identity_preserved, true);
    const rows = recovered.prepare("SELECT v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => r.v),
      ["durable"],
    );
  } finally {
    recovered.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync adopts durableDbPath state.db across repeated native/SnapshotApply switches", () => {
  const dir = tempDir("nv-snapsync-toggle-");
  const durableDir = path.join(dir, "pvc-state");
  fs.mkdirSync(durableDir, { recursive: true });
  const durableDb = path.join(durableDir, "state.db");
  const localPath = path.join(dir, "hot", "state.db");
  const nativeWrite = (journal: "DELETE" | "PERSIST", sql: string) => {
    const native = new DatabaseSync(durableDb);
    try {
      native.exec(`PRAGMA journal_mode=${journal}; PRAGMA synchronous=FULL;`);
      native.exec(sql);
    } finally {
      native.close();
    }
  };
  const openSidecar = () =>
    openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, {
      durableDbPath: "state.db",
      fastLocalPath: true,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });

  nativeWrite("DELETE", "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1, 'native-1');");

  let db = openSidecar();
  try {
    assert.equal(db.snapshotPath, durableDb);
    assert.equal(db.restoreInfo.source, "durable");
    assert.equal(db.restoreInfo.restore_skipped, undefined);
    assert.equal(db.getState().seq, 0);
    db.prepare("INSERT INTO t(id, v) VALUES(2, 'sidecar-1')").run();
    db.flush();
  } finally {
    db.close();
  }

  nativeWrite("PERSIST", "INSERT INTO t VALUES(3, 'native-2'); DELETE FROM t WHERE id = 2;");

  db = openSidecar();
  try {
    assert.equal(db.restoreInfo.source, "durable");
    assert.equal(fs.existsSync(`${durableDb}-journal`), false, "native journal sidecar cleaned on adoption");
    assert.equal(db.getState().db_size, fs.statSync(durableDb).size);
    const rows = db.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "native-1"],
        [3, "native-2"],
      ],
    );
    db.prepare("INSERT INTO t(id, v) VALUES(4, 'sidecar-2')").run();
    db.flush();
  } finally {
    db.close();
  }

  nativeWrite("DELETE", "INSERT INTO t VALUES(5, 'native-3')");

  db = openSidecar();
  try {
    assert.equal(db.restoreInfo.source, "durable");
    const rows = db.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "native-1"],
        [3, "native-2"],
        [4, "sidecar-2"],
        [5, "native-3"],
      ],
    );
    db.prepare("INSERT INTO t(id, v) VALUES(6, 'sidecar-3')").run();
    db.flush();
  } finally {
    db.close();
  }

  const final = new DatabaseSync(durableDb);
  try {
    assert.equal((final.prepare("PRAGMA integrity_check").get() as any).integrity_check, "ok");
    const rows = final.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "native-1"],
        [3, "native-2"],
        [4, "sidecar-2"],
        [5, "native-3"],
        [6, "sidecar-3"],
      ],
    );
  } finally {
    final.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync resyncs pages checkpointed out of the WAL before capture", () => {
  const dir = tempDir("nv-snapsync-resync-");
  const durableDir = path.join(dir, "resync-durable");
  const localPath = path.join(dir, "resync-local", "hot.db");
  const db = openSnapshotApplyDatabaseSync({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    tickIntervalMs: 10,
    autoStart: false,
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO t(v) VALUES(?)").run("before");
    db.flush();
    assert.ok(db.getState().seq >= 1);

    // A fast committed write gets checkpointed and its WAL truncated before
    // the publisher worker gets a capture tick. The local main DB has it.
    db.prepare("INSERT INTO t(v) VALUES(?)").run("checkpointed");
    db.exec("PRAGMA wal_checkpoint(TRUNCATE);");
    assert.equal(fs.existsSync(`${localPath}-wal`) ? fs.statSync(`${localPath}-wal`).size : 0, 0);
    db.flush();

    const rows = snapshotRows(db.snapshotPath, "SELECT v FROM t ORDER BY id");
    assert.deepEqual(rows.map((r) => r.v), ["before", "checkpointed"]);
    const stats = db.stats();
    assert.ok(stats.counters.resyncs >= 1, `resyncs=${stats.counters.resyncs}`);
    assert.equal(quickCheck(db.snapshotPath), "ok");
  } finally {
    db.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync resyncs VACUUM shrink after WAL reset", () => {
  const dir = tempDir("nv-snapsync-vacuum-");
  const durableDir = path.join(dir, "vacuum-durable");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "vacuum-local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    tickIntervalMs: 10,
    autoStart: false,
  });
  let sizeAfter = 0;
  try {
    db.exec("CREATE TABLE big(id INTEGER PRIMARY KEY, pad BLOB)");
    const ins = db.prepare("INSERT INTO big(pad) VALUES(?)");
    const buf = Buffer.alloc(2048, 7);
    for (let i = 0; i < 256; i++) ins.run(buf);
    db.flush();
    const sizeBefore = db.getState().db_size;
    assert.ok(sizeBefore > 256 * 1024, `sizeBefore=${sizeBefore}`);

    db.exec("DELETE FROM big");
    db.exec("VACUUM");
    db.exec("PRAGMA wal_checkpoint(TRUNCATE);");
    db.flush();
    const state = db.getState();
    sizeAfter = state.db_size;
    assert.ok(sizeAfter < sizeBefore, `expected shrink: before=${sizeBefore} after=${sizeAfter}`);
    assert.equal(fs.statSync(db.snapshotPath).size, sizeAfter);
    assert.equal(quickCheck(db.snapshotPath), "ok");
    assert.ok(db.stats().counters.resyncs >= 1);
  } finally {
    db.close();
  }
  assert.equal(sizeAfter > 0, true);
  removeDir(dir);
});

test("SnapshotApplySync checkpoints native WAL commits left after a killed writer on re-entry", () => {
  const dir = tempDir("nv-snapsync-native-wal-");
  const durableDir = path.join(dir, "pvc-state");
  fs.mkdirSync(durableDir, { recursive: true });
  const durableDb = path.join(durableDir, "state.db");
  const localPath = path.join(dir, "hot", "state.db");
  const seed = new DatabaseSync(durableDb);
  try {
    seed.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1, 'base'); PRAGMA journal_mode=WAL;");
  } finally {
    seed.close();
  }
  const childScript = path.join(dir, "native-wal-child.cjs");
  fs.writeFileSync(
    childScript,
    `const { DatabaseSync } = require("node:sqlite");
const db = new DatabaseSync(process.argv[2]);
db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;");
db.prepare("INSERT INTO t(id, v) VALUES(2, 'native-wal')").run();
process.kill(process.pid, "SIGKILL");
`,
  );
  spawnSync(process.execPath, [childScript, durableDb], { encoding: "utf8" });
  assert.equal(fs.existsSync(`${durableDb}-wal`), true, "killed native writer leaves a non-empty WAL");

  const db = openSnapshotApplyDatabaseSync({
    localPath,
    durableDir,
    durableDbPath: "state.db",
    fastLocalPath: true,
    leaseTtlMs: 300000,
    leaseWaitMs: 0,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    assert.equal(db.restoreInfo.source, "durable");
    assert.equal(fs.existsSync(`${durableDb}-wal`), false, "sidecar WAL cleaned after checkpoint");
    assert.equal(fs.existsSync(`${durableDb}-shm`), false, "sidecar SHM cleaned after checkpoint");
    assert.equal(db.getState().db_size, fs.statSync(durableDb).size);
    const rows = db.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "base"],
        [2, "native-wal"],
      ],
    );
    db.prepare("INSERT INTO t(id, v) VALUES(3, 'sidecar-after-wal')").run();
    db.flush();
  } finally {
    db.close();
  }
  const final = new DatabaseSync(durableDb);
  try {
    assert.equal((final.prepare("PRAGMA integrity_check").get() as any).integrity_check, "ok");
    const rows = final.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "base"],
        [2, "native-wal"],
        [3, "sidecar-after-wal"],
      ],
    );
  } finally {
    final.close();
  }
  removeDir(dir);
});

test("OpenClaw SnapshotApply adapter flushes and releases the lease on SIGTERM", async () => {
  const dir = tempDir("nv-snapsync-sigterm-");
  const durableDir = path.join(dir, "pvc-state");
  fs.mkdirSync(durableDir, { recursive: true });
  const durableDb = path.join(durableDir, "state.db");
  const localPath = path.join(dir, "hot", "state.db");
  const readyPath = path.join(dir, "child-ready");
  const childScript = path.join(dir, "sigterm-child.mjs");
  const moduleUrl = new URL("../src/index.ts", import.meta.url).href;
  fs.writeFileSync(
    childScript,
    `import fs from "node:fs";
import { openOpenClawSnapshotApplyDatabaseSync } from ${JSON.stringify(moduleUrl)};
const [localPath, durableDir, readyPath] = process.argv.slice(2);
const db = openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, {
  durableDbPath: "state.db",
  fastLocalPath: true,
  leaseTtlMs: 60000,
  leaseWaitMs: 0,
  autoStart: false,
  runtimeOps: false,
  metrics: false,
});
db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
db.prepare("INSERT INTO t(id, v) VALUES(1, 'on-sigterm')").run();
fs.writeFileSync(readyPath, "ready");
process.emit("SIGTERM");
setTimeout(() => process.exit(4), 2000);
`,
  );
  const child = spawn(process.execPath, [childScript, localPath, durableDir, readyPath], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  const exitPromise = new Promise<number | null>((resolve) => {
    child.once("exit", (code) => resolve(code));
  });
  let stderr = "";
  child.stderr.on("data", (chunk) => {
    stderr += String(chunk);
  });
  const deadline = Date.now() + 15000;
  while (!fs.existsSync(readyPath)) {
    if (Date.now() > deadline) {
      child.kill();
      throw new Error(`child did not become ready: ${stderr}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  const exitCode = await new Promise<number | null>((resolve, reject) => {
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error(`child did not exit after SIGTERM: ${stderr}`));
    }, 10000);
    exitPromise.then((code) => {
      clearTimeout(timer);
      resolve(code);
    });
  });
  assert.notEqual(exitCode, 4, "child must exit through the signal handler before the fallback timer");
  const db = new DatabaseSync(durableDb, { readOnly: true });
  try {
    const rows = db.prepare("SELECT v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(rows.map((r) => r.v), ["on-sigterm"]);
  } finally {
    db.close();
  }
  assert.equal(fs.existsSync(path.join(durableDir, "owner.json")), false, "clean close releases the lease");
  assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), true, "clean close records the alignment marker");
  assert.equal(listPatchFiles(path.join(durableDir, "patches")).some((p) => p.seq > 0), true);
  removeDir(dir);
});
