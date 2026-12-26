//! Line-delimited JSON control plane for the native publisher sidecar.
//!
//! Commands: status | ping | gate | flush | pause | resume | stop | drain
//! Transport: `tcp:host:port` (default `tcp:127.0.0.1:0`) or `unix:/path`
//! (supported on Unix targets). Every request gets one JSON line reply.
//! `stop` and `drain` reply only after the final WAL drain/flush and lease
//! release have completed.
//!
//! `ping` and `gate` never take the publisher lock. They read atomics updated
//! by the capture loop and stat the current WAL, so liveness and readiness
//! probes keep answering even when a capture/publish tick is stuck.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use serde::Serialize;
use serde_json::{json, Value};

use crate::lease::release_lease;
use crate::publisher::{FlushOutcome, PublishError, Publisher};
use crate::time::now_ms;
use crate::wal::WAL_HDR;

pub const DEFAULT_SYNC_STALL_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, Clone)]
pub struct DrainRequest {
    pub started_ms: u64,
    pub deadline_ms: u64,
    pub quiet_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DbFinishRecord {
    pub id: String,
    pub flushed: u64,
    pub last: Option<FlushOutcome>,
    pub seq: u64,
    pub db_size: u64,
    pub page_size: u32,
    pub updated_at: String,
    pub fenced: bool,
    pub released: bool,
    pub final_flush_ok: bool,
    pub error: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FinishRecord {
    pub flushed: u64,
    pub last: Option<FlushOutcome>,
    pub seq: u64,
    pub db_size: u64,
    pub page_size: u32,
    pub updated_at: String,
    pub fenced: bool,
    pub released: bool,
    pub final_flush_ok: bool,
    pub error: Option<Value>,
    pub databases: Vec<DbFinishRecord>,
}

#[derive(Default)]
struct ControlState {
    stop_requested: bool,
    drain: Option<DrainRequest>,
    finish: Option<FinishRecord>,
}

/// Per-database lock-free snapshot used by `ping`, `gate`, and HTTP probes.
pub struct DbGate {
    pub id: String,
    pub wal_path: PathBuf,
    pub cursor: AtomicU64,
    pub wal_salt: AtomicU64,
    pub pending_wal_hint: AtomicU64,
    pub staged_bytes: AtomicU64,
    pub seq: AtomicU64,
    pub db_size: AtomicU64,
    pub fenced: AtomicBool,
    pub paused: AtomicBool,
    pub unsynced_since_ms: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DbGateSnapshot {
    pub id: String,
    pub open: bool,
    pub reason: String,
    pub pending_bytes: u64,
    pub wal_unread_bytes: u64,
    pub staged_bytes: u64,
    pub unsynced_ms: u64,
    pub fenced: bool,
    pub paused: bool,
    pub seq: u64,
    pub db_size: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct GateSnapshot {
    pub open: bool,
    pub reason: String,
    pub pending_bytes: u64,
    pub wal_unread_bytes: u64,
    pub staged_bytes: u64,
    pub unsynced_ms: u64,
    pub timeout_ms: u64,
    pub fenced: bool,
    pub stopping: bool,
    pub databases: Vec<DbGateSnapshot>,
}

fn parse_salt_hex(hex: &str) -> Option<u64> {
    if hex.len() != 16 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(hex, 16).ok()
}

impl DbGate {
    fn new(id: &str, publisher: &Publisher) -> Arc<Self> {
        let gate = Arc::new(Self {
            id: id.to_string(),
            wal_path: publisher.wal_path.clone(),
            cursor: AtomicU64::new(WAL_HDR),
            wal_salt: AtomicU64::new(0),
            pending_wal_hint: AtomicU64::new(0),
            staged_bytes: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            db_size: AtomicU64::new(0),
            fenced: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            unsynced_since_ms: AtomicU64::new(0),
        });
        gate.record(publisher);
        gate
    }

    pub fn record(&self, publisher: &Publisher) {
        let cursor = publisher.wal_state.offset.max(WAL_HDR);
        self.cursor.store(cursor, Ordering::Relaxed);
        let salt = if publisher.wal_state.valid {
            parse_salt_hex(&publisher.wal_state.salt_hex).unwrap_or(0)
        } else {
            0
        };
        self.wal_salt.store(salt, Ordering::Relaxed);
        self.pending_wal_hint
            .store(publisher.pending_wal_bytes(), Ordering::Relaxed);
        let staged =
            publisher
                .staged_estimated_bytes()
                .saturating_add(if publisher.resync_pending {
                    publisher.page_size as u64
                } else {
                    0
                });
        self.staged_bytes.store(staged, Ordering::Relaxed);
        self.seq.store(publisher.state.seq, Ordering::Relaxed);
        self.db_size
            .store(publisher.state.db_size, Ordering::Relaxed);
        self.fenced.store(publisher.fenced, Ordering::Relaxed);
        self.paused.store(publisher.paused, Ordering::Relaxed);
    }

    fn live_wal_unread(&self) -> u64 {
        let cursor = self.cursor.load(Ordering::Relaxed);
        let stored_salt = self.wal_salt.load(Ordering::Relaxed);
        let mut live = 0u64;
        if let Ok(file) = fs::File::open(&self.wal_path) {
            if let Ok(meta) = file.metadata() {
                let prev = crate::wal::WalCaptureState {
                    valid: stored_salt != 0,
                    offset: cursor.max(WAL_HDR),
                    salt_hex: if stored_salt != 0 {
                        format!("{:016x}", stored_salt)
                    } else {
                        String::new()
                    },
                    ..Default::default()
                };
                let mut reader = &file;
                live = crate::wal::unread_wal_bytes(&mut reader, meta.len(), &prev);
            }
        }
        live.max(self.pending_wal_hint.load(Ordering::Relaxed))
    }

    pub fn snapshot(&self, now: u64, timeout_ms: u64) -> DbGateSnapshot {
        let wal_unread = self.live_wal_unread();
        let staged = self.staged_bytes.load(Ordering::Relaxed);
        let pending = wal_unread.saturating_add(staged);
        let fenced = self.fenced.load(Ordering::Relaxed);
        let paused = self.paused.load(Ordering::Relaxed);

        if pending == 0 {
            self.unsynced_since_ms.store(0, Ordering::Relaxed);
        }
        let mut since = self.unsynced_since_ms.load(Ordering::Relaxed);
        if pending > 0 && since == 0 {
            let desired = now.max(1);
            match self.unsynced_since_ms.compare_exchange(
                0,
                desired,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => since = desired,
                Err(current) => since = current,
            }
        }
        let elapsed = if pending > 0 && since > 0 {
            if now <= since {
                0
            } else {
                now - since
            }
        } else {
            0
        };
        let timed_out = timeout_ms > 0 && pending > 0 && since > 0 && elapsed >= timeout_ms;
        let reason = if fenced {
            "fenced"
        } else if timed_out {
            "sync_stalled"
        } else if pending > 0 {
            "pending"
        } else {
            "ok"
        };
        DbGateSnapshot {
            id: self.id.clone(),
            open: !fenced && !timed_out,
            reason: reason.to_string(),
            pending_bytes: pending,
            wal_unread_bytes: wal_unread,
            staged_bytes: staged,
            unsynced_ms: elapsed,
            fenced,
            paused,
            seq: self.seq.load(Ordering::Relaxed),
            db_size: self.db_size.load(Ordering::Relaxed),
        }
    }
}

pub struct ManagedDb {
    pub id: String,
    pub publisher: Publisher,
    pub gate: Arc<DbGate>,
}

pub struct Shared {
    pub dbs: Mutex<Vec<ManagedDb>>,
    pub auto: bool,
    pub finish_timeout_ms: u64,
    pub sync_stall_timeout_ms: u64,
    gate_dbs: Mutex<Vec<Arc<DbGate>>>,
    state: Mutex<ControlState>,
    state_cv: Condvar,
    finish_lock: Mutex<()>,
    pending_replies: Mutex<u32>,
    reply_cv: Condvar,
    stopping_flag: AtomicBool,
    draining_flag: AtomicBool,
    last_tick_ms: AtomicU64,
    started_ms: AtomicU64,
}

/// Keeps the run loop alive until the control reply for `stop`/`drain` has
/// been written and flushed to the client.
pub struct FinalReplyGuard<'a> {
    shared: &'a Shared,
}

impl Drop for FinalReplyGuard<'_> {
    fn drop(&mut self) {
        let mut pending = self
            .shared
            .pending_replies
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *pending = pending.saturating_sub(1);
        self.shared.reply_cv.notify_all();
    }
}

impl Shared {
    pub fn new(publisher: Publisher, auto: bool) -> Arc<Self> {
        Self::new_with_finish_timeout(publisher, auto, 5_000)
    }

    /// `finish_timeout_ms` budgets the time after draining for the final
    /// flush/reply/lease-release tail.
    pub fn new_with_finish_timeout(
        publisher: Publisher,
        auto: bool,
        finish_timeout_ms: u64,
    ) -> Arc<Self> {
        Self::new_single_with_timeout(
            publisher,
            auto,
            finish_timeout_ms,
            DEFAULT_SYNC_STALL_TIMEOUT_MS,
        )
    }

    pub fn new_single_with_timeout(
        publisher: Publisher,
        auto: bool,
        finish_timeout_ms: u64,
        sync_stall_timeout_ms: u64,
    ) -> Arc<Self> {
        Self::new_multi(
            vec![("main".to_string(), publisher)],
            auto,
            finish_timeout_ms,
            sync_stall_timeout_ms,
        )
    }

    pub fn new_multi(
        entries: Vec<(String, Publisher)>,
        auto: bool,
        finish_timeout_ms: u64,
        sync_stall_timeout_ms: u64,
    ) -> Arc<Self> {
        let now = now_ms();
        let mut managed = Vec::new();
        let mut gates = Vec::new();
        for (id, publisher) in entries {
            let gate = DbGate::new(&id, &publisher);
            gates.push(Arc::clone(&gate));
            managed.push(ManagedDb {
                id,
                publisher,
                gate,
            });
        }
        Arc::new(Self {
            dbs: Mutex::new(managed),
            auto,
            finish_timeout_ms: finish_timeout_ms.max(1),
            sync_stall_timeout_ms: sync_stall_timeout_ms.max(1),
            gate_dbs: Mutex::new(gates),
            state: Mutex::new(ControlState::default()),
            state_cv: Condvar::new(),
            finish_lock: Mutex::new(()),
            pending_replies: Mutex::new(0),
            reply_cv: Condvar::new(),
            stopping_flag: AtomicBool::new(false),
            draining_flag: AtomicBool::new(false),
            last_tick_ms: AtomicU64::new(now),
            started_ms: AtomicU64::new(now),
        })
    }

    pub fn add_db(
        &self,
        id: String,
        publisher: Publisher,
        _now: u64,
    ) -> Result<Arc<DbGate>, String> {
        let mut dbs = self.dbs.lock().unwrap_or_else(|e| e.into_inner());
        if dbs.iter().any(|entry| entry.id == id) {
            let _ = release_lease(&publisher.durable_dir, &publisher.lease);
            return Err(format!("database '{}' is already managed", id));
        }
        let gate = DbGate::new(&id, &publisher);
        self.gate_dbs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::clone(&gate));
        dbs.push(ManagedDb {
            id,
            publisher,
            gate: Arc::clone(&gate),
        });
        Ok(gate)
    }

    pub fn record_publisher(&self, gate: &DbGate, publisher: &Publisher) {
        gate.record(publisher);
    }

    pub fn db_gate_snapshot(&self, gate: &DbGate, now: u64) -> DbGateSnapshot {
        gate.snapshot(now, self.sync_stall_timeout_ms)
    }

    pub fn note_tick(&self, now: u64) {
        self.last_tick_ms.store(now, Ordering::Relaxed);
    }

    pub fn gate_snapshot(&self, now: u64) -> GateSnapshot {
        let gates: Vec<Arc<DbGate>> = self
            .gate_dbs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let databases: Vec<DbGateSnapshot> = gates
            .iter()
            .map(|gate| gate.snapshot(now, self.sync_stall_timeout_ms))
            .collect();
        let stopping = self.stopping_flag.load(Ordering::SeqCst);
        let pending_bytes = databases.iter().map(|db| db.pending_bytes).sum::<u64>();
        let wal_unread_bytes = databases.iter().map(|db| db.wal_unread_bytes).sum::<u64>();
        let staged_bytes = databases.iter().map(|db| db.staged_bytes).sum::<u64>();
        let unsynced_ms = databases.iter().map(|db| db.unsynced_ms).max().unwrap_or(0);
        let fenced = databases.iter().any(|db| db.fenced);
        let stalled = databases.iter().any(|db| db.reason == "sync_stalled");
        let open = !stopping && !databases.iter().any(|db| !db.open);
        let reason = if stopping {
            "stopping"
        } else if fenced {
            "fenced"
        } else if stalled {
            "sync_stalled"
        } else if pending_bytes > 0 {
            "pending"
        } else {
            "ok"
        };
        GateSnapshot {
            open,
            reason: reason.to_string(),
            pending_bytes,
            wal_unread_bytes,
            staged_bytes,
            unsynced_ms,
            timeout_ms: self.sync_stall_timeout_ms,
            fenced,
            stopping,
            databases,
        }
    }

    /// Evaluate the gate periodically in real time so the stall window keeps
    /// advancing even when no probe is in flight.
    pub fn spawn_gate_monitor(self: &Arc<Self>) {
        let shared = Arc::clone(self);
        std::thread::spawn(move || {
            while !shared.stopping_flag.load(Ordering::SeqCst) {
                let _ = shared.gate_snapshot(now_ms());
                std::thread::sleep(Duration::from_millis(50));
            }
        });
    }

    fn begin_final_reply(&self) -> FinalReplyGuard<'_> {
        let mut pending = self
            .pending_replies
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *pending += 1;
        FinalReplyGuard { shared: self }
    }

    /// Wait until every in-flight `stop`/`drain` reply has been sent.
    pub fn wait_for_final_replies(&self, timeout_ms: u64) -> bool {
        let pending = self
            .pending_replies
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (pending, _) = self
            .reply_cv
            .wait_timeout_while(pending, Duration::from_millis(timeout_ms.max(1)), |n| {
                *n > 0
            })
            .unwrap_or_else(|e| e.into_inner());
        *pending == 0
    }

    pub fn request_stop(&self) {
        self.stopping_flag.store(true, Ordering::SeqCst);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.stop_requested = true;
        self.state_cv.notify_all();
    }

    /// Wait up to `timeout_ms`; returns true when a stop was requested or the
    /// sidecar was already finalized.
    pub fn wait_for_stop(&self, timeout_ms: u64) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (state, _) = self
            .state_cv
            .wait_timeout_while(state, Duration::from_millis(timeout_ms), |s| {
                !s.stop_requested && s.finish.is_none()
            })
            .unwrap_or_else(|e| e.into_inner());
        state.stop_requested || state.finish.is_some()
    }

    /// Sleep until notified (stop, drain start, finalize) or timeout.
    pub fn wait_for_wake(&self, timeout_ms: u64) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let _ = self
            .state_cv
            .wait_timeout(state, Duration::from_millis(timeout_ms.max(1)))
            .unwrap_or_else(|e| e.into_inner());
    }

    pub fn is_stopping(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.stop_requested || state.finish.is_some()
    }

    pub fn is_stopping_atomic(&self) -> bool {
        self.stopping_flag.load(Ordering::SeqCst)
    }

    pub fn is_draining_atomic(&self) -> bool {
        self.draining_flag.load(Ordering::SeqCst)
    }

    /// Keep the publisher running for at most `timeout_ms` while the app
    /// finishes writing. Ends early once the WAL looks closed (absent or
    /// empty) and has shown no activity for `quiet_ms`.
    pub fn start_drain(
        &self,
        now: u64,
        timeout_ms: u64,
        quiet_ms: u64,
    ) -> Result<DrainRequest, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(rec) = &state.finish {
            return Err(format!("sidecar already finalized at seq={}", rec.seq));
        }
        if state.stop_requested {
            return Err("sidecar is already stopping".into());
        }
        if let Some(active) = &state.drain {
            return Err(format!(
                "drain already active (deadline_ms={}, quiet_ms={})",
                active.deadline_ms, active.quiet_ms
            ));
        }
        let request = DrainRequest {
            started_ms: now,
            deadline_ms: now.saturating_add(timeout_ms.max(1)),
            quiet_ms: quiet_ms.max(1),
        };
        state.drain = Some(request.clone());
        self.draining_flag.store(true, Ordering::SeqCst);
        self.state_cv.notify_all();
        Ok(request)
    }

    pub fn drain_request(&self) -> Option<DrainRequest> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain
            .clone()
    }

    pub fn is_draining(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain
            .is_some()
    }

    pub fn wait_finalized(&self, timeout_ms: u64) -> Option<FinishRecord> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (state, _) = self
            .state_cv
            .wait_timeout_while(state, Duration::from_millis(timeout_ms.max(1)), |s| {
                s.finish.is_none()
            })
            .unwrap_or_else(|e| e.into_inner());
        state.finish.clone()
    }

    /// Finalize exactly once: capture and flush every committed WAL frame,
    /// apply staged pages, then release the lease. The run loop and control
    /// threads may call this concurrently; only one performs the work.
    pub fn finalize(&self, now: u64) -> FinishRecord {
        let _finish_guard = self.finish_lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(record) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish
            .clone()
        {
            return record;
        }
        self.stopping_flag.store(true, Ordering::SeqCst);
        let mut records = Vec::new();
        {
            let mut dbs = self.dbs.lock().unwrap_or_else(|e| e.into_inner());
            for entry in dbs.iter_mut() {
                let (flushed, last, error) = match entry.publisher.drain_all_and_flush(now) {
                    Ok(outcome) => (outcome.flushed, outcome.last, None),
                    Err(e) => (0, None, Some(publish_error_json(&e))),
                };
                let released =
                    match release_lease(&entry.publisher.durable_dir, &entry.publisher.lease) {
                        Ok(()) => true,
                        Err(message) => {
                            eprintln!(
                                "{}",
                                json!({
                                    "event": "release_failed",
                                    "db": entry.id,
                                    "message": message,
                                })
                            );
                            false
                        }
                    };
                if let Some(err) = &error {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "final_flush_failed",
                            "db": entry.id,
                            "error": err,
                        })
                    );
                }
                self.record_publisher(&entry.gate, &entry.publisher);
                records.push(DbFinishRecord {
                    id: entry.id.clone(),
                    flushed,
                    last,
                    seq: entry.publisher.state.seq,
                    db_size: entry.publisher.state.db_size,
                    page_size: entry.publisher.state.page_size,
                    updated_at: entry.publisher.state.updated_at.clone(),
                    fenced: entry.publisher.fenced,
                    released,
                    final_flush_ok: error.is_none(),
                    error,
                });
            }
        }
        let single = records.len() == 1;
        let flushed = records.iter().map(|rec| rec.flushed).sum::<u64>();
        let last = if single {
            records[0].last.clone()
        } else {
            records.iter().rev().find_map(|rec| rec.last.clone())
        };
        let (seq, db_size, page_size, updated_at) = if single {
            let rec = &records[0];
            (rec.seq, rec.db_size, rec.page_size, rec.updated_at.clone())
        } else if let Some(rec) = records.last() {
            (rec.seq, rec.db_size, rec.page_size, rec.updated_at.clone())
        } else {
            (0, 0, 4096, String::new())
        };
        let fenced = records.iter().any(|rec| rec.fenced);
        let released = records.iter().all(|rec| rec.released);
        let final_flush_ok = records.iter().all(|rec| rec.final_flush_ok);
        let error = records.iter().find_map(|rec| rec.error.clone());
        let record = FinishRecord {
            flushed,
            last,
            seq,
            db_size,
            page_size,
            updated_at,
            fenced,
            released,
            final_flush_ok,
            error,
            databases: records,
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.finish = Some(record.clone());
        state.stop_requested = true;
        self.state_cv.notify_all();
        record
    }
}

fn publish_error_json(e: &PublishError) -> Value {
    let mut value = json!({
        "code": e.code,
        "message": e.message,
    });
    if let Some(reason) = &e.reason {
        value["reason"] = Value::String(reason.clone());
    }
    value
}

fn error_json(cmd: &str, e: &PublishError) -> String {
    let mut value = publish_error_json(e);
    value["ok"] = Value::Bool(false);
    value["cmd"] = Value::String(cmd.to_string());
    value.to_string()
}

fn bad_request(code: &str, message: &str) -> String {
    json!({"ok": false, "code": code, "message": message}).to_string()
}

fn finish_json(cmd: &str, record: &FinishRecord, now: u64) -> Value {
    let mut out = json!({
        "ok": true,
        "cmd": cmd,
        "flushed": record.flushed,
        "released": record.released,
        "final_flush_ok": record.final_flush_ok,
        "fenced": record.fenced,
        "state": {
            "seq": record.seq,
            "db_size": record.db_size,
            "page_size": record.page_size,
            "updated_at": record.updated_at,
        },
        "databases": record.databases,
        "now_ms": now,
    });
    if let Some(last) = &record.last {
        out["last"] = json!(last);
    }
    if let Some(err) = &record.error {
        out["error"] = err.clone();
    }
    out
}

fn value_u64(value: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(|v| v.as_u64()))
}

fn state_value(publisher: &Publisher) -> Value {
    json!({
        "seq": publisher.state.seq,
        "db_size": publisher.state.db_size,
        "page_size": publisher.state.page_size,
        "updated_at": publisher.state.updated_at,
    })
}

fn lock_dbs(shared: &Shared) -> std::sync::MutexGuard<'_, Vec<ManagedDb>> {
    shared.dbs.lock().unwrap_or_else(|e| e.into_inner())
}

/// Handle one request line. Returns the single-line JSON reply, whether the
/// caller should request process stop after writing the reply, and an optional
/// guard that delays run-loop exit until the reply is flushed.
pub fn handle_command<'a>(
    shared: &'a Shared,
    line: &str,
    now: u64,
) -> (String, bool, Option<FinalReplyGuard<'a>>) {
    let value: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => {
            return (
                bad_request("ERR_BAD_REQUEST", &format!("bad json: {}", e)),
                false,
                None,
            )
        }
    };
    let cmd = value
        .get("cmd")
        .or_else(|| value.get("command"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if cmd.is_empty() {
        return (bad_request("ERR_BAD_REQUEST", "missing cmd"), false, None);
    }
    match cmd.as_str() {
        "ping" => {
            let gate = shared.gate_snapshot(now);
            let last_tick = shared.last_tick_ms.load(Ordering::Relaxed);
            let started = shared.started_ms.load(Ordering::Relaxed);
            let out = json!({
                "ok": true,
                "cmd": "ping",
                "pid": std::process::id(),
                "now_ms": now,
                "uptime_ms": now.saturating_sub(started),
                "draining": shared.is_draining_atomic(),
                "heartbeat_ms": last_tick,
                "heartbeat_age_ms": now.saturating_sub(last_tick),
                "fenced": gate.fenced,
                "gate_open": gate.open,
                "gate": gate,
            });
            (out.to_string(), false, None)
        }
        "gate" => {
            let gate = shared.gate_snapshot(now);
            let out = json!({
                "ok": true,
                "cmd": "gate",
                "now_ms": now,
                "gate_open": gate.open,
                "fenced": gate.fenced,
                "pending_bytes": gate.pending_bytes,
                "gate": gate,
            });
            (out.to_string(), false, None)
        }
        "status" => {
            let draining = shared.is_draining_atomic();
            let mut database_values: Vec<Value> = Vec::new();
            let paused_all;
            {
                let dbs = lock_dbs(shared);
                paused_all = !dbs.is_empty() && dbs.iter().all(|entry| entry.publisher.paused);
                for entry in dbs.iter() {
                    shared.record_publisher(&entry.gate, &entry.publisher);
                    let db_gate = shared.db_gate_snapshot(&entry.gate, now);
                    let mut db_value = entry.publisher.status_json(now);
                    db_value["id"] = json!(entry.id);
                    db_value["wal_path"] = json!(entry.publisher.wal_path.display().to_string());
                    db_value["durable_dir"] =
                        json!(entry.publisher.durable_dir.display().to_string());
                    db_value["pending_bytes"] = json!(db_gate.pending_bytes);
                    db_value["wal_unread_bytes"] = json!(db_gate.wal_unread_bytes);
                    db_value["staged_bytes"] = json!(db_gate.staged_bytes);
                    db_value["gate"] = json!(db_gate);
                    database_values.push(db_value);
                }
            }
            let gate = shared.gate_snapshot(now);
            let single = database_values.len() == 1;
            let mut out = json!({
                "ok": true,
                "cmd": "status",
                "draining": draining,
                "db_count": database_values.len(),
                "gate": gate,
                "gate_open": gate.open,
                "databases": database_values,
            });
            if single {
                if let Value::Object(map) = &database_values[0] {
                    for (k, v) in map {
                        out[k] = v.clone();
                    }
                }
                out["gate"] = json!(gate);
                out["gate_open"] = json!(gate.open);
            } else {
                out["fenced"] = json!(gate.fenced);
                out["paused"] = json!(paused_all);
            }
            (out.to_string(), false, None)
        }
        "flush" => {
            let mut dbs = lock_dbs(shared);
            let count = dbs.len();
            let mut items = Vec::new();
            let mut total_flushed = 0u64;
            let mut first_error: Option<PublishError> = None;
            let mut single_error: Option<PublishError> = None;
            let mut last_state: Option<Value> = None;
            let mut last_counters: Option<Value> = None;
            let mut last_fenced = false;
            let mut last_outcome: Option<FlushOutcome> = None;
            for entry in dbs.iter_mut() {
                match entry.publisher.drain_all_and_flush(now) {
                    Ok(res) => {
                        total_flushed = total_flushed.saturating_add(res.flushed);
                        if let Some(last) = res.last.clone() {
                            last_outcome = Some(last);
                        }
                        last_state = Some(state_value(&entry.publisher));
                        last_counters = Some(json!(&entry.publisher.counters));
                        last_fenced = entry.publisher.fenced;
                        let mut item = json!({
                            "id": entry.id,
                            "ok": true,
                            "flushed": res.flushed,
                            "state": state_value(&entry.publisher),
                            "counters": &entry.publisher.counters,
                            "fenced": entry.publisher.fenced,
                        });
                        if let Some(last) = res.last {
                            item["last"] = json!(last);
                        }
                        items.push(item);
                    }
                    Err(e) => {
                        let mut item = json!({"id": entry.id, "ok": false});
                        item["code"] = json!(e.code);
                        item["message"] = json!(e.message);
                        if let Some(reason) = &e.reason {
                            item["reason"] = json!(reason);
                        }
                        items.push(item);
                        if first_error.is_none() {
                            first_error = Some(e.clone());
                            if count == 1 {
                                single_error = Some(e.clone());
                            }
                        }
                    }
                }
                shared.record_publisher(&entry.gate, &entry.publisher);
            }
            let gate = shared.gate_snapshot(now);
            drop(dbs);
            if let Some(e) = single_error {
                return (error_json("flush", &e), false, None);
            }
            if count == 1 {
                let mut out = json!({
                    "ok": true,
                    "cmd": "flush",
                    "flushed": total_flushed,
                    "state": last_state,
                    "counters": last_counters,
                    "fenced": last_fenced,
                    "gate": gate,
                    "gate_open": gate.open,
                    "databases": items,
                });
                if let Some(last) = last_outcome {
                    out["last"] = json!(last);
                }
                return (out.to_string(), false, None);
            }
            if let Some(err) = first_error {
                let out = json!({
                    "ok": false,
                    "cmd": "flush",
                    "flushed": total_flushed,
                    "error": publish_error_json(&err),
                    "gate": gate,
                    "gate_open": gate.open,
                    "databases": items,
                });
                return (out.to_string(), false, None);
            }
            let out = json!({
                "ok": true,
                "cmd": "flush",
                "flushed": total_flushed,
                "gate": gate,
                "gate_open": gate.open,
                "databases": items,
            });
            (out.to_string(), false, None)
        }
        "pause" | "resume" => {
            let pause = cmd == "pause";
            let mut dbs = lock_dbs(shared);
            let count = dbs.len();
            let mut items = Vec::new();
            for entry in dbs.iter_mut() {
                if pause {
                    entry.publisher.pause();
                } else {
                    entry.publisher.resume();
                }
                shared.record_publisher(&entry.gate, &entry.publisher);
                items.push(json!({
                    "id": entry.id,
                    "paused": entry.publisher.paused,
                    "state": state_value(&entry.publisher),
                }));
            }
            let gate = shared.gate_snapshot(now);
            drop(dbs);
            let mut out = json!({
                "ok": true,
                "cmd": cmd,
                "paused": pause,
                "gate": gate,
                "gate_open": gate.open,
                "databases": items,
            });
            if count == 1 {
                out["state"] = items[0]["state"].clone();
            }
            (out.to_string(), false, None)
        }
        "stop" => {
            let reply_guard = shared.begin_final_reply();
            shared.request_stop();
            let record = shared.finalize(now);
            (
                finish_json("stop", &record, now).to_string(),
                true,
                Some(reply_guard),
            )
        }
        "drain" => {
            let timeout_ms = value_u64(&value, &["timeout_ms", "timeoutMs"])
                .unwrap_or(15_000)
                .max(1);
            let quiet_ms = value_u64(&value, &["quiet_ms", "quietMs"])
                .unwrap_or(1_000)
                .max(1);
            let reply_guard = shared.begin_final_reply();
            match shared.start_drain(now, timeout_ms, quiet_ms) {
                Err(message) => {
                    drop(reply_guard);
                    (bad_request("ERR_DRAIN", &message), false, None)
                }
                Ok(_) => match shared
                    .wait_finalized(timeout_ms.saturating_add(shared.finish_timeout_ms))
                {
                    Some(record) => {
                        let mut out = finish_json("drain", &record, now_ms());
                        out["timeout_ms"] = json!(timeout_ms);
                        out["quiet_ms"] = json!(quiet_ms);
                        out["finish_timeout_ms"] = json!(shared.finish_timeout_ms);
                        (out.to_string(), true, Some(reply_guard))
                    }
                    None => (
                        bad_request(
                            "ERR_DRAIN_TIMEOUT",
                            "drain did not finalize before the control timeout",
                        ),
                        false,
                        Some(reply_guard),
                    ),
                },
            }
        }
        other => (
            bad_request("ERR_BAD_COMMAND", &format!("unknown command: {}", other)),
            false,
            None,
        ),
    }
}

enum ControlAddr {
    Tcp(String),
    #[cfg(unix)]
    Unix(String),
}

fn parse_control_addr(spec: &str) -> Result<ControlAddr, String> {
    let spec = spec.trim();
    if let Some(rest) = spec.strip_prefix("tcp:") {
        return Ok(ControlAddr::Tcp(rest.to_string()));
    }
    #[cfg(unix)]
    if let Some(rest) = spec.strip_prefix("unix:") {
        if rest.is_empty() {
            return Err("unix control address needs a path".into());
        }
        return Ok(ControlAddr::Unix(rest.to_string()));
    }
    if spec.starts_with("unix:") {
        return Err("unix sockets are not supported on this platform".into());
    }
    // Bare host:port is treated as TCP.
    if spec.contains(':') {
        return Ok(ControlAddr::Tcp(spec.to_string()));
    }
    Err(format!(
        "unsupported control address '{}': use tcp:host:port or unix:/path",
        spec
    ))
}

fn handle_stream<R: BufRead, W: Write>(reader: &mut R, writer: &mut W, shared: &Arc<Shared>) {
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (reply, stop_after, reply_guard) = handle_command(shared, trimmed, now_ms());
        let written = writer.write_all(reply.as_bytes()).is_ok()
            && writer.write_all(b"\n").is_ok()
            && writer.flush().is_ok();
        // Release the run loop only after the reply reached the client.
        drop(reply_guard);
        if !written {
            break;
        }
        if stop_after {
            shared.request_stop();
            break;
        }
    }
}

/// Start the control listener in a background thread. Returns the bound
/// endpoint string (for example `tcp:127.0.0.1:41234` or `unix:/path`).
pub fn start_control_server(shared: &Arc<Shared>, spec: &str) -> Result<String, String> {
    match parse_control_addr(spec)? {
        ControlAddr::Tcp(addr) => {
            let listener = std::net::TcpListener::bind(&addr)
                .map_err(|e| format!("bind tcp:{}: {}", addr, e))?;
            let local = listener
                .local_addr()
                .map_err(|e| format!("tcp local_addr: {}", e))?;
            let endpoint = format!("tcp:{}", local);
            let shared = Arc::clone(shared);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let stream = match stream {
                        Ok(s) => s,
                        Err(_) => continue,
                    };
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        let Ok(writer) = stream.try_clone() else {
                            return;
                        };
                        let mut reader = BufReader::new(stream);
                        let mut writer = writer;
                        handle_stream(&mut reader, &mut writer, &shared);
                    });
                }
            });
            Ok(endpoint)
        }
        #[cfg(unix)]
        ControlAddr::Unix(path) => {
            use std::os::unix::net::UnixListener;
            let p = std::path::Path::new(&path);
            if p.exists() {
                let _ = std::fs::remove_file(p);
            }
            if let Some(parent) = p.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)
                        .map_err(|e| format!("mkdir {}: {}", parent.display(), e))?;
                }
            }
            let listener =
                UnixListener::bind(p).map_err(|e| format!("bind unix:{}: {}", path, e))?;
            let endpoint = format!("unix:{}", path);
            let shared = Arc::clone(shared);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let stream = match stream {
                        Ok(s) => s,
                        Err(_) => continue,
                    };
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        let Ok(writer) = stream.try_clone() else {
                            return;
                        };
                        let mut reader = BufReader::new(stream);
                        let mut writer = writer;
                        handle_stream(&mut reader, &mut writer, &shared);
                    });
                }
            });
            Ok(endpoint)
        }
    }
}

fn handle_gate_http(mut stream: TcpStream, shared: &Arc<Shared>) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(1000)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(1000)));
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        if buf.len() > 8192 {
            break;
        }
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    let request = String::from_utf8_lossy(&buf);
    let first = request.lines().next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    let path = target.split('?').next().unwrap_or(target);
    let (status, body) = match (method, path) {
        ("GET" | "HEAD", "/live" | "/livez" | "/healthz" | "/healthz/live") => (
            200,
            json!({
                "ok": true,
                "pid": std::process::id(),
                "now_ms": now_ms(),
                "live": true,
            }),
        ),
        ("GET" | "HEAD", "/ready" | "/readyz" | "/healthz/ready") => {
            let gate = shared.gate_snapshot(now_ms());
            let status = if gate.open { 200 } else { 503 };
            (
                status,
                json!({
                    "ok": gate.open,
                    "ready": gate.open,
                    "now_ms": now_ms(),
                    "gate": gate,
                }),
            )
        }
        _ => (
            404,
            json!({
                "ok": false,
                "error": "not found",
            }),
        ),
    };
    let body_text = body.to_string();
    let status_text = match status {
        200 => "200 OK",
        503 => "503 Service Unavailable",
        404 => "404 Not Found",
        _ => "500 Internal Server Error",
    };
    let head_only = method == "HEAD";
    let mut response = format!(
        "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        status_text,
        body_text.len()
    )
    .into_bytes();
    if !head_only {
        response.extend_from_slice(body_text.as_bytes());
    }
    stream.write_all(&response)?;
    let _ = stream.flush();
    Ok(())
}

/// Start the HTTP readiness/liveness probe listener (for example
/// `127.0.0.1:9464` or `0.0.0.0:9464`). `/ready` returns 200/503 from the
/// lock-free gate; `/live` returns 200 while this process can answer.
pub fn start_gate_http(shared: &Arc<Shared>, spec: &str) -> Result<String, String> {
    let raw = spec.trim();
    let raw = raw.strip_prefix("http://").unwrap_or(raw);
    let raw = raw.strip_prefix("tcp:").unwrap_or(raw);
    let addr = if let Some(port) = raw.strip_prefix(':') {
        format!("0.0.0.0:{}", port)
    } else {
        raw.to_string()
    };
    let listener = TcpListener::bind(&addr).map_err(|e| format!("bind gate {}: {}", addr, e))?;
    let local = listener
        .local_addr()
        .map_err(|e| format!("gate local_addr: {}", e))?;
    let endpoint = format!("http://{}", local);
    let shared = Arc::clone(shared);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let stream = match stream {
                Ok(s) => s,
                Err(_) => continue,
            };
            let shared = Arc::clone(&shared);
            std::thread::spawn(move || {
                let _ = handle_gate_http(stream, &shared);
            });
        }
    });
    Ok(endpoint)
}
