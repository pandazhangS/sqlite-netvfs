//! Durable publisher: WAL capture -> staged pages -> patch journal ->
//! snapshot.db page apply -> state.json -> prune. Mirrors the publication
//! loop in drivers/ts-sqlite/src/deltastream/snapshot-publisher-worker.ts and
//! the fence/renew rules of snapshot-apply-sync.ts.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde_json::{json, Value};

use crate::format::{
    apply_pages_to_snapshot, atomic_write_file, decode_delta_segment, encode_delta_segment,
    estimate_patch_bytes, list_patch_files, patch_file_name, prune_applied_patches, read_state,
    state_json, Lease, PublisherPolicy, SnapshotApplyState,
};
use crate::lease::{renew_lease, verify_fence};
use crate::resync::{resync_from_local_db, ResyncOutcome, ResyncResult};
use crate::time::iso8601_utc;
use crate::wal::{CaptureLimits, WalCaptureState, WalFollower};

pub const ERR_FENCED: &str = "ERR_FENCED";

#[derive(Debug, Clone)]
pub struct PublishError {
    pub code: String,
    pub message: String,
    pub reason: Option<String>,
}

impl PublishError {
    pub fn fenced(reason: &str) -> Self {
        Self {
            code: ERR_FENCED.into(),
            message: format!("lease lost: {}", reason),
            reason: Some(reason.into()),
        }
    }

    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            reason: None,
        }
    }
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for PublishError {}

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct Counters {
    pub patches_written: u64,
    pub patch_journal_bytes: u64,
    pub pages_applied: u64,
    pub snapshot_apply_bytes: u64,
    pub metadata_bytes: u64,
    pub pruned_patches: u64,
    pub chain_resets: u64,
    pub captured_commits: u64,
    pub wal_frames: u64,
    pub recovered_patches: u64,
    pub recovered_pages: u64,
    pub recovered_bytes: u64,
    pub resyncs: u64,
    pub resync_pages: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FlushOutcome {
    pub seq: u64,
    pub pages: usize,
    pub patch_bytes: usize,
    pub apply_bytes: u64,
    pub state_bytes: usize,
    pub pruned: u64,
}

#[derive(Debug, Clone, Default)]
pub struct DrainOutcome {
    pub flushed: u64,
    pub last: Option<FlushOutcome>,
}

pub struct PublisherOptions {
    pub durable_dir: PathBuf,
    pub snapshot_path: PathBuf,
    pub patches_dir: PathBuf,
    pub state_path: PathBuf,
    pub wal_path: PathBuf,
    pub policy: PublisherPolicy,
    pub lease: Lease,
    pub ttl_ms: u64,
    pub state: SnapshotApplyState,
    pub counters: Counters,
    pub now_ms: u64,
}

pub struct Publisher {
    pub durable_dir: PathBuf,
    pub snapshot_path: PathBuf,
    pub patches_dir: PathBuf,
    pub state_path: PathBuf,
    pub wal_path: PathBuf,
    pub policy: PublisherPolicy,
    pub lease: Lease,
    pub ttl_ms: u64,
    pub state: SnapshotApplyState,
    pub counters: Counters,
    pub page_size: u32,
    pub wal_state: WalCaptureState,
    pub wal_follower: WalFollower,
    pub staged: BTreeMap<u32, Vec<u8>>,
    pub staged_commits: u64,
    pub staged_db_size: u64,
    pub staged_first_capture_at: u64,
    pub resync_pending: bool,
    pub paused: bool,
    pub fenced: bool,
    pub fenced_reason: Option<String>,
    initial_resync_done: bool,
    local_db_path: Option<PathBuf>,
    last_renew_ms: u64,
}

fn local_db_from_wal(wal_path: &Path) -> Option<PathBuf> {
    let raw = wal_path.as_os_str().to_string_lossy();
    raw.strip_suffix("-wal").map(PathBuf::from)
}

impl Publisher {
    pub fn new(opts: PublisherOptions) -> Self {
        let page_size = if opts.state.page_size > 0 {
            opts.state.page_size
        } else {
            4096
        };
        let wal_follower = WalFollower::new(&opts.wal_path);
        let local_db_path = local_db_from_wal(&opts.wal_path);
        Self {
            durable_dir: opts.durable_dir,
            snapshot_path: opts.snapshot_path,
            patches_dir: opts.patches_dir,
            state_path: opts.state_path,
            wal_path: opts.wal_path,
            policy: opts.policy,
            lease: opts.lease,
            ttl_ms: opts.ttl_ms,
            state: opts.state,
            counters: opts.counters,
            page_size,
            wal_state: WalCaptureState::empty(),
            wal_follower,
            staged: BTreeMap::new(),
            staged_commits: 0,
            staged_db_size: 0,
            staged_first_capture_at: 0,
            resync_pending: false,
            paused: false,
            fenced: false,
            fenced_reason: None,
            initial_resync_done: false,
            local_db_path,
            last_renew_ms: opts.now_ms,
        }
    }

    pub fn has_staged(&self) -> bool {
        !self.staged.is_empty() || self.staged_db_size > 0
    }

    pub fn staged_estimated_bytes(&self) -> u64 {
        estimate_patch_bytes(self.staged.len(), self.page_size)
    }

    fn reset_staged(&mut self) {
        self.staged.clear();
        self.staged_commits = 0;
        self.staged_db_size = 0;
        self.staged_first_capture_at = 0;
    }

    fn set_fenced(&mut self, reason: &str) -> PublishError {
        self.fenced = true;
        self.fenced_reason = Some(reason.to_string());
        PublishError::fenced(reason)
    }

    fn check_fence(&mut self, now: u64) -> Result<(), PublishError> {
        let chk = verify_fence(&self.durable_dir, &self.lease, now).map_err(|m| {
            self.fenced = true;
            self.fenced_reason = Some("fenced".into());
            PublishError::new("ERR_FENCE_IO", m)
        })?;
        if !chk.ok {
            let reason = chk.reason.unwrap_or_else(|| "fenced".into());
            return Err(self.set_fenced(&reason));
        }
        Ok(())
    }

    /// Capture newly committed WAL frames into the staged page map. When the
    /// WAL chain resets or disappears, reconcile the local hot DB main file
    /// against `snapshot.db` first so checkpointed frames cannot be lost.
    pub fn capture_once(&mut self, now: u64) -> Result<bool, PublishError> {
        if self.fenced {
            return Ok(false);
        }
        let max_pages = self.policy.max_pages.max(1);
        let max_bytes = self.policy.max_bytes.max(self.page_size as u64);
        let remaining_pages = max_pages.saturating_sub(self.staged.len() as u64).max(1);
        let remaining_bytes = max_bytes
            .saturating_sub(self.staged_estimated_bytes())
            .max(self.page_size as u64);
        let limits = CaptureLimits {
            max_pages: Some(remaining_pages),
            max_bytes: Some(remaining_bytes),
            max_frames: None,
        };
        let prev_state = self.wal_state.clone();
        let res = self
            .wal_follower
            .capture(&prev_state, &limits)
            .map_err(|m| PublishError::new("ERR_WAL_CAPTURE", m))?;

        let need_resync = !self.initial_resync_done
            || self.resync_pending
            || ((res.chain_reset || res.unlinked) && prev_state.valid);
        let mut resync_out: Option<ResyncOutcome> = None;
        if need_resync {
            let outcome = match self.local_db_path.clone() {
                Some(local_db) => {
                    resync_from_local_db(&local_db, &self.snapshot_path, self.page_size)
                }
                None => Ok(ResyncResult::Skipped),
            };
            match outcome {
                Ok(ResyncResult::Done(out)) => {
                    self.resync_pending = false;
                    self.initial_resync_done = true;
                    self.counters.resyncs += 1;
                    self.counters.resync_pages += out.pages.len() as u64;
                    resync_out = Some(out);
                }
                Ok(ResyncResult::Skipped) => {
                    self.resync_pending = false;
                    self.initial_resync_done = true;
                }
                Ok(ResyncResult::Unstable) => {
                    self.resync_pending = true;
                    return Ok(false);
                }
                Err(m) => return Err(PublishError::new("ERR_RESYNC", m)),
            }
        }

        let gap_without_new_header = prev_state.valid
            && (res.unlinked
                || (res.chain_reset
                    && res.commits == 0
                    && res.state.valid
                    && res.state.salt_hex == prev_state.salt_hex
                    && res.state.magic == prev_state.magic
                    && res.state.page_size == prev_state.page_size));
        self.wal_state = if gap_without_new_header {
            WalCaptureState::empty()
        } else {
            res.state
        };
        if res.chain_reset {
            self.counters.chain_resets += 1;
        }

        let mut progressed = false;
        if let Some(out) = resync_out {
            let max_page =
                ((out.db_size + self.page_size as u64 - 1) / self.page_size as u64) as u32;
            self.staged.retain(|pgno, _| *pgno <= max_page);
            let new_size = out.db_size != self.state.db_size;
            let had_new_pages = !out.pages.is_empty();
            for (pgno, page) in out.pages {
                self.staged.insert(pgno, page);
            }
            self.staged_db_size = if new_size { out.db_size } else { 0 };
            if self.staged_first_capture_at == 0 && self.has_staged() {
                self.staged_first_capture_at = now;
            }
            progressed |= had_new_pages || new_size;
        }

        if res.pages.is_empty() && res.db_size_bytes == 0 && res.commits == 0 {
            return Ok(progressed);
        }
        if self.staged_first_capture_at == 0 {
            self.staged_first_capture_at = now;
        }
        for (pgno, page) in res.pages {
            self.staged.insert(pgno, page);
        }
        self.staged_commits += res.commits;
        self.counters.captured_commits += res.commits;
        self.counters.wal_frames += res.frames;
        if res.db_size_bytes > 0 {
            self.staged_db_size = res.db_size_bytes;
        }
        Ok(true)
    }

    pub fn should_flush(&self, now: u64) -> bool {
        if !self.has_staged() {
            return false;
        }
        let staged_bytes = self.staged_estimated_bytes();
        let elapsed = if self.staged_first_capture_at > 0 {
            now.saturating_sub(self.staged_first_capture_at)
        } else {
            0
        };
        self.staged.len() as u64 >= self.policy.max_pages
            || staged_bytes >= self.policy.max_bytes
            || elapsed >= self.policy.flush_interval_ms
    }

    pub fn flush_patch(&mut self, now: u64) -> Result<Option<FlushOutcome>, PublishError> {
        let db_size = if self.staged_db_size > 0 {
            self.staged_db_size
        } else {
            self.state.db_size
        };
        if self.staged.is_empty() && (self.staged_db_size == 0 || db_size == self.state.db_size) {
            self.reset_staged();
            return Ok(None);
        }
        self.check_fence(now)?;
        let seq = self.state.seq + 1;
        let pages = std::mem::take(&mut self.staged);
        let page_count = pages.len();
        let buf = match encode_delta_segment(self.page_size, db_size, &pages) {
            Ok(b) => b,
            Err(m) => {
                self.staged = pages;
                return Err(PublishError::new("ERR_DELTA_ENCODE", m));
            }
        };
        let file = self.patches_dir.join(patch_file_name(seq));
        if let Err(e) = atomic_write_file(&file, &buf, true) {
            self.staged = pages;
            return Err(PublishError::new(
                "ERR_PATCH_WRITE",
                format!("write {}: {}", file.display(), e),
            ));
        }
        self.counters.patches_written += 1;
        self.counters.patch_journal_bytes += buf.len() as u64;
        self.counters.pages_applied += page_count as u64;
        let apply_bytes =
            match apply_pages_to_snapshot(&self.snapshot_path, db_size, &pages, self.page_size) {
                Ok(b) => b,
                Err(m) => {
                    self.staged = pages;
                    return Err(PublishError::new("ERR_SNAPSHOT_APPLY", m));
                }
            };
        self.counters.snapshot_apply_bytes += apply_bytes;
        let next_state = SnapshotApplyState {
            seq,
            db_size,
            page_size: self.page_size,
            updated_at: iso8601_utc(now),
        };
        let state_text = state_json(&next_state);
        if let Err(e) = atomic_write_file(&self.state_path, state_text.as_bytes(), true) {
            self.staged = pages;
            return Err(PublishError::new(
                "ERR_STATE_WRITE",
                format!("write {}: {}", self.state_path.display(), e),
            ));
        }
        self.counters.metadata_bytes += state_text.len() as u64;
        self.state = next_state;
        let pruned = prune_applied_patches(&self.patches_dir, seq, 1);
        self.counters.pruned_patches += pruned;
        self.staged_commits = 0;
        self.staged_db_size = 0;
        self.staged_first_capture_at = 0;
        Ok(Some(FlushOutcome {
            seq,
            pages: page_count,
            patch_bytes: buf.len(),
            apply_bytes,
            state_bytes: state_text.len(),
            pruned,
        }))
    }

    /// Capture every pending committed WAL frame and flush what remains.
    pub fn drain_all_and_flush(&mut self, now: u64) -> Result<DrainOutcome, PublishError> {
        if self.fenced {
            let reason = self
                .fenced_reason
                .clone()
                .unwrap_or_else(|| "fenced".to_string());
            return Err(PublishError::fenced(&reason));
        }
        // Explicit flush is a fence barrier even when no pages are staged.
        self.check_fence(now)?;
        let max_pages = self.policy.max_pages.max(1);
        let max_bytes = self.policy.max_bytes.max(self.page_size as u64);
        let mut out = DrainOutcome::default();
        for _ in 0..1_000_000 {
            if self.staged.len() as u64 >= max_pages || self.staged_estimated_bytes() >= max_bytes {
                if let Some(f) = self.flush_patch(now)? {
                    out.flushed += 1;
                    out.last = Some(f);
                }
            }
            if !self.capture_once(now)? {
                break;
            }
        }
        let mut resync_attempts = 0;
        while self.resync_pending && resync_attempts < 256 {
            resync_attempts += 1;
            let _ = self.capture_once(now)?;
            if self.resync_pending {
                std::thread::yield_now();
            }
        }
        if self.resync_pending {
            return Err(PublishError::new(
                "ERR_RESYNC",
                "local database kept changing during resync",
            ));
        }
        if self.has_staged() {
            if let Some(f) = self.flush_patch(now)? {
                out.flushed += 1;
                out.last = Some(f);
            }
        }
        Ok(out)
    }

    pub fn auto_tick(&mut self, now: u64) -> Result<(), PublishError> {
        if self.paused || self.fenced {
            return Ok(());
        }
        for _ in 0..16 {
            let progressed = self.capture_once(now)?;
            if self.should_flush(now) {
                self.flush_patch(now)?;
            }
            if !progressed {
                break;
            }
        }
        Ok(())
    }

    pub fn pause(&mut self) {
        self.paused = true;
    }

    pub fn resume(&mut self) {
        self.paused = false;
        self.wal_state = WalCaptureState::empty();
        self.reset_staged();
        self.initial_resync_done = false;
        self.resync_pending = false;
    }

    /// Renew the lease every max(200ms, ttl/3), matching the TS heartbeat.
    pub fn maybe_renew(&mut self, now: u64) -> Result<(), PublishError> {
        if self.fenced {
            return Ok(());
        }
        let interval = 200u64.max(self.ttl_ms / 3);
        if now < self.last_renew_ms.saturating_add(interval) {
            return Ok(());
        }
        match renew_lease(&self.durable_dir, &mut self.lease, self.ttl_ms, now) {
            Ok(res) if res.ok => {
                self.last_renew_ms = now;
                Ok(())
            }
            Ok(res) => {
                let reason = res.reason.unwrap_or_else(|| "renew_failed".into());
                Err(self.set_fenced(&reason))
            }
            Err(_) => Err(self.set_fenced("renew_failed")),
        }
    }

    pub fn wal_bytes(&self) -> u64 {
        fs::metadata(&self.wal_path).map(|m| m.len()).unwrap_or(0)
    }

    /// Unread WAL bytes for the current generation measured from the last
    /// captured offset. Stale tail frames from a reused WAL file are ignored,
    /// and the held descriptor is included so an unlinked WAL still counts
    /// until the follower drains it.
    pub fn pending_wal_bytes(&self) -> u64 {
        self.wal_follower.unread_bytes(&self.wal_state)
    }

    pub fn pending_bytes(&self) -> u64 {
        let resync = if self.resync_pending {
            self.page_size as u64
        } else {
            0
        };
        self.pending_wal_bytes()
            .saturating_add(self.staged_estimated_bytes())
            .saturating_add(resync)
    }

    pub fn status_json(&self, now: u64) -> Value {
        json!({
            "state": {
                "seq": self.state.seq,
                "db_size": self.state.db_size,
                "page_size": self.state.page_size,
                "updated_at": self.state.updated_at,
            },
            "fenced": self.fenced,
            "fenced_reason": self.fenced_reason,
            "paused": self.paused,
            "resync_pending": self.resync_pending,
            "staged_pages": self.staged.len(),
            "staged_bytes": self.staged_estimated_bytes(),
            "staged_commits": self.staged_commits,
            "counters": &self.counters,
            "policy": {
                "delta_flush_interval_ms": self.policy.flush_interval_ms,
                "max_delta_bytes": self.policy.max_bytes,
                "max_delta_pages": self.policy.max_pages,
                "local_storage_limit_bytes": self.policy.local_storage_limit_bytes,
            },
            "wal_bytes": self.wal_bytes(),
            "lease": {
                "epoch": self.lease.epoch,
                "expires_at_ms": self.lease.expires_at_ms,
                "ttl_ms": self.lease.ttl_ms,
            },
            "now_ms": now,
        })
    }
}

#[derive(Debug, Clone)]
pub struct RecoveryOutcome {
    pub state: SnapshotApplyState,
    pub recovered_patches: u64,
    pub recovered_pages: u64,
    pub recovered_bytes: u64,
    pub pruned_patches: u64,
}

/// Replay patches with `seq > state.seq` onto snapshot.db and advance
/// state.json (mirrors TS `recoverDurablePatches`). Run while holding the
/// lease, before capture/publication starts.
pub fn recover_pending_patches(durable_dir: &Path, now_ms: u64) -> Result<RecoveryOutcome, String> {
    let snapshot_path = durable_dir.join("snapshot.db");
    let patches_dir = durable_dir.join("patches");
    let state_path = durable_dir.join("state.json");
    let mut state = read_state(&state_path)?;
    if state.page_size == 0 {
        state.page_size = 4096;
    }
    let mut recovered_patches = 0u64;
    let mut recovered_pages = 0u64;
    let mut recovered_bytes = 0u64;
    for patch in list_patch_files(&patches_dir) {
        if patch.seq <= state.seq {
            continue;
        }
        let buf =
            fs::read(&patch.path).map_err(|e| format!("read {}: {}", patch.path.display(), e))?;
        let (meta, pages) = decode_delta_segment(&buf, Some(state.page_size))?;
        let bytes = apply_pages_to_snapshot(&snapshot_path, meta.db_size, &pages, meta.page_size)?;
        recovered_bytes += bytes;
        recovered_pages += meta.page_count as u64;
        recovered_patches += 1;
        state = SnapshotApplyState {
            seq: patch.seq,
            db_size: meta.db_size,
            page_size: meta.page_size,
            updated_at: iso8601_utc(now_ms),
        };
        atomic_write_file(&state_path, state_json(&state).as_bytes(), true)
            .map_err(|e| format!("write {}: {}", state_path.display(), e))?;
    }
    let pruned_patches = prune_applied_patches(&patches_dir, state.seq, 1);
    Ok(RecoveryOutcome {
        state,
        recovered_patches,
        recovered_pages,
        recovered_bytes,
        pruned_patches,
    })
}
