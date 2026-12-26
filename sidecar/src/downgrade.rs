//! Downgrade helper: switch SQLite databases back to rollback `DELETE` journal
//! mode so older OpenClaw deployments on NFS can open the bare files.
//!
//! WAL mode is persistent in the SQLite header (format read/write versions
//! 2/2). Copying a durable `snapshot.db` or restoring a local hot DB leaves
//! that header in place, and an OpenClaw deployment on a network filesystem
//! defaults to rollback/DELETE and expects single-file databases. This module
//! checkpoints any WAL, switches `PRAGMA journal_mode=DELETE`, runs
//! quick_check/integrity_check, removes empty `-wal`/`-shm`/`-journal`
//! leftovers, fsyncs, and verifies the header versions are back to 1/1.
//!
//! Stop the sidecar and every writer before converting.

use std::collections::HashSet;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Map, Value};

const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";
const DB_SUFFIXES: [&str; 3] = [".db", ".sqlite", ".sqlite3"];
const SIDECAR_SUFFIXES: [&str; 3] = ["-wal", "-shm", "-journal"];

#[derive(Debug, Clone, Default)]
pub struct DowngradeOptions {
    pub dry_run: bool,
    pub full_integrity: bool,
}

#[derive(Debug, Clone)]
pub struct DowngradeReport {
    pub ok: bool,
    pub files: Vec<Value>,
    pub errors: Vec<String>,
    /// Number of explicit files and recursively discovered SQLite candidates.
    pub targets: usize,
}

fn absolute_path(raw: &str) -> PathBuf {
    let path = PathBuf::from(raw);
    if path.is_absolute() {
        path
    } else {
        match std::env::current_dir() {
            Ok(cwd) => cwd.join(&path),
            Err(_) => path,
        }
    }
}

pub fn is_sqlite_file(path: &Path) -> bool {
    let Ok(mut file) = fs::File::open(path) else {
        return false;
    };
    let mut magic = [0u8; 16];
    file.read_exact(&mut magic).is_ok() && &magic == SQLITE_MAGIC
}

fn read_header_flags(path: &Path) -> io::Result<(u8, u8)> {
    let mut file = fs::File::open(path)?;
    let mut header = [0u8; 100];
    let mut filled = 0;
    while filled < header.len() {
        match file.read(&mut header[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    if filled < 20 {
        return Ok((0, 0));
    }
    Ok((header[18], header[19]))
}

fn sidecar_paths(path: &Path) -> Vec<PathBuf> {
    SIDECAR_SUFFIXES
        .iter()
        .map(|suffix| {
            let mut os = path.as_os_str().to_os_string();
            os.push(suffix);
            PathBuf::from(os)
        })
        .collect()
}

fn sidecars_map(path: &Path) -> Map<String, Value> {
    let mut map = Map::new();
    for suffix in SIDECAR_SUFFIXES {
        let mut os = path.as_os_str().to_os_string();
        os.push(suffix);
        let side = PathBuf::from(os);
        if let Ok(meta) = fs::metadata(&side) {
            map.insert(suffix.to_string(), json!(meta.len()));
        }
    }
    map
}

fn collect_dir(dir: &Path, out: &mut Vec<(PathBuf, bool)>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = entries.filter_map(|e| e.ok()).collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_dir() {
            collect_dir(&path, out);
            continue;
        }
        let is_file = file_type.is_file()
            || (file_type.is_symlink()
                && fs::metadata(&path).map(|m| m.is_file()).unwrap_or(false));
        if !is_file {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_ascii_lowercase();
        if DB_SUFFIXES.iter().any(|suffix| name.ends_with(suffix)) && is_sqlite_file(&path) {
            out.push((path, false));
        }
    }
}

fn list_targets(paths: &[String]) -> (Vec<(PathBuf, bool)>, Vec<String>) {
    let mut targets = Vec::new();
    let mut errors = Vec::new();
    for raw in paths {
        let path = absolute_path(raw);
        if path.is_file() {
            targets.push((path, true));
        } else if path.is_dir() {
            collect_dir(&path, &mut targets);
        } else {
            errors.push(format!("not found: {}", raw));
        }
    }
    let mut seen = HashSet::new();
    let mut unique = Vec::new();
    for target in targets {
        if seen.insert(target.0.clone()) {
            unique.push(target);
        }
    }
    (unique, errors)
}

fn query_pragma_string(conn: &Connection, pragma: &str) -> Result<String, String> {
    let mut stmt = conn
        .prepare(pragma)
        .map_err(|e| format!("{}: {}", pragma, e))?;
    let value: String = stmt
        .query_row([], |row| row.get(0))
        .map_err(|e| format!("{}: {}", pragma, e))?;
    Ok(value.trim().to_ascii_lowercase())
}

fn read_journal_mode_read_only(path: &Path) -> Result<String, String> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("open {}: {}", path.display(), e))?;
    query_pragma_string(&conn, "PRAGMA journal_mode")
}

fn sync_file(path: &Path) -> Result<(), String> {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| format!("open {} for fsync: {}", path.display(), e))?;
    file.sync_all()
        .map_err(|e| format!("fsync {}: {}", path.display(), e))
}

fn sync_dir(path: &Path) {
    #[cfg(unix)]
    {
        if let Ok(dir) = fs::File::open(path) {
            let _ = dir.sync_all();
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

fn convert_one(path: &Path, options: &DowngradeOptions) -> Result<Value, String> {
    if !is_sqlite_file(path) {
        return Err("not a SQLite database".into());
    }
    if options.dry_run {
        let mode = read_journal_mode_read_only(path)?;
        let flags = read_header_flags(path)
            .map_err(|e| format!("read header {}: {}", path.display(), e))?;
        return Ok(json!({
            "path": path.display().to_string(),
            "dry_run": true,
            "journal_mode_before": mode,
            "header_format_version": [flags.0, flags.1],
            "sidecars": Value::Object(sidecars_map(path)),
        }));
    }

    let conn = Connection::open(path).map_err(|e| format!("open {}: {}", path.display(), e))?;
    conn.busy_timeout(Duration::from_millis(30_000))
        .map_err(|e| format!("busy_timeout {}: {}", path.display(), e))?;
    let before = query_pragma_string(&conn, "PRAGMA journal_mode")?;
    if before == "wal" {
        let (busy, _log, _checkpointed): (i64, i64, i64) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|e| format!("WAL checkpoint failed for {}: {}", path.display(), e))?;
        if busy != 0 {
            return Err(format!(
                "WAL checkpoint is busy (busy={}); stop all writers and retry",
                busy
            ));
        }
    }
    let after = query_pragma_string(&conn, "PRAGMA journal_mode=DELETE")?;
    if after != "delete" {
        return Err(format!(
            "could not switch journal_mode to delete, got {}",
            after
        ));
    }
    conn.execute_batch("PRAGMA synchronous=FULL")
        .map_err(|e| format!("PRAGMA synchronous=FULL: {}", e))?;
    let pragma = if options.full_integrity {
        "integrity_check"
    } else {
        "quick_check"
    };
    let mut stmt = conn
        .prepare(&format!("PRAGMA {}", pragma))
        .map_err(|e| format!("{}: {}", pragma, e))?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|e| format!("{}: {}", pragma, e))?;
    let mut results = Vec::new();
    for row in rows {
        results.push(row.map_err(|e| format!("{}: {}", pragma, e))?);
    }
    drop(stmt);
    if results.len() != 1 || results[0] != "ok" {
        return Err(format!("{} failed: {:?}", pragma, results));
    }
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .map_err(|e| format!("PRAGMA page_size: {}", e))?;
    let page_count: i64 = conn
        .query_row("PRAGMA page_count", [], |row| row.get(0))
        .map_err(|e| format!("PRAGMA page_count: {}", e))?;
    drop(conn);

    let mut removed = Vec::new();
    for side in sidecar_paths(path) {
        match fs::metadata(&side) {
            Ok(meta) => {
                if meta.len() != 0 {
                    return Err(format!(
                        "leftover non-empty sidecar {}; stop writers and retry",
                        side.display()
                    ));
                }
                fs::remove_file(&side).map_err(|e| format!("remove {}: {}", side.display(), e))?;
                if let Some(name) = side.file_name() {
                    removed.push(name.to_string_lossy().to_string());
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("stat {}: {}", side.display(), e)),
        }
    }

    sync_file(path)?;
    if let Some(parent) = path.parent() {
        sync_dir(parent);
    }
    let flags =
        read_header_flags(path).map_err(|e| format!("read header {}: {}", path.display(), e))?;
    if flags != (1, 1) {
        return Err(format!(
            "header format read/write versions are still ({}, {}), expected (1, 1)",
            flags.0, flags.1
        ));
    }
    let size_bytes = fs::metadata(path)
        .map_err(|e| format!("stat {}: {}", path.display(), e))?
        .len();
    Ok(json!({
        "path": path.display().to_string(),
        "dry_run": false,
        "journal_mode_before": before,
        "journal_mode_after": after,
        "integrity_check": pragma,
        "page_size": page_size,
        "page_count": page_count,
        "size_bytes": size_bytes,
        "removed_sidecars": removed,
        "header_format_version": [flags.0, flags.1],
    }))
}

pub fn downgrade_paths(raw_paths: &[String], options: &DowngradeOptions) -> DowngradeReport {
    let (targets, errors) = list_targets(raw_paths);
    let target_count = targets.len();
    let mut files = Vec::new();
    let mut failed = !errors.is_empty();
    for (path, explicit) in targets {
        if !is_sqlite_file(&path) {
            if explicit {
                failed = true;
                files.push(json!({
                    "path": path.display().to_string(),
                    "ok": false,
                    "error": "not a SQLite database",
                }));
            }
            continue;
        }
        match convert_one(&path, options) {
            Ok(mut record) => {
                if let Some(obj) = record.as_object_mut() {
                    obj.insert("ok".to_string(), Value::Bool(true));
                }
                files.push(record);
            }
            Err(message) => {
                failed = true;
                files.push(json!({
                    "path": path.display().to_string(),
                    "ok": false,
                    "error": message,
                }));
            }
        }
    }
    DowngradeReport {
        ok: !failed,
        files,
        errors,
        targets: target_count,
    }
}
