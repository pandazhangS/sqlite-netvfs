use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use netvfs_sidecar::downgrade::{downgrade_paths, is_sqlite_file, DowngradeOptions};
use rusqlite::Connection;
use serde_json::Value;

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let mut path = std::env::temp_dir();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        path.push(format!(
            "netvfs-downgrade-{}-{}-{}",
            tag,
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn header_versions(path: &Path) -> (u8, u8) {
    let header = fs::read(path).unwrap();
    (header[18], header[19])
}

fn create_wal_db(path: &Path, rows: i64) -> Connection {
    let conn = Connection::open(path).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode.to_ascii_lowercase(), "wal");
    conn.execute_batch(
        "PRAGMA wal_autocheckpoint=0; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);",
    )
    .unwrap();
    for i in 0..rows {
        conn.execute("INSERT INTO t (v) VALUES (?1)", [format!("row-{}", i)])
            .unwrap();
    }
    assert!(
        fs::metadata(sidecar_path(path, "-wal")).unwrap().len() > 32,
        "WAL should hold uncheckpointed pages"
    );
    conn
}

fn create_delete_db(path: &Path, rows: i64) {
    let conn = Connection::open(path).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode.to_ascii_lowercase(), "delete");
    conn.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);")
        .unwrap();
    for i in 0..rows {
        conn.execute("INSERT INTO t (v) VALUES (?1)", [format!("row-{}", i)])
            .unwrap();
    }
}

#[test]
fn downgrade_checkpoints_wal_and_switches_header_to_delete() {
    let dir = TempDir::new("wal");
    let orig = dir.path.join("orig.db");
    let writer = create_wal_db(&orig, 100);
    // Copy main DB + WAL while the writer is still open so the copy carries
    // uncheckpointed committed pages, like a crashed local hot database.
    let work = dir.path.join("work.db");
    fs::copy(&orig, &work).unwrap();
    fs::copy(sidecar_path(&orig, "-wal"), sidecar_path(&work, "-wal")).unwrap();
    drop(writer);
    assert!(fs::metadata(sidecar_path(&work, "-wal")).unwrap().len() > 32);
    assert!(!sidecar_path(&work, "-shm").exists());

    let report = downgrade_paths(&[work.display().to_string()], &DowngradeOptions::default());
    assert!(report.ok, "report: {:?}", report);
    assert_eq!(report.files.len(), 1);
    let record = &report.files[0];
    assert_eq!(record["ok"], Value::Bool(true));
    assert_eq!(record["journal_mode_before"], "wal");
    assert_eq!(record["journal_mode_after"], "delete");
    assert_eq!(record["integrity_check"], "quick_check");
    assert_eq!(record["header_format_version"], serde_json::json!([1, 1]));
    assert_eq!(header_versions(&work), (1, 1));
    assert!(!sidecar_path(&work, "-wal").exists());
    assert!(!sidecar_path(&work, "-shm").exists());

    let conn = Connection::open(&work).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode.to_ascii_lowercase(), "delete");
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 100);
    let check: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(check.to_ascii_lowercase(), "ok");
}

#[test]
fn downgrade_recurses_directories_skips_non_sqlite_and_supports_dry_run() {
    let dir = TempDir::new("tree");
    let root = dir.path.join("data");
    let nested = root.join("nested");
    fs::create_dir_all(&nested).unwrap();
    let wal_db = root.join("a.db");
    let delete_db = nested.join("b.sqlite");
    let wal_writer = create_wal_db(&wal_db, 7);
    create_delete_db(&delete_db, 3);
    fs::write(root.join("notes.txt"), "not a database").unwrap();
    fs::write(root.join("fake.db"), "not a sqlite file").unwrap();

    let dry = downgrade_paths(
        &[root.display().to_string()],
        &DowngradeOptions {
            dry_run: true,
            full_integrity: false,
        },
    );
    assert!(dry.ok, "dry report: {:?}", dry);
    assert_eq!(dry.files.len(), 2);
    let mut modes: Vec<String> = dry
        .files
        .iter()
        .map(|f| f["journal_mode_before"].as_str().unwrap().to_string())
        .collect();
    modes.sort();
    assert_eq!(modes, vec!["delete", "wal"]);
    assert!(dry.files.iter().all(|f| f["dry_run"] == Value::Bool(true)));
    assert_eq!(header_versions(&wal_db), (2, 2));
    assert!(sidecar_path(&wal_db, "-wal").exists());
    drop(wal_writer);

    let report = downgrade_paths(
        &[root.display().to_string()],
        &DowngradeOptions {
            dry_run: false,
            full_integrity: true,
        },
    );
    assert!(report.ok, "report: {:?}", report);
    assert_eq!(report.files.len(), 2);
    for record in &report.files {
        assert_eq!(record["ok"], Value::Bool(true));
        assert_eq!(record["journal_mode_after"], "delete");
        assert_eq!(record["integrity_check"], "integrity_check");
        assert_eq!(record["header_format_version"], serde_json::json!([1, 1]));
    }
    assert_eq!(header_versions(&wal_db), (1, 1));
    assert_eq!(header_versions(&delete_db), (1, 1));
    assert!(is_sqlite_file(&wal_db));
    assert!(is_sqlite_file(&delete_db));

    let conn = Connection::open(&wal_db).unwrap();
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 7);
}

#[test]
fn downgrade_reports_explicit_non_sqlite_and_missing_paths() {
    let dir = TempDir::new("errors");
    let not_db = dir.path.join("plain.db");
    fs::write(&not_db, "plain text").unwrap();

    let report = downgrade_paths(
        &[not_db.display().to_string()],
        &DowngradeOptions::default(),
    );
    assert!(!report.ok);
    assert_eq!(report.files.len(), 1);
    assert_eq!(report.files[0]["ok"], Value::Bool(false));
    assert_eq!(report.files[0]["error"], "not a SQLite database");

    let missing = dir.path.join("missing.db");
    let report = downgrade_paths(
        &[missing.display().to_string()],
        &DowngradeOptions::default(),
    );
    assert!(!report.ok);
    assert_eq!(report.targets, 0);
    assert_eq!(
        report.errors,
        vec![format!("not found: {}", missing.display())]
    );
}

#[test]
fn downgrade_cli_prints_json_and_exit_codes() {
    let dir = TempDir::new("cli");
    let db = dir.path.join("cli.db");
    let writer = create_wal_db(&db, 5);
    drop(writer);
    let bin = env!("CARGO_BIN_EXE_netvfs-sidecar");

    let dry = Command::new(bin)
        .args(["downgrade", "--dry-run"])
        .arg(&db)
        .output()
        .unwrap();
    assert!(
        dry.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&dry.stderr)
    );
    let value: Value = serde_json::from_slice(&dry.stdout).unwrap();
    assert_eq!(value["ok"], Value::Bool(true));
    assert_eq!(value["cmd"], "downgrade");
    assert_eq!(value["dry_run"], Value::Bool(true));
    assert_eq!(value["files"][0]["journal_mode_before"], "wal");
    assert!(sidecar_path(&db, "-wal").exists());

    let run = Command::new(bin)
        .args(["downgrade", "--full-integrity"])
        .arg(&db)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let value: Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(value["ok"], Value::Bool(true));
    assert_eq!(value["files"][0]["journal_mode_after"], "delete");
    assert_eq!(value["files"][0]["integrity_check"], "integrity_check");

    let missing = Command::new(bin)
        .args(["downgrade"])
        .arg(dir.path.join("nope.db"))
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&missing.stdout).unwrap();
    assert_eq!(value["ok"], Value::Bool(false));

    let args_error = Command::new(bin).args(["downgrade"]).output().unwrap();
    assert_eq!(args_error.status.code(), Some(2));
}
