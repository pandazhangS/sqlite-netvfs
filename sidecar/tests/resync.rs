mod common;

use std::fs;
use std::path::PathBuf;

use common::{init_durable, make_publisher, make_wal, page_bytes, write_file, TempDir, TEST_SALT};
use netvfs_sidecar::format::{read_state, PublisherPolicy};
use netvfs_sidecar::resync::{resync_from_local_db, ResyncResult};

const PS: u32 = 4096;

fn sqlite_header_page(seed: u8) -> Vec<u8> {
    let mut page = page_bytes(seed, PS as usize);
    page[0..16].copy_from_slice(b"SQLite format 3\0");
    let raw = if PS == 65536 { 1u16 } else { PS as u16 };
    page[16..18].copy_from_slice(&raw.to_be_bytes());
    page
}

fn db_bytes(pages: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for page in pages {
        out.extend_from_slice(page);
    }
    out
}

fn init_db(dir: &TempDir, page_count: usize) -> (PathBuf, PathBuf) {
    let durable = dir.path.join("durable");
    let mut pages = vec![sqlite_header_page(1)];
    for seed in 2..=page_count as u8 {
        pages.push(page_bytes(seed, PS as usize));
    }
    init_durable(&durable, PS, &pages);
    let local_db = dir.path.join("hot.db");
    write_file(&local_db, &db_bytes(&pages));
    (durable, local_db)
}

fn page_at(snapshot: &[u8], pgno: usize) -> &[u8] {
    &snapshot[(pgno - 1) * PS as usize..pgno * PS as usize]
}

#[test]
fn resync_recovers_checkpointed_pages_on_wal_chain_reset() {
    let dir = TempDir::new("resync-chain");
    let (durable, local_db) = init_db(&dir, 4);
    let wal = dir.path.join("hot.db-wal");
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );

    // Initial resync sees an identical local main DB.
    let a = page_bytes(20, PS as usize);
    write_file(&wal, &make_wal(PS, TEST_SALT, &[(2, 4, a.clone())]));
    assert!(p.capture_once(1_000_000).unwrap());
    p.flush_patch(1_000_000).unwrap().unwrap();
    assert_eq!(p.state.seq, 1);

    // Commit B lands in the WAL and is checkpointed into the local main DB
    // together with A, then SQLite starts a new WAL generation with commit C
    // before the sidecar's next capture tick.
    let b = page_bytes(33, PS as usize);
    let c = page_bytes(44, PS as usize);
    let local_pages = vec![
        sqlite_header_page(1),
        a.clone(),
        b.clone(),
        page_bytes(4, PS as usize),
    ];
    write_file(&local_db, &db_bytes(&local_pages));
    write_file(&wal, &make_wal(PS, [7u8; 8], &[(4, 5, c.clone())]));

    assert!(p.capture_once(1_000_100).unwrap());
    let out = p.flush_patch(1_000_100).unwrap().expect("resync flush");
    assert_eq!(out.seq, 2);
    assert!(p.counters.resync_pages >= 1);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 5 * PS as usize);
    assert_eq!(page_at(&snapshot, 2), a.as_slice());
    assert_eq!(page_at(&snapshot, 3), b.as_slice());
    assert_eq!(page_at(&snapshot, 4), c.as_slice());
    let state = read_state(&durable.join("state.json")).unwrap();
    assert_eq!(state.db_size, 5 * PS as u64);
}

#[test]
fn resync_recovers_pages_when_wal_truncated_or_removed() {
    let dir = TempDir::new("resync-gone");
    let (durable, local_db) = init_db(&dir, 4);
    let wal = dir.path.join("hot.db-wal");
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );

    let a = page_bytes(21, PS as usize);
    write_file(&wal, &make_wal(PS, TEST_SALT, &[(2, 4, a.clone())]));
    assert!(p.capture_once(1_000_000).unwrap());
    p.flush_patch(1_000_000).unwrap().unwrap();

    // Commit B is checkpointed into the main DB and the WAL is removed before
    // capture; the next capture sees the WAL gap and reconciles page 3.
    let b = page_bytes(34, PS as usize);
    let local_pages = vec![
        sqlite_header_page(1),
        a.clone(),
        b.clone(),
        page_bytes(4, PS as usize),
    ];
    write_file(&local_db, &db_bytes(&local_pages));
    fs::remove_file(&wal).unwrap();

    assert!(p.capture_once(1_000_100).unwrap());
    assert!(!p.wal_state.valid, "gap must reset the WAL cursor");
    let out = p.flush_patch(1_000_100).unwrap().expect("resync flush");
    assert_eq!(out.seq, 2);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(page_at(&snapshot, 3), b.as_slice());
    assert_eq!(
        read_state(&durable.join("state.json")).unwrap().db_size,
        4 * PS as u64
    );

    // No WAL and no further resync work: the next capture is a clean no-op.
    assert!(!p.capture_once(1_000_200).unwrap());
}

#[test]
fn resync_shrinks_snapshot_after_vacuum() {
    let dir = TempDir::new("resync-vacuum");
    let (durable, local_db) = init_db(&dir, 5);
    let wal = dir.path.join("hot.db-wal");
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );

    // VACUUM rewrote the DB into 3 pages; local main file is the new truth.
    let b = page_bytes(55, PS as usize);
    let local_pages = vec![sqlite_header_page(1), b.clone(), page_bytes(3, PS as usize)];
    write_file(&local_db, &db_bytes(&local_pages));

    assert!(p.capture_once(1_000_000).unwrap());
    let out = p.flush_patch(1_000_000).unwrap().expect("vacuum flush");
    assert_eq!(out.seq, 1);
    let state = read_state(&durable.join("state.json")).unwrap();
    assert_eq!(state.db_size, 3 * PS as u64);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 3 * PS as usize);
    assert_eq!(page_at(&snapshot, 2), b.as_slice());
    assert_eq!(p.counters.resyncs, 1);
    assert_eq!(p.counters.resync_pages, 1);
}

#[test]
fn resync_skips_missing_or_uninitialized_local_db_without_error() {
    let dir = TempDir::new("resync-skip");
    let snapshot = dir.path.join("snapshot.db");
    write_file(&snapshot, &db_bytes(&[sqlite_header_page(1)]));
    let missing = dir.path.join("missing.db");
    assert_eq!(
        resync_from_local_db(&missing, &snapshot, PS).unwrap(),
        ResyncResult::Skipped
    );
    let empty = dir.path.join("empty.db");
    write_file(&empty, &[]);
    assert_eq!(
        resync_from_local_db(&empty, &snapshot, PS).unwrap(),
        ResyncResult::Skipped
    );
}

#[test]
fn resync_returns_changed_pages_and_true_size_directly() {
    let dir = TempDir::new("resync-direct");
    let (durable, local_db) = init_db(&dir, 5);
    let snapshot = durable.join("snapshot.db");
    let b = page_bytes(66, PS as usize);
    let local_pages = vec![sqlite_header_page(1), page_bytes(2, PS as usize), b.clone()];
    write_file(&local_db, &db_bytes(&local_pages));
    match resync_from_local_db(&local_db, &snapshot, PS).unwrap() {
        ResyncResult::Done(out) => {
            assert_eq!(out.db_size, 3 * PS as u64);
            assert_eq!(out.scanned_pages, 3);
            assert_eq!(out.pages.len(), 1);
            assert_eq!(out.pages.get(&3).unwrap(), &b);
        }
        other => panic!("expected Done, got {:?}", other),
    }
}
