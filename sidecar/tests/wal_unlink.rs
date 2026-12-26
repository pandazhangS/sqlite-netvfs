#![cfg(unix)]

mod common;

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;

use common::{init_durable, make_publisher, make_wal, page_bytes, TempDir, TEST_SALT};
use netvfs_sidecar::format::{read_state, PublisherPolicy};
use netvfs_sidecar::wal::{CaptureLimits, WalCaptureState, WalFollower};

const PS: u32 = 4096;

#[test]
fn wal_follower_drains_unlinked_wal_then_resets_on_new_chain() {
    let dir = TempDir::new("wal-unlink");
    let wal = dir.path.join("hot.db-wal");
    let p1 = page_bytes(11, PS as usize);
    let p2 = page_bytes(12, PS as usize);
    let p3 = page_bytes(13, PS as usize);
    let p4 = page_bytes(14, PS as usize);
    let full = make_wal(
        PS,
        TEST_SALT,
        &[
            (1, 0, p1.clone()),
            (2, 2, p2.clone()),
            (1, 0, p3.clone()),
            (3, 3, p4.clone()),
        ],
    );
    let frame_len = 24 + PS as usize;
    let commit1_len = 32 + 2 * frame_len;
    fs::write(&wal, &full[..commit1_len]).unwrap();

    let limits = CaptureLimits::default();
    let mut follower = WalFollower::new(&wal);
    let r1 = follower
        .capture(&WalCaptureState::empty(), &limits)
        .unwrap();
    assert_eq!(r1.commits, 1);
    assert_eq!(r1.pages.len(), 2);
    assert_eq!(r1.pages[&2], p2);
    assert_eq!(r1.db_size_bytes, 2 * PS as u64);
    assert_eq!(r1.state.offset, commit1_len as u64);

    // SQLite appends the next commit and checkpoints/unlinks the WAL on close.
    let mut f = OpenOptions::new().append(true).open(&wal).unwrap();
    f.write_all(&full[commit1_len..]).unwrap();
    f.sync_all().unwrap();
    fs::remove_file(&wal).unwrap();
    assert!(!wal.exists());

    let r2 = follower.capture(&r1.state, &limits).unwrap();
    assert_eq!(r2.commits, 1);
    assert!(!r2.chain_reset);
    assert!(r2.unlinked);
    assert_eq!(r2.pages.len(), 2);
    assert_eq!(r2.pages[&1], p3);
    assert_eq!(r2.pages[&3], p4);
    assert_eq!(r2.db_size_bytes, 3 * PS as u64);

    let r3 = follower.capture(&r2.state, &limits).unwrap();
    assert!(r3.pages.is_empty());
    assert_eq!(r3.commits, 0);
    assert_eq!(r3.state, r2.state);

    // A new WAL generation at the same path is a chain reset.
    let salt2 = [9u8, 8, 7, 6, 5, 4, 3, 2];
    let p5 = page_bytes(15, PS as usize);
    fs::write(&wal, make_wal(PS, salt2, &[(2, 3, p5.clone())])).unwrap();
    let r4 = follower.capture(&r2.state, &limits).unwrap();
    assert!(r4.chain_reset);
    assert_eq!(r4.commits, 1);
    assert_eq!(r4.pages.len(), 1);
    assert_eq!(r4.pages[&2], p5);
}

#[test]
fn publisher_publishes_last_commit_written_before_clean_wal_unlink() {
    let dir = TempDir::new("pub-unlink");
    let durable = dir.path.join("durable");
    let initial: Vec<Vec<u8>> = (1..=3).map(|i| page_bytes(i, PS as usize)).collect();
    init_durable(&durable, PS, &initial);
    let wal: PathBuf = dir.path.join("hot.db-wal");
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );

    let p2 = page_bytes(32, PS as usize);
    let p3 = page_bytes(33, PS as usize);
    let full = make_wal(PS, TEST_SALT, &[(2, 3, p2.clone()), (3, 3, p3.clone())]);
    let frame_len = 24 + PS as usize;
    fs::write(&wal, &full[..32 + frame_len]).unwrap();

    assert!(p.capture_once(1_000_000).unwrap());
    let out1 = p.flush_patch(1_000_050).unwrap().expect("first patch");
    assert_eq!(out1.seq, 1);
    assert!(!p.capture_once(1_000_100).unwrap());

    // The app commits once more and exits cleanly: SQLite checkpoints and
    // unlinks the WAL before the next capture tick.
    let mut f = OpenOptions::new().append(true).open(&wal).unwrap();
    f.write_all(&full[32 + frame_len..]).unwrap();
    f.sync_all().unwrap();
    fs::remove_file(&wal).unwrap();
    assert!(!wal.exists());

    assert!(p.capture_once(1_000_120).unwrap());
    assert_eq!(p.staged.len(), 1);
    assert_eq!(p.staged[&3], p3);
    let out2 = p.flush_patch(1_000_200).unwrap().expect("second patch");
    assert_eq!(out2.seq, 2);

    let state = read_state(&durable.join("state.json")).unwrap();
    assert_eq!(state.seq, 2);
    assert_eq!(state.db_size, 3 * PS as u64);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(&snapshot[2 * PS as usize..3 * PS as usize], &p3[..]);
}
