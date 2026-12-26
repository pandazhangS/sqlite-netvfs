//! Native (Rust) publisher sidecar for sqlite-netvfs SnapshotApply.
//!
//! Shape B of docs/incremental-sync-pod-integration.md: the application keeps
//! writing its local hot SQLite database, while this sidecar owns `durableDir`
//! (lease, patch journal writes, snapshot page applies, state.json advances).

pub mod control;
pub mod crc32;
pub mod downgrade;
pub mod format;
pub mod lease;
pub mod publisher;
pub mod resync;
pub mod time;
pub mod wal;
