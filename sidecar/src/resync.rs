//! Page-level reconciliation between the local hot SQLite main DB and the
//! durable materialized snapshot.
//!
//! WAL tailing is only lossless while SQLite keeps the WAL append-only.
//! Checkpoints fold committed WAL pages into the main DB and then reset or
//! truncate the WAL; any frames the sidecar had not captured yet are gone from
//! the WAL. On a chain reset (or at startup) we diff the main DB page images
//! against `snapshot.db` and stage the changed pages plus the real logical DB
//! size. The size comes from the local DB itself so VACUUM/checkpoint shrinks
//! are applied instead of clamping to a previous maximum.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use std::time::SystemTime;

const SQLITE_MAGIC: &[u8; 16] = b"SQLite format 3\0";
const SQLITE_HEADER_LEN: usize = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResyncOutcome {
    pub pages: BTreeMap<u32, Vec<u8>>,
    pub db_size: u64,
    pub scanned_pages: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResyncResult {
    /// The local DB does not exist yet or has no SQLite header to compare.
    Skipped,
    /// The local DB changed while it was being scanned; retry on a later tick.
    Unstable,
    Done(ResyncOutcome),
}

fn parse_page_size(header: &[u8; SQLITE_HEADER_LEN]) -> Result<u32, String> {
    let raw = u16::from_be_bytes([header[16], header[17]]) as u32;
    let page_size = if raw == 1 { 65536 } else { raw };
    if !(512..=65536).contains(&page_size) || (page_size & (page_size - 1)) != 0 {
        return Err(format!("invalid SQLite page size {}", page_size));
    }
    Ok(page_size)
}

fn read_exact_at(file: &mut File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(buf)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
}

fn stamp(meta: &std::fs::Metadata) -> FileStamp {
    FileStamp {
        len: meta.len(),
        modified: meta.modified().ok(),
    }
}

/// Compare the local hot DB main file against the durable snapshot. Returns
/// `Skipped` for a missing/empty/not-yet-SQLite file, `Unstable` if the file
/// changed during the scan, and `Done` with every differing page and the
/// current logical size otherwise.
pub fn resync_from_local_db(
    local_db: &Path,
    snapshot_path: &Path,
    expected_page_size: u32,
) -> Result<ResyncResult, String> {
    let mut local = match File::open(local_db) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ResyncResult::Skipped),
        Err(e) => return Err(format!("open {}: {}", local_db.display(), e)),
    };
    let meta_before = local
        .metadata()
        .map_err(|e| format!("stat {}: {}", local_db.display(), e))?;
    let before = stamp(&meta_before);
    if before.len < SQLITE_HEADER_LEN as u64 {
        return Ok(ResyncResult::Skipped);
    }
    let mut header_before = [0u8; SQLITE_HEADER_LEN];
    if let Err(e) = read_exact_at(&mut local, 0, &mut header_before) {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            return Ok(ResyncResult::Unstable);
        }
        return Err(format!("read {}: {}", local_db.display(), e));
    }
    if &header_before[0..16] != SQLITE_MAGIC {
        return Ok(ResyncResult::Skipped);
    }
    let header_page_size = parse_page_size(&header_before)?;
    let page_size = if expected_page_size > 0 {
        if header_page_size != expected_page_size {
            return Err(format!(
                "local DB page_size {} does not match snapshot page_size {}",
                header_page_size, expected_page_size
            ));
        }
        expected_page_size
    } else {
        header_page_size
    };
    if before.len < page_size as u64 {
        return Ok(ResyncResult::Skipped);
    }
    if before.len % page_size as u64 != 0 {
        return Ok(ResyncResult::Unstable);
    }
    let local_pages = before.len / page_size as u64;

    let mut snapshot = match File::open(snapshot_path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(format!("open {}: {}", snapshot_path.display(), e))
        }
        Err(e) => return Err(format!("open {}: {}", snapshot_path.display(), e)),
    };
    let snapshot_len = snapshot
        .metadata()
        .map_err(|e| format!("stat {}: {}", snapshot_path.display(), e))?
        .len();

    let mut pages = BTreeMap::new();
    let page_len = page_size as usize;
    let mut local_buf = vec![0u8; page_len];
    let mut snapshot_buf = vec![0u8; page_len];
    for pgno in 1..=local_pages {
        let offset = (pgno - 1) * page_size as u64;
        if let Err(e) = read_exact_at(&mut local, offset, &mut local_buf) {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                return Ok(ResyncResult::Unstable);
            }
            return Err(format!("read {}: {}", local_db.display(), e));
        }
        let snapshot_has_page = offset + page_size as u64 <= snapshot_len
            && read_exact_at(&mut snapshot, offset, &mut snapshot_buf).is_ok();
        if !snapshot_has_page || snapshot_buf[..] != local_buf[..] {
            pages.insert(pgno as u32, local_buf.clone());
        }
    }

    let meta_after = local
        .metadata()
        .map_err(|e| format!("stat {}: {}", local_db.display(), e))?;
    if stamp(&meta_after) != before {
        return Ok(ResyncResult::Unstable);
    }
    let mut header_after = [0u8; SQLITE_HEADER_LEN];
    if read_exact_at(&mut local, 0, &mut header_after).is_err() || header_after != header_before {
        return Ok(ResyncResult::Unstable);
    }

    Ok(ResyncResult::Done(ResyncOutcome {
        pages,
        db_size: before.len,
        scanned_pages: local_pages,
    }))
}
