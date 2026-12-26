//! SQLite WAL parsing, ported from drivers/ts-sqlite/src/deltastream/wal.ts
//! (`captureWalChanges`). Only complete committed transactions are consumed;
//! uncommitted/torn frames stay in the WAL for a later attempt.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

pub const WAL_HDR: u64 = 32;
pub const FRAME_HDR: u64 = 24;
pub const WAL_MAGIC: u32 = 0x377f_0682;
pub const WAL_VERSION: u32 = 3007000;

fn be_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes[..4].try_into().unwrap())
}

pub fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{:02x}", b));
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalHeader {
    pub magic: u32,
    pub version: u32,
    pub page_size: u32,
    pub ckpt_seq: u32,
    pub salt: [u8; 8],
    pub checksum: (u32, u32),
    pub be: bool,
}

pub fn checksum_uses_be(magic: u32) -> bool {
    (magic & 1) == 1
}

pub fn wal_checksum(data: &[u8], init: Option<(u32, u32)>, be: bool) -> Result<(u32, u32), String> {
    if data.len() % 8 != 0 {
        return Err(format!(
            "walChecksum length {} not multiple of 8",
            data.len()
        ));
    }
    let (mut s1, mut s2) = init.unwrap_or((0, 0));
    for chunk in data.chunks_exact(8) {
        let (w0, w1) = if be {
            (be_u32(&chunk[0..4]), be_u32(&chunk[4..8]))
        } else {
            (
                u32::from_le_bytes(chunk[0..4].try_into().unwrap()),
                u32::from_le_bytes(chunk[4..8].try_into().unwrap()),
            )
        };
        s1 = s1.wrapping_add(w0).wrapping_add(s2);
        s2 = s2.wrapping_add(w1).wrapping_add(s1);
    }
    Ok((s1, s2))
}

pub fn parse_wal_header(buf: &[u8]) -> Result<WalHeader, String> {
    if buf.len() < WAL_HDR as usize {
        return Err("short WAL header".into());
    }
    let magic = be_u32(&buf[0..4]);
    let version = be_u32(&buf[4..8]);
    let page_size = be_u32(&buf[8..12]);
    let ckpt_seq = be_u32(&buf[12..16]);
    let mut salt = [0u8; 8];
    salt.copy_from_slice(&buf[16..24]);
    let stored = (be_u32(&buf[24..28]), be_u32(&buf[28..32]));
    if (magic & 0xffff_fffe) != WAL_MAGIC {
        return Err(format!("bad WAL magic 0x{:x}", magic));
    }
    if version != WAL_VERSION {
        return Err(format!("bad WAL version {}", version));
    }
    if !(512..=65536).contains(&page_size)
        || page_size < 512
        || page_size > 65536
        || (page_size & (page_size - 1)) != 0
    {
        return Err(format!("bad WAL page size {}", page_size));
    }
    let be = checksum_uses_be(magic);
    let calc = wal_checksum(&buf[0..24], None, be)?;
    if calc != stored {
        return Err("WAL header checksum mismatch".into());
    }
    Ok(WalHeader {
        magic,
        version,
        page_size,
        ckpt_seq,
        salt,
        checksum: stored,
        be,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WalCaptureState {
    pub valid: bool,
    /// Byte offset of the next unread frame.
    pub offset: u64,
    pub salt_hex: String,
    pub magic: u32,
    pub page_size: u32,
    pub be: bool,
    pub checksum: (u32, u32),
    pub frame_index: u64,
}

impl Default for WalCaptureState {
    fn default() -> Self {
        Self::empty()
    }
}

impl WalCaptureState {
    pub fn empty() -> Self {
        Self {
            valid: false,
            offset: WAL_HDR,
            salt_hex: String::new(),
            magic: 0,
            page_size: 0,
            be: false,
            checksum: (0, 0),
            frame_index: 0,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct CaptureLimits {
    pub max_pages: Option<u64>,
    pub max_bytes: Option<u64>,
    pub max_frames: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct WalCaptureResult {
    pub state: WalCaptureState,
    pub pages: BTreeMap<u32, Vec<u8>>,
    pub db_size_bytes: u64,
    pub commits: u64,
    pub frames: u64,
    pub chain_reset: bool,
    /// The WAL path was unlinked while this capture drained committed frames
    /// from the still-open inode. The main DB may already hold checkpointed
    /// pages that need a ReSync even when no new WAL header appeared.
    pub unlinked: bool,
    pub wal_size: u64,
}

fn empty_result(state: WalCaptureState, chain_reset: bool, wal_size: u64) -> WalCaptureResult {
    WalCaptureResult {
        state,
        pages: BTreeMap::new(),
        db_size_bytes: 0,
        commits: 0,
        frames: 0,
        chain_reset,
        unlinked: false,
        wal_size,
    }
}

/// Bytes from the first unread frame to the end of the WAL, or 0 when the
/// bytes after the captured position are stale tail from an older WAL
/// generation. SQLite reuses a WAL file without truncating it after a
/// checkpoint, so the file can be much larger than the current generation.
pub fn unread_wal_bytes<R: Read + Seek>(
    reader: &mut R,
    size: u64,
    prev_state: &WalCaptureState,
) -> u64 {
    if size < WAL_HDR + FRAME_HDR {
        return 0;
    }
    let mut hdr = [0u8; WAL_HDR as usize];
    if reader
        .seek(SeekFrom::Start(0))
        .and_then(|_| reader.read_exact(&mut hdr))
        .is_err()
    {
        return 0;
    }
    let Ok(header) = parse_wal_header(&hdr) else {
        return 0;
    };
    let salt_hex = hex_encode(&header.salt);
    let same_chain = prev_state.valid && prev_state.salt_hex == salt_hex;
    let start = if same_chain && prev_state.offset >= WAL_HDR && prev_state.offset <= size {
        prev_state.offset
    } else {
        WAL_HDR
    };
    if start + FRAME_HDR > size {
        return 0;
    }
    let mut frame_hdr = [0u8; FRAME_HDR as usize];
    if reader
        .seek(SeekFrom::Start(start))
        .and_then(|_| reader.read_exact(&mut frame_hdr))
        .is_err()
    {
        return 0;
    }
    let pgno = be_u32(&frame_hdr[0..4]);
    if pgno == 0 || frame_hdr[8..16] != header.salt {
        return 0;
    }
    size - start
}

/// Read newly committed WAL frames and coalesce modified pages into a
/// page -> latest-image map. Mirrors TS `captureWalChanges`.
///
/// This entry point opens the WAL per call (used by fixtures). Long-lived
/// publishers should hold a [`WalFollower`] so that a WAL unlinked by SQLite
/// on clean close can still be drained through the open file descriptor.
pub fn capture_wal_changes(
    wal_path: &Path,
    prev_state: &WalCaptureState,
    limits: &CaptureLimits,
) -> Result<WalCaptureResult, String> {
    match File::open(wal_path) {
        Ok(file) => capture_from_open_file(&file, prev_state, limits),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Ok(empty_result(prev_state.clone(), prev_state.valid, 0))
        }
        Err(e) => Err(format!("open {}: {}", wal_path.display(), e)),
    }
}

fn capture_from_open_file(
    file: &File,
    prev_state: &WalCaptureState,
    limits: &CaptureLimits,
) -> Result<WalCaptureResult, String> {
    let size = file
        .metadata()
        .map_err(|e| format!("stat WAL: {}", e))?
        .len();
    if size < WAL_HDR {
        return Ok(empty_result(prev_state.clone(), prev_state.valid, size));
    }
    let mut cursor = file;
    let mut hdr_buf = [0u8; WAL_HDR as usize];
    if let Err(e) = cursor
        .seek(SeekFrom::Start(0))
        .and_then(|_| cursor.read_exact(&mut hdr_buf))
    {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            return Ok(empty_result(prev_state.clone(), false, size));
        }
        return Err(format!("read WAL header: {}", e));
    }
    let header = match parse_wal_header(&hdr_buf) {
        Ok(h) => h,
        Err(_) => return Ok(empty_result(prev_state.clone(), false, size)),
    };
    let salt_hex = hex_encode(&header.salt);
    let same_chain = prev_state.valid
        && prev_state.magic == header.magic
        && prev_state.page_size == header.page_size
        && prev_state.salt_hex == salt_hex
        && prev_state.offset >= WAL_HDR
        && prev_state.offset <= size;
    let chain_reset = !same_chain;
    let start_offset = if same_chain {
        prev_state.offset
    } else {
        WAL_HDR
    };
    let start_cks = if same_chain {
        prev_state.checksum
    } else {
        header.checksum
    };
    let start_frame_index = if same_chain {
        prev_state.frame_index
    } else {
        0
    };

    let base_state = WalCaptureState {
        valid: true,
        offset: start_offset,
        salt_hex: salt_hex.clone(),
        magic: header.magic,
        page_size: header.page_size,
        be: header.be,
        checksum: start_cks,
        frame_index: start_frame_index,
    };
    if size <= start_offset {
        return Ok(empty_result(base_state, chain_reset, size));
    }

    let frame_size = FRAME_HDR + header.page_size as u64;
    let max_pages = limits.max_pages.unwrap_or(1 << 20).max(1);
    let max_bytes = limits.max_bytes.unwrap_or(u64::MAX);
    let hard_scan_cap = limits.max_frames.unwrap_or(16_000_000);

    let mut committed: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut pending: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut scan_offset = start_offset;
    let mut scan_cks = start_cks;
    let mut frames_seen: u64 = 0;
    let mut last_commit_frame: Option<u64> = None;
    let mut last_commit_cks: Option<(u32, u32)> = None;
    let mut last_commit_db_size_pages: u32 = 0;
    let mut commits: u64 = 0;
    let mut frame_buf = vec![0u8; frame_size as usize];

    while scan_offset + frame_size <= size && frames_seen < hard_scan_cap {
        if let Err(e) = cursor
            .seek(SeekFrom::Start(scan_offset))
            .and_then(|_| cursor.read_exact(&mut frame_buf))
        {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                break;
            }
            return Err(format!("read WAL frame: {}", e));
        }
        let pgno = be_u32(&frame_buf[0..4]);
        let db_size = be_u32(&frame_buf[4..8]);
        if pgno == 0 {
            break;
        }
        if frame_buf[8..16] != header.salt {
            break;
        }
        let stored = (be_u32(&frame_buf[16..20]), be_u32(&frame_buf[20..24]));
        let mut cks = match wal_checksum(&frame_buf[0..8], Some(scan_cks), header.be) {
            Ok(c) => c,
            Err(_) => break,
        };
        let page_end = FRAME_HDR as usize + header.page_size as usize;
        cks = match wal_checksum(
            &frame_buf[FRAME_HDR as usize..page_end],
            Some(cks),
            header.be,
        ) {
            Ok(c) => c,
            Err(_) => break,
        };
        if cks != stored {
            break;
        }
        pending.insert(pgno, frame_buf[FRAME_HDR as usize..page_end].to_vec());
        scan_cks = cks;
        frames_seen += 1;
        scan_offset += frame_size;
        if db_size > 0 {
            for (pg, data) in std::mem::take(&mut pending) {
                committed.insert(pg, data);
            }
            commits += 1;
            last_commit_frame = Some(frames_seen - 1);
            last_commit_cks = Some(scan_cks);
            last_commit_db_size_pages = db_size;
            if committed.len() as u64 >= max_pages
                || (committed.len() as u64).saturating_mul(header.page_size as u64) >= max_bytes
            {
                break;
            }
        }
    }

    let last_commit_frame = match last_commit_frame {
        Some(f) => f,
        None => return Ok(empty_result(base_state, chain_reset, size)),
    };
    let consumed_frames = last_commit_frame + 1;
    let next_offset = start_offset + consumed_frames * frame_size;
    let next_state = WalCaptureState {
        valid: true,
        offset: next_offset,
        salt_hex,
        magic: header.magic,
        page_size: header.page_size,
        be: header.be,
        checksum: last_commit_cks.unwrap(),
        frame_index: start_frame_index + consumed_frames,
    };
    Ok(WalCaptureResult {
        state: next_state,
        pages: committed,
        db_size_bytes: last_commit_db_size_pages as u64 * header.page_size as u64,
        commits,
        frames: consumed_frames,
        chain_reset,
        unlinked: false,
        wal_size: size,
    })
}

#[cfg(unix)]
struct HeldWal {
    file: File,
    dev: u64,
    ino: u64,
}

/// Long-lived WAL reader. On Unix it keeps the WAL file descriptor open
/// between captures, so when SQLite checkpoints and unlinks `-wal` on clean
/// close, the remaining committed frames can still be drained from the
/// unlinked inode before the follower switches to a newly created WAL.
pub struct WalFollower {
    path: std::path::PathBuf,
    #[cfg(unix)]
    held: Option<HeldWal>,
}

impl WalFollower {
    pub fn new(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
            #[cfg(unix)]
            held: None,
        }
    }

    /// Bytes visible through the still-open WAL descriptor, including a WAL
    /// that SQLite has already unlinked on clean shutdown.
    pub fn held_bytes(&self) -> Option<u64> {
        #[cfg(unix)]
        {
            let held = self.held.as_ref()?;
            let meta = held.file.metadata().ok()?;
            return Some(meta.len());
        }
        #[cfg(not(unix))]
        {
            None
        }
    }

    /// Unread WAL bytes for the current generation, ignoring stale tail
    /// frames left behind when SQLite reuses a WAL file after checkpoint.
    pub fn unread_bytes(&self, prev_state: &WalCaptureState) -> u64 {
        #[cfg(unix)]
        if let Some(held) = self.held.as_ref() {
            use std::os::unix::fs::MetadataExt;
            let use_held = match std::fs::metadata(&self.path) {
                Ok(m) => m.dev() == held.dev && m.ino() == held.ino,
                Err(_) => true,
            };
            if use_held {
                if let Ok(meta) = held.file.metadata() {
                    let mut reader = &held.file;
                    return unread_wal_bytes(&mut reader, meta.len(), prev_state);
                }
            }
        }
        let Ok(file) = File::open(&self.path) else {
            return 0;
        };
        let size = file.metadata().map(|m| m.len()).unwrap_or(0);
        let mut reader = &file;
        unread_wal_bytes(&mut reader, size, prev_state)
    }

    #[cfg(unix)]
    pub fn capture(
        &mut self,
        prev_state: &WalCaptureState,
        limits: &CaptureLimits,
    ) -> Result<WalCaptureResult, String> {
        use std::os::unix::fs::MetadataExt;
        if let Some(held) = self.held.as_ref() {
            match std::fs::metadata(&self.path) {
                Ok(m) if m.dev() == held.dev && m.ino() == held.ino => {}
                Ok(_) => {
                    // The path was replaced by a different file (for example
                    // an atomic rename of a fresh WAL): switch to the new one.
                    self.held = None;
                }
                Err(_) => {
                    // The WAL was unlinked. Drain what is left of the opened
                    // inode, then drop it so the next call opens the path.
                    let res = capture_from_open_file(&held.file, prev_state, limits);
                    self.held = None;
                    return res.map(|mut r| {
                        r.unlinked = true;
                        r
                    });
                }
            }
        }
        if self.held.is_none() {
            match File::open(&self.path) {
                Ok(file) => {
                    let meta = file
                        .metadata()
                        .map_err(|e| format!("stat {}: {}", self.path.display(), e))?;
                    self.held = Some(HeldWal {
                        file,
                        dev: meta.dev(),
                        ino: meta.ino(),
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Ok(empty_result(prev_state.clone(), prev_state.valid, 0));
                }
                Err(e) => return Err(format!("open {}: {}", self.path.display(), e)),
            }
        }
        let held = self.held.as_ref().expect("held WAL");
        capture_from_open_file(&held.file, prev_state, limits)
    }

    #[cfg(not(unix))]
    pub fn capture(
        &mut self,
        prev_state: &WalCaptureState,
        limits: &CaptureLimits,
    ) -> Result<WalCaptureResult, String> {
        capture_wal_changes(&self.path, prev_state, limits)
    }
}
