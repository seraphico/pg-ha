//! WAL (Write-Ahead Log) persistence layer for Raft log entries.
//!
//! Replaces the previous full-JSON serialization approach with incremental
//! append-only writes and periodic compaction.
//!
//! # File Format
//!
//! A WAL file consists of consecutive binary records:
//!
//! ```text
//! ┌──────────┬──────────┬─────────────┬──────────────┬──────────┐
//! │ magic(2) │ type(1)  │ length(4)   │ payload(N)   │ crc32(4) │
//! └──────────┴──────────┴─────────────┴──────────────┴──────────┘
//!   0x52 0x41   u8        u32 LE        bincode bytes   u32 LE
//! ```
//!
//! - `magic`: Fixed bytes `0x52, 0x41` ("RA") to identify valid record boundaries
//! - `type`: Record type (Append=1, Purge=2, Truncate=3, Header=4, Identity=5)
//! - `length`: Payload byte count (little-endian u32)
//! - `payload`: bincode-serialized data
//! - `crc32`: CRC32 checksum over `[type, length, payload]`
//!
//! # Format version
//!
//! A file written by this build starts with one `Header` record whose payload
//! is the bincode-encoded [`HeaderPayload`]: `format_version` (u32), the
//! node's `node_id` (u64, non-zero) and an optional `cluster_id` (u128). Only
//! [`WAL_FORMAT_VERSION`] is read. A file whose first record is not a `Header`
//! (version 0) and a file with an older header (version 1, a 4-byte payload)
//! make [`replay_wal`] fail with [`UnsupportedFormatVersion`]: older formats
//! are not migrated and the cluster must be rebuilt. A header naming a newer
//! version fails the same way. The file is never interpreted by guessing and
//! never truncated. Compaction rewrites the file and writes a `Header` that
//! carries the full identity.
//!
//! | version | layout |
//! |---------|--------|
//! | 0 | records only, no header (builds before versions existed); refused |
//! | 1 | `Header{format_version}` first, then Append / Purge / Truncate; refused |
//! | 2 | `Header{format_version, node_id, cluster_id?}` first, then Append / Purge / Truncate / Identity |
//!
//! # Node identity
//!
//! `node_id` is generated when the file is created and never changes. The
//! `cluster_id` is assigned once: [`WalWriter::set_cluster_id`] appends an
//! `Identity` record and fsyncs it. On replay an `Identity` record is valid
//! only before the first Append / Purge / Truncate record; the same value
//! again is accepted, a different value or a late record is
//! [`WalCorrupted`]. A new file's `Header` and its directory entry are fsynced
//! before [`WalWriter::open`] returns, so an id nobody has seen is the only
//! kind that can be lost.
//!
//! # Crash Recovery
//!
//! A crash can only damage the bytes written after the last fsync, which are
//! always at the end of the file. Replay therefore tells two cases apart when
//! it meets a record it cannot read (incomplete, bad magic, bad length, CRC
//! mismatch):
//!
//! - nothing after it is a valid record: a torn tail. It is discarded. Those
//!   entries were never fsynced, so they were never acknowledged to Raft.
//! - a valid record follows it: the damage is in the middle of the file.
//!   Replay fails with [`WalCorrupted`] instead of dropping the records after
//!   it, which may be committed entries.
//!
//! A record whose CRC is valid but whose content cannot be used (unknown
//! record type, undecodable payload, a `Header` after the first record) was
//! not produced by a torn write and also fails with [`WalCorrupted`].
//!
//! [`WalWriter::open`] truncates a torn tail back to [`WalReplayResult::valid_len`]
//! before appending, so subsequent records are never written after garbage.
//! It never truncates a file that replay refused.
//!
//! # Compaction
//!
//! When WAL file size exceeds [`COMPACTION_THRESHOLD`], the current in-memory
//! BTreeMap is snapshot-written to a temporary file, then atomically renamed
//! to replace the old WAL.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use openraft::LogId;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::store::{LogEntry, NodeId};

// ─────────────────── Constants ───────────────────

/// Magic bytes "RA" (Raft Append) marking the start of a valid record.
const WAL_MAGIC: [u8; 2] = [0x52, 0x41];

/// Record header size: magic(2) + type(1) + length(4) = 7 bytes.
const HEADER_SIZE: usize = 2 + 1 + 4;

/// CRC32 checksum size in bytes.
const CRC_SIZE: usize = 4;

/// Reject payloads larger than this during replay (guards against corrupt length fields).
const MAX_PAYLOAD_SIZE: usize = 16 * 1024 * 1024;

/// On-disk format version written by this build (see the module docs).
pub const WAL_FORMAT_VERSION: u32 = 2;

/// Compaction is triggered when WAL file size exceeds this threshold (4 MB).
pub const COMPACTION_THRESHOLD: u64 = 4 * 1024 * 1024;

// ─────────────────── Record Type ───────────────────

/// WAL record type, corresponding to the three log mutation operations in openraft.
///
/// `#[repr(u8)]` ensures the discriminant can be directly written as a single byte.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordType {
    /// Append a Raft log entry (maps to `RaftStorage::append_to_log`).
    Append = 1,
    /// Purge all entries with index <= target (maps to `RaftStorage::purge_logs_upto`).
    Purge = 2,
    /// Truncate all entries with index >= target (maps to `RaftStorage::delete_conflict_logs_since`).
    Truncate = 3,
    /// File header carrying the format version and node identity; only valid as the first record.
    Header = 4,
    /// Assigns the cluster id; valid once, before any log record.
    Identity = 5,
}

impl RecordType {
    /// Reconstruct from a raw byte read from disk.
    ///
    /// Returns `None` for invalid values, indicating file corruption.
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Append),
            2 => Some(Self::Purge),
            3 => Some(Self::Truncate),
            4 => Some(Self::Header),
            5 => Some(Self::Identity),
            _ => None,
        }
    }
}

// ─────────────────── Payload Structs ───────────────────

/// WAL payload for a Purge operation.
///
/// Records the fact that all log entries with index <= `log_id.index` have been removed.
#[derive(Serialize, Deserialize)]
pub struct PurgePayload {
    /// Full LogId required by openraft (includes leader_id); purge is inclusive of `index`.
    pub log_id: LogId<NodeId>,
}

/// WAL payload for a Truncate operation.
///
/// Records the removal of all log entries with index >= `since_index`
/// (caused by leader conflict rollback).
#[derive(Serialize, Deserialize)]
pub struct TruncatePayload {
    /// Truncate from this index onwards (inclusive).
    pub since_index: u64,
}

/// WAL payload for the file header (format version 2).
#[derive(Serialize, Deserialize)]
pub struct HeaderPayload {
    /// Format version of the file (see [`WAL_FORMAT_VERSION`]).
    pub format_version: u32,
    /// This node's id; never zero.
    pub node_id: NodeId,
    /// The cluster this node belongs to; `None` until it is assigned.
    pub cluster_id: Option<u128>,
}

/// The leading field of every header version, read first so that an older
/// header (version 1 has only this field) is reported as too old rather than
/// as an undecodable payload.
#[derive(Deserialize)]
struct HeaderVersionPrefix {
    format_version: u32,
}

/// WAL payload for an `Identity` record.
#[derive(Serialize, Deserialize)]
pub struct IdentityPayload {
    pub cluster_id: u128,
}

/// Who this node is: the id fixed when the WAL was created and the cluster id
/// once it has been assigned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity {
    pub node_id: NodeId,
    pub cluster_id: Option<u128>,
}

/// Error returned (wrapped in `io::Error`, kind `InvalidData`) when a file
/// declares a format version newer than this build understands.
#[derive(Debug)]
pub struct UnsupportedFormatVersion {
    pub found: u32,
    pub supported: u32,
}

impl std::fmt::Display for UnsupportedFormatVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.found < self.supported {
            write!(
                f,
                "raft_log.wal has format_version {}; this build reads only format_version {} \
                 (older formats are not migrated: rebuild the cluster); refusing to read it",
                self.found, self.supported
            )
        } else {
            write!(
                f,
                "raft_log.wal has format_version {}, this build supports up to {}; refusing to read it",
                self.found, self.supported
            )
        }
    }
}

impl std::error::Error for UnsupportedFormatVersion {}

/// Error returned (wrapped in `io::Error`, kind `InvalidData`) when the file
/// is damaged somewhere other than a torn tail (see the module docs).
#[derive(Debug)]
pub struct WalCorrupted {
    /// Byte offset of the record that could not be used.
    pub offset: u64,
    pub reason: String,
}

impl std::fmt::Display for WalCorrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "raft_log.wal is damaged at byte offset {}: {}; refusing to read it \
             (only the end of the file can be torn by a crash)",
            self.offset, self.reason
        )
    }
}

impl std::error::Error for WalCorrupted {}

fn corrupted(offset: u64, reason: impl Into<String>) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        WalCorrupted {
            offset,
            reason: reason.into(),
        },
    )
}

/// True when `e` was produced by an unsupported WAL format version.
pub fn is_unsupported_version(e: &io::Error) -> bool {
    e.get_ref()
        .is_some_and(|inner| inner.is::<UnsupportedFormatVersion>())
}

// ─────────────────── Replay Result ───────────────────

/// Result of replaying a WAL file, representing the reconstructed log state.
///
/// Used by `MemStore::new_persistent()` at startup to replace JSON-based loading.
pub struct WalReplayResult {
    /// Reconstructed Raft log entries (key = log index).
    pub log: BTreeMap<u64, LogEntry>,
    /// The LogId from the last Purge record, if any.
    pub last_purged: Option<LogId<NodeId>>,
    /// Byte offset after the last successfully validated record (for truncating torn tails).
    pub valid_len: u64,
    /// Format version of the file: the header's value, or 0 for an empty file.
    pub format_version: u32,
    /// Identity from the header and `Identity` records; `None` when the file
    /// has no valid header (absent, empty, or only a torn header).
    pub identity: Option<Identity>,
    /// True once an Append / Purge / Truncate record was seen.
    pub has_log_records: bool,
}

// ─────────────────── WalWriter ───────────────────

/// Append-only WAL file writer for Raft log persistence.
///
/// Writes log mutations incrementally to disk and performs compaction
/// when the file grows beyond [`COMPACTION_THRESHOLD`].
///
/// # Durability
///
/// - [`append_record`](Self::append_record): write + flush + fsync (single-op durable)
/// - [`append_record_buffered`](Self::append_record_buffered) + [`sync`](Self::sync):
///   batch several records then fsync once
pub struct WalWriter {
    /// Buffered file writer to reduce syscall frequency.
    writer: BufWriter<File>,
    /// WAL file path (used for atomic rename during compaction).
    path: PathBuf,
    /// Current file size tracked in memory to avoid frequent stat calls.
    file_size: u64,
    /// Identity written to disk; the cluster id is updated only after its
    /// record is fsynced.
    identity: Identity,
    /// True once a log record is in the file (an `Identity` record may no
    /// longer be appended).
    has_log_records: bool,
}

impl WalWriter {
    /// Open or create the WAL file in append mode, generating a random
    /// `node_id` when the file has none yet.
    ///
    /// Replays existing content, truncates any torn tail, then opens for append.
    pub fn open(path: PathBuf) -> io::Result<(Self, WalReplayResult)> {
        Self::open_with(path, random_node_id)
    }

    /// Like [`open`](Self::open), with the source of a new `node_id`.
    ///
    /// `new_node_id` runs only when the file has no valid header (new, empty or
    /// torn header), and before the file is truncated or created, so an error
    /// from it leaves the directory as it was. A new file's header and the
    /// directory are fsynced before this returns.
    pub fn open_with(
        path: PathBuf,
        new_node_id: impl FnOnce() -> io::Result<NodeId>,
    ) -> io::Result<(Self, WalReplayResult)> {
        let replayed = replay_wal(&path)?;
        let new_identity = match replayed.identity {
            Some(_) => None,
            None => Some(Identity {
                node_id: new_node_id()?,
                cluster_id: None,
            }),
        };
        if path.exists() {
            let meta_len = std::fs::metadata(&path)?.len();
            if meta_len > replayed.valid_len {
                let f = OpenOptions::new().write(true).open(&path)?;
                f.set_len(replayed.valid_len)?;
                f.sync_all()?;
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let file_size = file.metadata()?.len();
        let mut writer = Self {
            writer: BufWriter::new(file),
            path,
            file_size,
            identity: replayed
                .identity
                .or(new_identity)
                .expect("one of the two is set"),
            has_log_records: replayed.has_log_records,
        };
        if new_identity.is_some() {
            writer.append_record(RecordType::Header, &header_payload(&writer.identity)?)?;
            sync_parent_dir(&writer.path)?;
            writer.fault("wal:post_create_dir_fsync")?;
        }
        Ok((writer, replayed))
    }

    /// The identity as written to disk.
    pub fn identity(&self) -> Identity {
        self.identity
    }

    /// Assign the cluster id: append an `Identity` record and fsync it.
    ///
    /// Single assignment: the same value again does nothing, a different value
    /// or a file that already holds log records is an error and nothing is
    /// written. The in-memory identity changes only after the fsync, so the
    /// caller must not act on the id before this returns `Ok`. After an `Err`
    /// the file may end in partial bytes; the caller must treat it as fatal.
    pub fn set_cluster_id(&mut self, cluster_id: u128) -> io::Result<()> {
        if cluster_id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cluster_id must not be zero",
            ));
        }
        match self.identity.cluster_id {
            Some(current) if current == cluster_id => return Ok(()),
            Some(current) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "cluster_id is already {current:032x}, refusing to change it to {cluster_id:032x}"
                    ),
                ));
            }
            None => {}
        }
        if self.has_log_records {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cluster_id must be set before the first Raft log record",
            ));
        }
        let payload =
            bincode::serialize(&IdentityPayload { cluster_id }).map_err(io::Error::other)?;
        self.append_record(RecordType::Identity, &payload)?;
        self.identity.cluster_id = Some(cluster_id);
        Ok(())
    }

    /// Append a single WAL record and fsync to disk.
    pub fn append_record(&mut self, record_type: RecordType, payload: &[u8]) -> io::Result<()> {
        self.append_record_buffered(record_type, payload)?;
        self.sync()
    }

    /// Append a record to the buffer without fsync.
    ///
    /// Call [`sync`](Self::sync) after a batch to make writes durable.
    pub fn append_record_buffered(
        &mut self,
        record_type: RecordType,
        payload: &[u8],
    ) -> io::Result<()> {
        self.fault("wal:pre_write")?;
        write_record_bytes(&mut self.writer, record_type, payload)?;
        if matches!(
            record_type,
            RecordType::Append | RecordType::Purge | RecordType::Truncate
        ) {
            self.has_log_records = true;
        }
        self.file_size += (HEADER_SIZE + payload.len() + CRC_SIZE) as u64;
        Ok(())
    }

    /// Flush buffered writes and fsync the underlying file.
    pub fn sync(&mut self) -> io::Result<()> {
        self.writer.flush()?;
        self.fault("wal:post_flush")?;
        self.writer.get_ref().sync_all()?;
        self.fault("wal:post_fsync")?;
        Ok(())
    }

    /// Test-only crash point (see `crate::fault`); a no-op in production builds.
    #[cfg(test)]
    fn fault(&self, label: &str) -> io::Result<()> {
        match self.path.parent() {
            Some(dir) => crate::fault::hit(dir, label),
            None => Ok(()),
        }
    }

    #[cfg(not(test))]
    #[inline(always)]
    fn fault(&self, _label: &str) -> io::Result<()> {
        Ok(())
    }

    /// Returns the current WAL file size in bytes.
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Compact the WAL by writing a fresh snapshot of the current log state.
    ///
    /// Process:
    /// 1. Flush any pending buffered writes on the live writer
    /// 2. Write all valid entries (and optionally a Purge record) to a temp file
    /// 3. fsync the temp file
    /// 4. Atomically rename it over the current WAL
    /// 5. fsync the parent directory
    /// 6. Reopen the new file in append mode
    ///
    /// If compaction fails at any step before rename, the old WAL remains intact.
    pub fn compact(
        &mut self,
        log: &BTreeMap<u64, LogEntry>,
        last_purged: Option<LogId<NodeId>>,
    ) -> io::Result<()> {
        // Ensure buffered appends are not lost when we drop/replace the writer.
        self.writer.flush()?;

        self.fault("wal_compact:pre_tmp")?;
        let compact_path = self.path.with_extension("compact");
        {
            let file = File::create(&compact_path)?;
            let mut tmp_writer = BufWriter::new(file);

            write_record_bytes(
                &mut tmp_writer,
                RecordType::Header,
                &header_payload(&self.identity)?,
            )?;

            if let Some(log_id) = last_purged {
                let purge = PurgePayload { log_id };
                let payload = bincode::serialize(&purge).map_err(io::Error::other)?;
                write_record_bytes(&mut tmp_writer, RecordType::Purge, &payload)?;
            }

            for entry in log.values() {
                let payload = bincode::serialize(entry).map_err(io::Error::other)?;
                write_record_bytes(&mut tmp_writer, RecordType::Append, &payload)?;
            }

            tmp_writer.flush()?;
            tmp_writer.get_ref().sync_all()?;
        }

        self.fault("wal_compact:post_tmp_fsync")?;
        std::fs::rename(&compact_path, &self.path)?;
        self.fault("wal_compact:post_rename")?;

        if let Some(parent) = self.path.parent() {
            // Open the directory (do NOT create — parent is a directory).
            let dir = File::open(parent)?;
            dir.sync_all()?;
        }
        self.fault("wal_compact:post_dir_fsync")?;

        let file = OpenOptions::new().append(true).open(&self.path)?;
        let file_size = file.metadata()?.len();
        self.writer = BufWriter::new(file);
        self.file_size = file_size;

        Ok(())
    }
}

fn header_payload(identity: &Identity) -> io::Result<Vec<u8>> {
    bincode::serialize(&HeaderPayload {
        format_version: WAL_FORMAT_VERSION,
        node_id: identity.node_id,
        cluster_id: identity.cluster_id,
    })
    .map_err(io::Error::other)
}

/// A random non-zero node id from the operating system.
pub(crate) fn random_node_id() -> io::Result<NodeId> {
    loop {
        let mut bytes = [0u8; 8];
        getrandom::fill(&mut bytes)
            .map_err(|e| io::Error::other(format!("cannot read random bytes for node_id: {e}")))?;
        let id = NodeId::from_le_bytes(bytes);
        if id != 0 {
            return Ok(id);
        }
    }
}

/// A random non-zero cluster id from the operating system.
pub fn random_cluster_id() -> io::Result<u128> {
    loop {
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).map_err(|e| {
            io::Error::other(format!("cannot read random bytes for cluster_id: {e}"))
        })?;
        let id = u128::from_le_bytes(bytes);
        if id != 0 {
            return Ok(id);
        }
    }
}

/// fsync the directory holding `path`, so a created or renamed file survives a crash.
fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()
}

/// Write one record (header + payload + CRC) to `writer` without flush/fsync.
fn write_record_bytes(
    writer: &mut impl Write,
    record_type: RecordType,
    payload: &[u8],
) -> io::Result<()> {
    let length = payload.len() as u32;

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[record_type as u8]);
    hasher.update(&length.to_le_bytes());
    hasher.update(payload);
    let crc = hasher.finalize();

    writer.write_all(&WAL_MAGIC)?;
    writer.write_all(&[record_type as u8])?;
    writer.write_all(&length.to_le_bytes())?;
    writer.write_all(payload)?;
    writer.write_all(&crc.to_le_bytes())?;
    Ok(())
}

// ─────────────────── Replay ───────────────────

/// Replay a WAL file from the beginning, reconstructing the log state.
///
/// Returns an empty result if the file does not exist (first startup).
/// Discards a torn tail; fails with [`WalCorrupted`] on any other damage and
/// with [`UnsupportedFormatVersion`] on a newer header (see the module docs).
pub fn replay_wal(path: &Path) -> io::Result<WalReplayResult> {
    let mut result = WalReplayResult {
        log: BTreeMap::new(),
        last_purged: None,
        valid_len: 0,
        format_version: 0,
        identity: None,
        has_log_records: false,
    };

    // The file is bounded by compaction (a few MiB) and its entries are held
    // in memory anyway, so reading it whole keeps the scan below simple.
    let buf = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(result),
        Err(e) => return Err(e),
    };

    let mut pos = 0usize;
    while pos < buf.len() {
        let offset = pos as u64;
        let Some((type_byte, payload, record_len)) = parse_record(&buf[pos..]) else {
            if let Some(next) = find_valid_record(&buf[pos + 1..]) {
                return Err(corrupted(
                    offset,
                    format!(
                        "unreadable record followed by a valid record at byte offset {}",
                        pos + 1 + next
                    ),
                ));
            }
            warn!(
                "WAL replay: discarding a torn tail of {} bytes at byte offset {offset}",
                buf.len() - pos
            );
            break;
        };
        let record_type = RecordType::from_u8(type_byte)
            .ok_or_else(|| corrupted(offset, format!("unknown record type {type_byte}")))?;
        apply_record(&mut result, record_type, payload).map_err(|e| {
            if is_unsupported_version(&e) {
                e
            } else {
                corrupted(offset, e.to_string())
            }
        })?;
        pos += record_len;
        result.valid_len = pos as u64;
    }
    Ok(result)
}

/// Parse one framed record at the start of `buf`.
///
/// Returns `(type byte, payload, record length)` when the magic, length and
/// CRC are all valid, and `None` for anything else (incomplete or damaged).
/// The type byte is not interpreted here.
fn parse_record(buf: &[u8]) -> Option<(u8, &[u8], usize)> {
    let header = buf.get(..HEADER_SIZE)?;
    if header[0..2] != WAL_MAGIC {
        return None;
    }
    let length = u32::from_le_bytes(header[3..7].try_into().ok()?) as usize;
    if length > MAX_PAYLOAD_SIZE {
        return None;
    }
    let record_len = HEADER_SIZE + length + CRC_SIZE;
    let record = buf.get(..record_len)?;
    let payload = &record[HEADER_SIZE..HEADER_SIZE + length];
    let stored_crc = u32::from_le_bytes(record[HEADER_SIZE + length..].try_into().ok()?);

    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&header[2..7]);
    hasher.update(payload);
    (hasher.finalize() == stored_crc).then_some((header[2], payload, record_len))
}

/// Offset in `buf` of the first position where a valid record starts, if any.
fn find_valid_record(buf: &[u8]) -> Option<usize> {
    (0..buf.len()).find(|&i| buf[i..].starts_with(&WAL_MAGIC) && parse_record(&buf[i..]).is_some())
}

fn unsupported_version(found: u32) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        UnsupportedFormatVersion {
            found,
            supported: WAL_FORMAT_VERSION,
        },
    )
}

/// Apply a single WAL record to the replay result.
///
/// A record that cannot be applied is returned as an error; the caller
/// reports it as corruption (its CRC was valid, so it is not a torn write).
fn apply_record(
    result: &mut WalReplayResult,
    record_type: RecordType,
    payload: &[u8],
) -> io::Result<()> {
    // The first record must be a header; a file that starts with anything
    // else was written before versions existed (version 0).
    if result.valid_len == 0 && record_type != RecordType::Header {
        return Err(unsupported_version(0));
    }
    match record_type {
        RecordType::Header => {
            // Only valid as the very first record.
            if result.valid_len != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "header record after the first record",
                ));
            }
            // Read the version alone first: version 1 has no other field.
            let prefix = bincode::deserialize::<HeaderVersionPrefix>(payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if prefix.format_version != WAL_FORMAT_VERSION {
                return Err(unsupported_version(prefix.format_version));
            }
            let header = bincode::deserialize::<HeaderPayload>(payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if header.node_id == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "header has node_id 0",
                ));
            }
            if header.cluster_id == Some(0) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "header has cluster_id 0",
                ));
            }
            result.format_version = header.format_version;
            result.identity = Some(Identity {
                node_id: header.node_id,
                cluster_id: header.cluster_id,
            });
        }
        RecordType::Identity => {
            let identity = bincode::deserialize::<IdentityPayload>(payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let current = result
                .identity
                .as_mut()
                .expect("the first record is a header");
            if result.has_log_records {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Identity record after log records",
                ));
            }
            if identity.cluster_id == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Identity record has cluster_id 0",
                ));
            }
            match current.cluster_id {
                None => current.cluster_id = Some(identity.cluster_id),
                Some(c) if c == identity.cluster_id => {}
                Some(c) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "conflicting cluster_id: {} then {}",
                            crate::bootstrap::fmt_cluster_id(c),
                            crate::bootstrap::fmt_cluster_id(identity.cluster_id)
                        ),
                    ));
                }
            }
        }
        RecordType::Append => {
            let entry = bincode::deserialize::<LogEntry>(payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            result.log.insert(entry.log_id.index, entry);
            result.has_log_records = true;
        }
        RecordType::Purge => {
            let purge = bincode::deserialize::<PurgePayload>(payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            result.log.retain(|&idx, _| idx > purge.log_id.index);
            result.last_purged = Some(purge.log_id);
            result.has_log_records = true;
        }
        RecordType::Truncate => {
            let truncate = bincode::deserialize::<TruncatePayload>(payload)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            result.log.retain(|&idx, _| idx < truncate.since_index);
            result.has_log_records = true;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_wal_path(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("pg-ha-wal-{label}-{nanos}.wal"))
    }

    #[test]
    fn roundtrip_truncate_records() {
        let path = temp_wal_path("roundtrip");
        let _ = std::fs::remove_file(&path);

        {
            let (mut w, _) = WalWriter::open(path.clone()).unwrap();
            let p1 = bincode::serialize(&TruncatePayload { since_index: 9 }).unwrap();
            let p2 = bincode::serialize(&TruncatePayload { since_index: 3 }).unwrap();
            w.append_record_buffered(RecordType::Truncate, &p1).unwrap();
            w.append_record_buffered(RecordType::Truncate, &p2).unwrap();
            w.sync().unwrap();
            assert!(w.file_size() > 0);
        }

        let replayed = replay_wal(&path).unwrap();
        assert_eq!(replayed.valid_len, std::fs::metadata(&path).unwrap().len());
        // Truncate payloads do not insert into `log`, but both records must validate.
        assert!(replayed.valid_len > 0);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn open_truncates_torn_tail_then_allows_append() {
        let path = temp_wal_path("torn");
        let _ = std::fs::remove_file(&path);

        {
            let (mut w, _) = WalWriter::open(path.clone()).unwrap();
            let payload = bincode::serialize(&TruncatePayload { since_index: 9 }).unwrap();
            w.append_record(RecordType::Truncate, &payload).unwrap();
        }

        let good_len = std::fs::metadata(&path).unwrap().len();

        // Simulate a crash mid-write: append an incomplete header.
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0x52, 0x41, 0x01, 0xff]).unwrap();
            f.sync_all().unwrap();
        }
        assert!(std::fs::metadata(&path).unwrap().len() > good_len);

        // Re-open must truncate the garbage before appending.
        {
            let (mut w, replayed) = WalWriter::open(path.clone()).unwrap();
            assert_eq!(replayed.valid_len, good_len);
            assert_eq!(std::fs::metadata(&path).unwrap().len(), good_len);

            let payload = bincode::serialize(&TruncatePayload { since_index: 3 }).unwrap();
            w.append_record(RecordType::Truncate, &payload).unwrap();
        }

        let again = replay_wal(&path).unwrap();
        assert_eq!(again.valid_len, std::fs::metadata(&path).unwrap().len());
        assert!(again.valid_len > good_len);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rejects_oversized_payload_length() {
        let path = temp_wal_path("oversized");
        let _ = std::fs::remove_file(&path);

        // Craft a header claiming a huge payload (no valid body).
        {
            let mut f = File::create(&path).unwrap();
            f.write_all(&WAL_MAGIC).unwrap();
            f.write_all(&[RecordType::Truncate as u8]).unwrap();
            f.write_all(&(u32::MAX).to_le_bytes()).unwrap();
            f.sync_all().unwrap();
        }

        let replayed = replay_wal(&path).unwrap();
        assert_eq!(replayed.valid_len, 0);

        let _ = std::fs::remove_file(&path);
    }
    fn blank(index: u64) -> LogEntry {
        openraft::Entry {
            log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
            payload: openraft::EntryPayload::Blank,
        }
    }

    /// Write `records` as a file without a header (the version 0 layout).
    fn write_v0(path: &Path, indexes: &[u64]) {
        let mut f = File::create(path).unwrap();
        for i in indexes {
            let payload = bincode::serialize(&blank(*i)).unwrap();
            write_record_bytes(&mut f, RecordType::Append, &payload).unwrap();
        }
        f.sync_all().unwrap();
    }

    /// The header payload of version 1 (what the v0.2.0 binaries wrote).
    #[derive(Serialize)]
    struct HeaderV1 {
        format_version: u32,
    }

    fn header_bytes(node_id: NodeId, cluster_id: Option<u128>) -> Vec<u8> {
        bincode::serialize(&HeaderPayload {
            format_version: WAL_FORMAT_VERSION,
            node_id,
            cluster_id,
        })
        .unwrap()
    }

    fn record_bytes(record_type: RecordType, payload: &[u8]) -> Vec<u8> {
        let mut v = Vec::new();
        write_record_bytes(&mut v, record_type, payload).unwrap();
        v
    }

    fn identity_bytes(cluster_id: u128) -> Vec<u8> {
        record_bytes(
            RecordType::Identity,
            &bincode::serialize(&IdentityPayload { cluster_id }).unwrap(),
        )
    }

    fn append_bytes(index: u64) -> Vec<u8> {
        record_bytes(
            RecordType::Append,
            &bincode::serialize(&blank(index)).unwrap(),
        )
    }

    fn write_file(path: &Path, parts: &[Vec<u8>]) {
        std::fs::write(path, parts.concat()).unwrap();
    }

    const NODE: NodeId = 0x8000_0000_0000_0007;
    const CLUSTER: u128 = 0x0123_4567_89ab_cdef_0011_2233_4455_6677;

    fn assert_refused_untouched(path: &Path, check: impl Fn(&io::Error)) {
        let before = std::fs::read(path).unwrap();
        let err = replay_wal(path).err().expect("replay must refuse");
        check(&err);
        let err = WalWriter::open(path.to_path_buf())
            .err()
            .expect("open must refuse");
        check(&err);
        assert_eq!(
            std::fs::read(path).unwrap(),
            before,
            "file must be untouched"
        );
    }

    #[test]
    fn new_file_starts_with_a_header_v2_without_cluster_id() {
        let path = temp_wal_path("header");
        let _ = std::fs::remove_file(&path);
        let node_id = {
            let (mut w, replayed) = WalWriter::open(path.clone()).unwrap();
            assert_eq!(replayed.valid_len, 0);
            assert!(replayed.identity.is_none());
            assert_ne!(w.identity().node_id, 0);
            assert_eq!(w.identity().cluster_id, None);
            let payload = bincode::serialize(&blank(1)).unwrap();
            w.append_record(RecordType::Append, &payload).unwrap();
            w.identity().node_id
        };
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(&bytes[..2], &WAL_MAGIC);
        assert_eq!(bytes[2], RecordType::Header as u8);
        // format_version(4) + node_id(8) + Option tag(1) = 13, record = 24.
        assert_eq!(&bytes[3..7], &13u32.to_le_bytes());
        assert_eq!(&bytes[7..11], &2u32.to_le_bytes());
        assert_eq!(&bytes[11..19], &node_id.to_le_bytes());
        assert_eq!(bytes[19], 0);
        let replayed = replay_wal(&path).unwrap();
        assert_eq!(replayed.format_version, WAL_FORMAT_VERSION);
        assert_eq!(replayed.log.keys().copied().collect::<Vec<_>>(), [1]);
        assert!(replayed.has_log_records);
        assert_eq!(
            replayed.identity,
            Some(Identity {
                node_id,
                cluster_id: None
            })
        );
        // Reopening keeps the id and does not write a second header.
        let (w, again) = WalWriter::open(path.clone()).unwrap();
        assert_eq!(w.identity().node_id, node_id);
        assert_eq!(again.valid_len, std::fs::metadata(&path).unwrap().len());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn header_with_cluster_id_is_40_bytes() {
        let path = temp_wal_path("header-cluster");
        write_file(
            &path,
            &[record_bytes(
                RecordType::Header,
                &header_bytes(NODE, Some(CLUSTER)),
            )],
        );
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 40);
        let replayed = replay_wal(&path).unwrap();
        assert_eq!(
            replayed.identity,
            Some(Identity {
                node_id: NODE,
                cluster_id: Some(CLUSTER)
            })
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn version_0_file_is_refused_as_older_and_left_untouched() {
        let path = temp_wal_path("v0");
        write_v0(&path, &[1, 2]);
        assert_refused_untouched(&path, |e| {
            assert!(is_unsupported_version(e), "{e}");
            let msg = e.to_string();
            assert!(msg.contains("format_version 0"), "{msg}");
            assert!(
                msg.contains("not migrated") && msg.contains("rebuild"),
                "{msg}"
            );
        });
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn version_1_file_with_a_4_byte_header_is_refused_as_older() {
        let path = temp_wal_path("v1");
        write_file(
            &path,
            &[
                record_bytes(
                    RecordType::Header,
                    &bincode::serialize(&HeaderV1 { format_version: 1 }).unwrap(),
                ),
                append_bytes(1),
            ],
        );
        assert_refused_untouched(&path, |e| {
            assert!(is_unsupported_version(e), "{e}");
            let msg = e.to_string();
            assert!(msg.contains("format_version 1"), "{msg}");
            assert!(msg.contains("not migrated"), "{msg}");
        });
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn newer_header_version_is_refused_not_guessed() {
        let path = temp_wal_path("newer");
        let header = bincode::serialize(&HeaderPayload {
            format_version: WAL_FORMAT_VERSION + 1,
            node_id: NODE,
            cluster_id: None,
        })
        .unwrap();
        write_file(
            &path,
            &[record_bytes(RecordType::Header, &header), append_bytes(1)],
        );
        assert_refused_untouched(&path, |e| {
            assert!(is_unsupported_version(e), "{e}");
            let msg = e.to_string();
            assert!(msg.contains("format_version 3"), "{msg}");
            assert!(msg.contains("supports up to 2"), "{msg}");
        });
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_v1_binary_reads_a_v2_header_as_a_newer_version() {
        // What the v0.2.x reader does with the first 4 bytes of a v2 payload.
        #[derive(Deserialize)]
        struct HeaderV1Reader {
            format_version: u32,
        }
        let payload = header_bytes(NODE, Some(CLUSTER));
        let v1: HeaderV1Reader = bincode::deserialize(&payload).unwrap();
        assert_eq!(v1.format_version, 2);
        assert!(v1.format_version > 1);
    }

    #[test]
    fn header_with_node_id_zero_or_a_cut_payload_is_corrupted() {
        let path = temp_wal_path("bad-header");
        write_file(
            &path,
            &[record_bytes(RecordType::Header, &header_bytes(0, None))],
        );
        let err = replay_wal(&path).err().expect("node_id 0");
        assert!(is_corrupted(&err), "{err}");
        // Version 2 but the payload stops after the version.
        write_file(
            &path,
            &[record_bytes(
                RecordType::Header,
                &bincode::serialize(&HeaderV1 { format_version: 2 }).unwrap(),
            )],
        );
        let err = replay_wal(&path).err().expect("cut payload");
        assert!(is_corrupted(&err), "{err}");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn header_after_the_first_record_is_refused() {
        let path = temp_wal_path("late-header");
        {
            let mut f = File::create(&path).unwrap();
            let header = header_bytes(NODE, None);
            write_record_bytes(&mut f, RecordType::Header, &header).unwrap();
            let payload = bincode::serialize(&blank(1)).unwrap();
            write_record_bytes(&mut f, RecordType::Append, &payload).unwrap();
            write_record_bytes(&mut f, RecordType::Header, &header).unwrap();
        }
        let err = replay_wal(&path)
            .err()
            .expect("a late header is not a torn write");
        assert!(is_corrupted(&err), "{err}");
        let _ = std::fs::remove_file(&path);
    }

    fn is_corrupted(e: &io::Error) -> bool {
        e.get_ref().is_some_and(|inner| inner.is::<WalCorrupted>())
    }

    /// Records 1..=3 in the current format; returns the byte offset of each record.
    fn write_three(path: &Path) -> Vec<usize> {
        {
            let (mut w, _) = WalWriter::open(path.to_path_buf()).unwrap();
            for i in 1..=3 {
                let payload = bincode::serialize(&blank(i)).unwrap();
                w.append_record(RecordType::Append, &payload).unwrap();
            }
        }
        let bytes = std::fs::read(path).unwrap();
        let mut offsets = Vec::new();
        let mut pos = 0;
        while let Some((_, _, len)) = parse_record(&bytes[pos..]) {
            offsets.push(pos);
            pos += len;
        }
        assert_eq!(pos, bytes.len());
        offsets
    }

    #[test]
    fn damage_in_the_middle_is_refused_and_the_file_is_kept() {
        let path = temp_wal_path("mid");
        let offsets = write_three(&path);
        let mut bytes = std::fs::read(&path).unwrap();
        // Flip one payload byte of entry 2 (offsets[0] is the header record).
        bytes[offsets[2] + HEADER_SIZE] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();

        let err = replay_wal(&path).err().expect("mid-file damage must fail");
        assert!(is_corrupted(&err), "{err}");
        assert!(
            err.to_string().contains(&format!("offset {}", offsets[2])),
            "{err}"
        );
        let err = WalWriter::open(path.clone())
            .err()
            .expect("open must fail too");
        assert!(is_corrupted(&err), "{err}");
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "file must be left untouched"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn damaged_last_record_is_a_torn_tail() {
        let path = temp_wal_path("last");
        let offsets = write_three(&path);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[offsets[3] + HEADER_SIZE] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();

        let replayed = replay_wal(&path).unwrap();
        assert_eq!(replayed.log.keys().copied().collect::<Vec<_>>(), [1, 2]);
        assert_eq!(replayed.valid_len, offsets[3] as u64);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn zero_filled_tail_is_a_torn_tail() {
        let path = temp_wal_path("zeros");
        write_three(&path);
        let good_len = std::fs::metadata(&path).unwrap().len();
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0u8; 4096]).unwrap();
        }
        let (_w, replayed) = WalWriter::open(path.clone()).unwrap();
        assert_eq!(replayed.log.keys().copied().collect::<Vec<_>>(), [1, 2, 3]);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_len);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn unknown_record_type_with_a_valid_crc_is_refused() {
        let path = temp_wal_path("unknown-type");
        write_three(&path);
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            let payload = [1u8, 2, 3];
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&[9u8]);
            hasher.update(&(payload.len() as u32).to_le_bytes());
            hasher.update(&payload);
            f.write_all(&WAL_MAGIC).unwrap();
            f.write_all(&[9u8]).unwrap();
            f.write_all(&(payload.len() as u32).to_le_bytes()).unwrap();
            f.write_all(&payload).unwrap();
            f.write_all(&hasher.finalize().to_le_bytes()).unwrap();
        }
        let len = std::fs::metadata(&path).unwrap().len();
        let err = WalWriter::open(path.clone())
            .err()
            .expect("unknown type must fail");
        assert!(is_corrupted(&err), "{err}");
        assert!(err.to_string().contains("unknown record type 9"), "{err}");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len);
        let _ = std::fs::remove_file(&path);
    }

    fn header_rec(cluster_id: Option<u128>) -> Vec<u8> {
        record_bytes(RecordType::Header, &header_bytes(NODE, cluster_id))
    }

    fn replay_parts(label: &str, parts: &[Vec<u8>]) -> io::Result<WalReplayResult> {
        let path = temp_wal_path(label);
        write_file(&path, parts);
        let r = replay_wal(&path);
        let _ = std::fs::remove_file(&path);
        r
    }

    #[test]
    fn identity_record_sets_the_cluster_id() {
        let r = replay_parts("id-ok", &[header_rec(None), identity_bytes(CLUSTER)]).unwrap();
        assert_eq!(
            r.identity,
            Some(Identity {
                node_id: NODE,
                cluster_id: Some(CLUSTER)
            })
        );
        assert!(!r.has_log_records);
    }

    #[test]
    fn identity_repeated_with_the_same_value_is_accepted() {
        let r = replay_parts(
            "id-same",
            &[
                header_rec(None),
                identity_bytes(CLUSTER),
                identity_bytes(CLUSTER),
            ],
        )
        .unwrap();
        assert_eq!(r.identity.unwrap().cluster_id, Some(CLUSTER));
        // Same as the value a compacted header already carries.
        let r = replay_parts(
            "id-same-hdr",
            &[header_rec(Some(CLUSTER)), identity_bytes(CLUSTER)],
        )
        .unwrap();
        assert_eq!(r.identity.unwrap().cluster_id, Some(CLUSTER));
    }

    #[test]
    fn conflicting_cluster_id_is_corrupted() {
        for parts in [
            vec![
                header_rec(None),
                identity_bytes(CLUSTER),
                identity_bytes(CLUSTER + 1),
            ],
            vec![header_rec(Some(CLUSTER)), identity_bytes(CLUSTER + 1)],
        ] {
            let err = replay_parts("id-conflict", &parts).err().expect("conflict");
            assert!(is_corrupted(&err), "{err}");
            assert!(err.to_string().contains("conflicting cluster_id"), "{err}");
        }
    }

    #[test]
    fn identity_after_log_records_is_corrupted() {
        for first in [
            append_bytes(1),
            record_bytes(
                RecordType::Truncate,
                &bincode::serialize(&TruncatePayload { since_index: 5 }).unwrap(),
            ),
        ] {
            let err = replay_parts(
                "id-late",
                &[header_rec(None), first, identity_bytes(CLUSTER)],
            )
            .err()
            .expect("late identity");
            assert!(is_corrupted(&err), "{err}");
            assert!(err.to_string().contains("after log records"), "{err}");
        }
    }

    #[test]
    fn identity_without_a_header_is_refused_as_version_0() {
        let err = replay_parts("id-first", &[identity_bytes(CLUSTER)])
            .err()
            .expect("identity first");
        assert!(is_unsupported_version(&err), "{err}");
    }

    #[test]
    fn identity_record_torn_at_every_byte_is_discarded() {
        let header = header_rec(None);
        let identity = identity_bytes(CLUSTER);
        assert_eq!(identity.len(), 27);
        for cut in 0..identity.len() {
            let path = temp_wal_path("id-torn");
            let mut bytes = header.clone();
            bytes.extend_from_slice(&identity[..cut]);
            std::fs::write(&path, &bytes).unwrap();
            let (mut w, r) = WalWriter::open(path.clone()).unwrap();
            assert_eq!(r.valid_len, header.len() as u64, "cut {cut}");
            assert_eq!(r.identity.unwrap().cluster_id, None, "cut {cut}");
            assert_eq!(w.identity().node_id, NODE);
            // Appending after the discarded tail works and survives a replay.
            w.set_cluster_id(CLUSTER).unwrap();
            drop(w);
            assert_eq!(
                replay_wal(&path).unwrap().identity.unwrap().cluster_id,
                Some(CLUSTER)
            );
            let _ = std::fs::remove_file(&path);
        }
    }

    #[test]
    fn header_torn_at_every_byte_gets_a_new_node_id() {
        let header = header_rec(None);
        for cut in 0..header.len() {
            let path = temp_wal_path("hdr-torn");
            std::fs::write(&path, &header[..cut]).unwrap();
            let (w, r) = WalWriter::open_with(path.clone(), || Ok(42)).unwrap();
            assert_eq!(r.valid_len, 0, "cut {cut}");
            assert_eq!(w.identity().node_id, 42, "cut {cut}");
            drop(w);
            assert_eq!(replay_wal(&path).unwrap().identity.unwrap().node_id, 42);
            let _ = std::fs::remove_file(&path);
        }
    }

    #[test]
    fn damaged_header_or_identity_followed_by_records_is_refused() {
        // Header damaged, valid records after it: the id is not regenerated.
        let mut hdr = header_rec(None);
        hdr[HEADER_SIZE + 2] ^= 0xff;
        let path = temp_wal_path("hdr-flip");
        write_file(&path, &[hdr, append_bytes(1)]);
        assert_refused_untouched(&path, |e| assert!(is_corrupted(e), "{e}"));
        // Identity damaged, valid records after it.
        let mut id = identity_bytes(CLUSTER);
        id[HEADER_SIZE + 2] ^= 0xff;
        write_file(&path, &[header_rec(None), id.clone(), append_bytes(1)]);
        assert_refused_untouched(&path, |e| assert!(is_corrupted(e), "{e}"));
        // Identity damaged and last: a torn tail.
        write_file(&path, &[header_rec(None), id]);
        let r = replay_wal(&path).unwrap();
        assert_eq!(r.identity.unwrap().cluster_id, None);
        assert_eq!(r.valid_len, 24);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn compaction_writes_the_full_identity_into_the_header() {
        let path = temp_wal_path("compact-id");
        let _ = std::fs::remove_file(&path);
        let (mut w, _) = WalWriter::open_with(path.clone(), || Ok(NODE)).unwrap();
        // Without a cluster id the header stays 24 bytes.
        w.compact(&BTreeMap::new(), None).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 24);
        w.set_cluster_id(CLUSTER).unwrap();
        let log = BTreeMap::from([(1, blank(1))]);
        w.compact(&log, None).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        // 40-byte header, then the entry; no Identity record.
        let (first_type, _, len) = parse_record(&bytes).unwrap();
        assert_eq!((first_type, len), (RecordType::Header as u8, 40));
        let mut pos = len;
        while let Some((t, _, l)) = parse_record(&bytes[pos..]) {
            assert_ne!(t, RecordType::Identity as u8);
            pos += l;
        }
        let r = replay_wal(&path).unwrap();
        assert_eq!(
            r.identity,
            Some(Identity {
                node_id: NODE,
                cluster_id: Some(CLUSTER)
            })
        );
        assert_eq!(r.log.len(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn set_cluster_id_is_single_assignment() {
        let path = temp_wal_path("set-once");
        let _ = std::fs::remove_file(&path);
        let (mut w, _) = WalWriter::open(path.clone()).unwrap();
        w.set_cluster_id(CLUSTER).unwrap();
        let len = std::fs::metadata(&path).unwrap().len();
        w.set_cluster_id(CLUSTER).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            len,
            "same value appends nothing"
        );
        w.set_cluster_id(CLUSTER + 1).expect_err("different value");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len);
        assert_eq!(w.identity().cluster_id, Some(CLUSTER));
        w.set_cluster_id(0).expect_err("zero");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn set_cluster_id_after_log_records_is_refused() {
        let path = temp_wal_path("set-late");
        let _ = std::fs::remove_file(&path);
        let (mut w, _) = WalWriter::open(path.clone()).unwrap();
        w.append_record(RecordType::Append, &bincode::serialize(&blank(1)).unwrap())
            .unwrap();
        let len = std::fs::metadata(&path).unwrap().len();
        w.set_cluster_id(CLUSTER).expect_err("late assignment");
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn failing_node_id_source_creates_no_file() {
        let path = temp_wal_path("no-random");
        let _ = std::fs::remove_file(&path);
        let err = WalWriter::open_with(path.clone(), || Err(io::Error::other("no entropy")))
            .err()
            .expect("must fail");
        assert!(err.to_string().contains("no entropy"), "{err}");
        assert!(!path.exists());
    }
}
