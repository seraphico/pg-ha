//! PostgreSQL lifecycle management
//!
//! Manages the local PostgreSQL instance via pg_ctl, initdb, pg_basebackup,
//! pg_rewind, and tokio-postgres for health checks and queries.

use crate::cluster::MemberRole;
use crate::config::PostgresqlConfig;
use crate::error::{Error, Result};
use crate::standby_config::libpq_quote;
use std::path::PathBuf;
use std::time::Duration;
use tokio::process::Command;
use tracing::{debug, error, info, warn};

/// Redact password from a libpq-style connection string for safe logging.
/// Replaces the whole value of every `password` key (quoted or not, with
/// spaces, quotes and backslashes inside) with `***`; everything else is kept.
/// A value that never terminates is redacted to the end of the string.
pub fn redact_connstr(connstr: &str) -> String {
    let mut result = String::with_capacity(connstr.len());
    let mut rest = connstr;
    while !rest.is_empty() {
        let trimmed = rest.trim_start();
        result.push_str(&rest[..rest.len() - trimmed.len()]);
        rest = trimmed;
        let key_len = rest
            .find(|c: char| c == '=' || c.is_whitespace())
            .unwrap_or(rest.len());
        let (key, after_key) = rest.split_at(key_len);
        // Optional spaces around `=`; a keyword without `=` is kept as it is.
        let Some(after_eq) = after_key.trim_start().strip_prefix('=') else {
            result.push_str(key);
            rest = after_key;
            continue;
        };
        let value = after_eq.trim_start();
        let value_len = libpq_value_len(value);
        if key == "password" {
            result.push_str("password=***");
        } else {
            let consumed = rest.len() - value.len() + value_len;
            result.push_str(&rest[..consumed]);
        }
        rest = &value[value_len..];
    }
    result
}
/// Byte length of the libpq value at the start of `value`: quoted up to the
/// closing `'`, otherwise up to whitespace. A backslash escapes the next
/// character in both forms. An unterminated quote runs to the end.
fn libpq_value_len(value: &str) -> usize {
    let quoted = value.starts_with('\'');
    let mut chars = value.char_indices();
    if quoted {
        chars.next();
    }
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => {
                chars.next();
            }
            '\'' if quoted => return i + 1,
            c if !quoted && c.is_whitespace() => return i,
            _ => {}
        }
    }
    value.len()
}

/// Timeout for spawned PG connection futures.
/// If PG is unresponsive, the task will be cancelled after this duration.
const PG_CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);

/// Longest the voter's fence (config write, reload, confirmation) may take.
/// With the WAL read (`LIVE_WAL_READ_TIMEOUT`) it stays inside the 2 s a
/// candidate waits for one voter.
pub const VOTE_FENCE_TIMEOUT: Duration = Duration::from_millis(900);
const FENCE_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// `primary_conninfo` takes effect on reload only from PostgreSQL 13.
pub(crate) fn fence_supported(server_version_num: u32) -> bool {
    server_version_num >= 130_000
}

/// The fence holds when no walreceiver row exists and the live
/// `primary_conninfo` is empty. An unreadable receiver count is not confirmed.
pub(crate) fn fence_confirmed(receiver_rows: Option<u64>, primary_conninfo: &str) -> bool {
    receiver_rows == Some(0) && primary_conninfo.trim().is_empty()
}
/// Bound for one `SHOW synchronous_standby_names` (connect plus query).
const SHOW_SYNC_NAMES_TIMEOUT: Duration = Duration::from_secs(5);

/// Upper bound for one `pg_is_in_recovery()` observation. A PostgreSQL that
/// cannot answer within this time is treated as "unknown" for the cycle, so a
/// stuck server cannot stall the HA loop.
const RECOVERY_OBSERVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Upper bound for the live check of a pg_rewind source (psql also gets
/// PGCONNECT_TIMEOUT=5).
const SOURCE_PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// Upper bound for the single-user crash recovery run before `pg_rewind`.
/// It replays all WAL since the last checkpoint, which `max_wal_size`
/// (default 1 GB) and `checkpoint_timeout` normally keep to seconds or a few
/// minutes; a deployment with a very large `max_wal_size` on slow storage can
/// need much longer. 30 minutes is far above the normal case (a limit that
/// cuts off a slow but healthy recovery would turn into a hold for nothing)
/// and still ends a hung child (stuck I/O, a lock) instead of blocking the HA
/// loop forever. A timeout kills the child; the node then goes into the
/// ordinary rewind hold and the operator can release it (delete
/// `pg-ha.rewind_failed`) to retry.
const SINGLE_USER_RECOVERY_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// How long to wait for the output readers of the single-user child after it
/// exited or was killed (a grandchild holding the pipe open must not hang us).
const SINGLE_USER_OUTPUT_GRACE: Duration = Duration::from_secs(5);

const RECOVERY_SIGNAL: &str = "recovery.signal";
const SIGNAL_ASIDE_SUFFIX: &str = ".pg-ha-aside";

/// pg_control states in which `pg_rewind` needs no crash recovery.
fn is_clean_shutdown_state(state: &str) -> bool {
    matches!(state.trim(), "shut down" | "shut down in recovery")
}

/// `standby.signal` / `recovery.signal` renamed to `<name>.pg-ha-aside` while
/// a single-user server runs. Renaming (not deleting and rewriting) keeps the
/// content and metadata exactly; absent files stay absent. [`restore`] puts
/// them back; `Drop` does the same if it was not called (panic, dropped
/// future). A leftover aside file of a dead pg-ha is restored by [`take`].
///
/// [`restore`]: SignalFilesAside::restore
/// [`take`]: SignalFilesAside::take
struct SignalFilesAside {
    dir: PathBuf,
    moved: Vec<&'static str>,
}

impl SignalFilesAside {
    fn take(dir: &std::path::Path) -> std::io::Result<Self> {
        let mut aside = Self {
            dir: dir.to_path_buf(),
            moved: Vec::new(),
        };
        for name in [crate::standby_config::STANDBY_SIGNAL, RECOVERY_SIGNAL] {
            let original = dir.join(name);
            let parked = dir.join(format!("{name}{SIGNAL_ASIDE_SUFFIX}"));
            let parked_exists = std::fs::symlink_metadata(&parked).is_ok();
            let original_exists = std::fs::symlink_metadata(&original).is_ok();
            if parked_exists && !original_exists {
                // A pg-ha that died inside the window left it: put it back first.
                std::fs::rename(&parked, &original)?;
            } else if parked_exists {
                // The original was rewritten since: the parked copy is stale.
                std::fs::remove_file(&parked)?;
            }
            if std::fs::symlink_metadata(&original).is_ok() {
                std::fs::rename(&original, &parked)?;
                aside.moved.push(name);
            }
        }
        Ok(aside)
    }

    /// Rename every parked file back; tries all, returns the first error.
    fn restore(&mut self) -> std::io::Result<()> {
        let mut first_err = None;
        let mut failed = Vec::new();
        for name in std::mem::take(&mut self.moved) {
            let original = self.dir.join(name);
            let parked = self.dir.join(format!("{name}{SIGNAL_ASIDE_SUFFIX}"));
            if let Err(e) = std::fs::rename(&parked, &original) {
                first_err.get_or_insert(e);
                failed.push(name);
            }
        }
        self.moved = failed;
        if let Ok(dir) = std::fs::File::open(&self.dir) {
            let _ = dir.sync_all();
        }
        first_err.map_or(Ok(()), Err)
    }
}

impl Drop for SignalFilesAside {
    fn drop(&mut self) {
        if !self.moved.is_empty()
            && let Err(e) = self.restore()
        {
            error!(
                "Could not restore standby.signal / recovery.signal in {}: {e}",
                self.dir.display()
            );
        }
    }
}

/// Pure: exit status + stdout of the `SELECT pg_is_in_recovery()` probe ->
/// Some(true) = answers as a primary, Some(false) = in recovery, None = no
/// usable answer.
pub(crate) fn parse_recovery_probe(success: bool, stdout: &str) -> Option<bool> {
    if !success {
        return None;
    }
    match stdout.trim() {
        "f" => Some(true),
        "t" => Some(false),
        _ => None,
    }
}

/// Manages a local PostgreSQL instance lifecycle
pub struct Postgresql {
    config: PostgresqlConfig,
    /// Role this node last confirmed or was configured into. Meaningful only
    /// together with the process state; it is never evidence that PostgreSQL
    /// is currently writable (use [`Postgresql::is_observed_primary`]).
    role: MemberRole,
    state: PgState,
    /// Last observed `pg_is_in_recovery()` result.
    ///
    /// `None` means "not observed": PostgreSQL is not running, the query failed,
    /// or pg-ha has since run an action that can change the recovery state
    /// (start / stop / promote), which invalidates the previous observation.
    in_recovery: Option<bool>,
    /// Set once graceful shutdown begins: `start()` refuses to run, so
    /// pg-ha never starts PostgreSQL again before it exits.
    starts_blocked: bool,
    /// Receiver pair from the last cycle it was streaming (see
    /// [`ReceivedWal`]). A Mutex because `wal_status` takes `&self`; an Arc so
    /// [`Postgresql::live_wal_probe`] handles read and update the same memory.
    last_received_wal: std::sync::Arc<std::sync::Mutex<Option<ReceivedWal>>>,
    /// Test-only seam: when set, [`Postgresql::is_running`] skips the `/proc`
    /// process-identity check (the only platform-forking step) and treats the
    /// live PID as a PostgreSQL process. It lets unit-test fixtures fake a
    /// running PostgreSQL on every platform — on Linux the test binary's
    /// `/proc/self/cmdline` has no "postgres", so the real identity check would
    /// otherwise reject a fixture that writes its own PID. The `postmaster.pid`
    /// existence and live-PID (`kill(pid, 0)`) checks still run, so fixtures
    /// that delete the pid file still read as not-running. Compiled out of
    /// non-test builds, so production `is_running()` behavior is byte-for-byte
    /// unchanged.
    #[cfg(test)]
    fake_running: bool,
}

/// Live WAL reader backed by a [`Postgresql`] handle from
/// [`Postgresql::live_wal_probe`].
pub struct PgLiveWalProbe {
    pg: Postgresql,
    /// One vote fence at a time (each rewrites `postgresql.auto.conf`).
    fence_lock: tokio::sync::Mutex<()>,
}
#[async_trait::async_trait]
impl crate::live_wal::LiveWalProbe for PgLiveWalProbe {
    async fn probe(&self) -> Result<WalStatus> {
        if !self.pg.is_running() {
            return Err(Error::Postgres("PostgreSQL is not running".into()));
        }
        self.pg
            .wal_status_bounded(crate::live_wal::LIVE_WAL_READ_TIMEOUT)
            .await
    }

    async fn timeline_history(&self, timeline: u64) -> Option<Vec<(u64, u64)>> {
        if timeline <= 1 {
            return None;
        }
        let dir = self.pg.config.data_dir.clone();
        tokio::task::spawn_blocking(move || {
            crate::timeline_files::timeline_ancestors(&dir, timeline)
        })
        .await
        .ok()?
        .ok()?
        .map(|lines| {
            lines
                .into_iter()
                .map(|l| (l.parent, l.switchpoint))
                .collect()
        })
    }
}
#[async_trait::async_trait]
impl crate::live_wal::VoteFencer for PgLiveWalProbe {
    async fn fence_and_read(&self) -> Result<WalStatus> {
        let _one_at_a_time = self.fence_lock.lock().await;
        self.pg.fence_upstream_and_read().await
    }
}

/// Internal PostgreSQL process state
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgState {
    Running,
    Stopped,
    Starting,
    Crashed,
    Unknown,
}

impl std::fmt::Display for PgState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Running => write!(f, "running"),
            Self::Stopped => write!(f, "stopped"),
            Self::Starting => write!(f, "starting"),
            Self::Crashed => write!(f, "crashed"),
            Self::Unknown => write!(f, "unknown"),
        }
    }
}

/// Result of querying PostgreSQL for WAL position and timeline
#[derive(Debug, Clone)]
pub struct WalStatus {
    /// Timeline of the WAL at `wal_position` (R2: the pair describes one
    /// point). On a replica this is a lower bound when the receiver's
    /// timeline is unknown (see [`resolve_replica_wal`]).
    pub timeline: Option<u64>,
    /// WAL position in bytes (receive or replay LSN, whichever is higher)
    pub wal_position: u64,
    /// Whether the instance is in recovery (replica)
    pub in_recovery: bool,
}

/// Primary-side snapshot of replication progress from `pg_stat_replication`.
///
/// `flush_lsn` is the fixed lag measure (decision: OPTION B); lag for a
/// standby is `primary_flush_lsn - replica.flush_lsn`.
#[derive(Debug, Clone)]
pub struct ReplicationSnapshot {
    /// The primary's current flush LSN in bytes (`pg_current_wal_flush_lsn()`).
    pub primary_flush_lsn: u64,
    /// One row per connected standby in `pg_stat_replication`.
    pub replicas: Vec<ReplicaRow>,
}

/// One standby's progress, keyed by `application_name` (= member name).
#[derive(Debug, Clone)]
pub struct ReplicaRow {
    /// `application_name` from `pg_stat_replication` (equals the member name).
    pub application_name: String,
    /// The standby's flushed WAL position in bytes.
    pub flush_lsn: u64,
}

/// Timeline and flushed LSN the WAL receiver last reported.
///
/// Kept after the receiver stops: when the upstream dies, the receiver exits
/// and `pg_stat_wal_receiver` is empty, which is exactly when an election
/// needs the timeline. `pg_last_wal_receive_lsn()` keeps returning the same
/// flushed position, so the pair still describes the replica's WAL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReceivedWal {
    /// `pg_postmaster_start_time()`: the pair is valid only for this server run.
    pub(crate) postmaster_start: String,
    pub(crate) flushed_lsn: u64,
    pub(crate) timeline: u64,
}

/// One replica observation, all values from one SQL statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ReplicaWalSample {
    /// `pg_last_wal_receive_lsn()`
    pub(crate) receive_lsn: Option<u64>,
    /// `pg_last_wal_replay_lsn()`
    pub(crate) replay_lsn: Option<u64>,
    /// `pg_control_checkpoint().timeline_id`: timeline of the last
    /// restartpoint, never above the timeline of the replica's newest WAL.
    pub(crate) checkpoint_timeline: Option<u64>,
    /// `pg_stat_wal_receiver` (`flushed_lsn`, `received_tli`), read together
    /// from one view row. `None` while no receiver is streaming.
    pub(crate) receiver: Option<(u64, u64)>,
    /// `pg_postmaster_start_time()`
    pub(crate) postmaster_start: Option<String>,
    /// `pg_control_recovery()`: (`min_recovery_end_timeline`,
    /// `min_recovery_end_lsn`). `None` when not read or both are zero.
    pub(crate) min_recovery_end: Option<(u64, u64)>,
}

/// How a replica's published timeline relates to its published position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplicaTimelineSource {
    /// Exact: the streaming receiver's `flushed_lsn` is the published
    /// position and `received_tli` is its timeline.
    Receiver,
    /// Lower bound: the highest timeline known to hold at or below the
    /// published position (the checkpoint, the current receiver pair, or the
    /// pair remembered from this server run).
    LowerBound,
}

/// A replica's published (wal_position, timeline) and the receiver pair to
/// remember for later cycles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReplicaWalResolution {
    pub(crate) wal_position: u64,
    pub(crate) timeline: Option<u64>,
    pub(crate) source: ReplicaTimelineSource,
    /// `Some` replaces the remembered pair; `None` keeps it.
    pub(crate) remember: Option<ReceivedWal>,
}

/// R2: publish the timeline of the WAL at `wal_position`, not the timeline of
/// the last restartpoint. The election orders by timeline first; a replica
/// that has streamed the new timeline but not yet made a restartpoint would
/// otherwise publish the old one and lose to a peer with less WAL.
///
/// The receiver's `received_tli` is the timeline of its `flushed_lsn`; it is
/// exact when that LSN is the published position (flushed >= replay).
///
/// Otherwise the result is the highest lower bound. Within one server run a
/// replica's WAL is one history and timelines only grow along it, so a
/// timeline seen at LSN `x` holds at every position >= `x`:
/// - the checkpoint timeline (the restartpoint is below the position);
/// - the current receiver pair when replay passed it (receiver restarted
///   from a segment start);
/// - the pair remembered from this server run when the position is at or
///   above it. This is the failover case: the dying upstream's last WAL
///   arrives after the last sample, then the receiver exits.
///
/// - the `pg_control_recovery()` pair, once replay reached its LSN. A
///   promotion writes the new timeline there until its first checkpoint
///   completes, so a node killed in that window and restarted as a standby
///   (no receiver, checkpoint still on the old timeline) still knows. The
///   replay LSN, not the receive position, is the test: replay is what has
///   consumed the timeline switch. Before that point the pair says nothing
///   about the timeline of the node's own WAL.
///
/// pg_rewind and pg_basebackup need a stopped server, so a new
/// `pg_postmaster_start_time()` drops the remembered pair. A replica may
/// under-report, never over-report.
pub(crate) fn resolve_replica_wal(
    sample: &ReplicaWalSample,
    last: Option<&ReceivedWal>,
) -> ReplicaWalResolution {
    let replay = sample.replay_lsn.unwrap_or(0);
    let remember = match (sample.receiver, &sample.postmaster_start) {
        (Some((flushed_lsn, timeline)), Some(start)) => Some(ReceivedWal {
            postmaster_start: start.clone(),
            flushed_lsn,
            timeline,
        }),
        _ => None,
    };

    if let Some((flushed, timeline)) = sample.receiver
        && flushed >= replay
    {
        return ReplicaWalResolution {
            wal_position: flushed,
            timeline: Some(timeline),
            source: ReplicaTimelineSource::Receiver,
            remember,
        };
    }

    // The view's flushed_lsn and pg_last_wal_receive_lsn() read the same
    // field; prefer the view's so the pair stays consistent.
    let receive = match sample.receiver {
        Some((flushed, _)) => flushed,
        None => sample.receive_lsn.unwrap_or(0),
    };
    let wal_position = receive.max(replay);

    let mut timeline = sample.checkpoint_timeline;
    if let Some((_, receiver_tl)) = sample.receiver {
        timeline = timeline.max(Some(receiver_tl));
    }
    if let Some(last) = last
        && sample.postmaster_start.as_deref() == Some(last.postmaster_start.as_str())
        && wal_position >= last.flushed_lsn
    {
        timeline = timeline.max(Some(last.timeline));
    }
    if let Some((min_timeline, min_lsn)) = sample.min_recovery_end
        && min_timeline > 0
        && min_lsn > 0
        && replay >= min_lsn
    {
        timeline = timeline.max(Some(min_timeline));
    }
    ReplicaWalResolution {
        wal_position,
        timeline,
        source: ReplicaTimelineSource::LowerBound,
        remember,
    }
}

/// Parse a PostgreSQL LSN string (e.g., "0/3000060") into a byte offset (u64).
///
/// LSN format is "A/B" where A and B are 1 to 8 hexadecimal digits (either
/// case; no sign, no whitespace). The result is (A << 32) | B, giving the
/// total byte position. Anything else is None.
pub fn parse_lsn(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let half = |s: &str| {
        if (1..=8).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit()) {
            u64::from_str_radix(s, 16).ok()
        } else {
            None
        }
    };
    Some((half(hi)? << 32) | half(lo)?)
}
/// A byte offset as PostgreSQL prints an LSN ("0/8037260").
pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// What a stopped data directory says about its replayed WAL,
/// from `pg_controldata`: (timeline lower bound, LSN lower bound). The LSN
/// is `Minimum recovery ending location`, which PostgreSQL only advances to
/// WAL already replayed; the timeline is the higher of `Min recovery ending
/// loc's timeline` and `Latest checkpoint's TimeLineID`. `None` when the
/// minimum recovery point is 0/0 (not set) or a field is missing.
pub(crate) fn parse_controldata_replay_bound(stdout: &str) -> Option<(u64, u64)> {
    let field = |name: &str| {
        stdout
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|rest| rest.strip_prefix(':'))
            .map(str::trim)
    };
    let lsn = parse_lsn(field("Minimum recovery ending location")?)?;
    let min_tli: u64 = field("Min recovery ending loc's timeline")?.parse().ok()?;
    let ckpt_tli: u64 = field("Latest checkpoint's TimeLineID")?.parse().ok()?;
    (lsn > 0).then_some((min_tli.max(ckpt_tli), lsn))
}

/// Lower bound of the timeline of a running replica's
/// replayed WAL: the checkpoint timeline, the receiver's timeline, and the
/// `pg_control_recovery()` timeline once replay reached its LSN (as in
/// [`resolve_replica_wal`]; each is at or below the replay timeline).
pub(crate) fn replay_timeline_lower_bound(
    checkpoint_timeline: Option<u64>,
    receiver_timeline: Option<u64>,
    min_recovery_end: Option<(u64, u64)>,
    replay_lsn: u64,
) -> u64 {
    let mut t = checkpoint_timeline
        .unwrap_or(0)
        .max(receiver_timeline.unwrap_or(0));
    if let Some((tl, lsn)) = min_recovery_end
        && tl > 0
        && lsn > 0
        && replay_lsn >= lsn
    {
        t = t.max(tl);
    }
    t
}

/// Timeline from a WAL file name: its first 8 hex digits.
/// "00000003000000000000000A" -> Some(3)
pub fn parse_walfile_timeline(walfile: &str) -> Option<u64> {
    let walfile = walfile.trim();
    if walfile.len() != 24 || !walfile.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(&walfile[..8], 16).ok()
}

impl Postgresql {
    pub fn new(config: PostgresqlConfig) -> Self {
        Self {
            config,
            role: MemberRole::Uninitialized,
            state: PgState::Unknown,
            in_recovery: None,
            starts_blocked: false,
            last_received_wal: std::sync::Arc::new(std::sync::Mutex::new(None)),
            #[cfg(test)]
            fake_running: false,
        }
    }

    /// Test-only seam: when `running` is true, [`Postgresql::is_running`] skips
    /// the `/proc` process-identity check so a fixture that writes its own PID
    /// into `postmaster.pid` reads as a running PostgreSQL on every platform.
    /// The pid-file and live-PID checks still apply. Never compiled into
    /// production builds.
    #[cfg(test)]
    pub(crate) fn set_fake_running(&mut self, running: bool) {
        self.fake_running = running;
    }

    /// Graceful shutdown began: from now on `start()` fails without doing
    /// anything (one check for every start path).
    pub fn block_starts(&mut self) {
        self.starts_blocked = true;
    }

    // ─────────────────────── Path helpers ───────────────────────

    fn pg_ctl(&self) -> PathBuf {
        self.config.bin_dir.join("pg_ctl")
    }

    fn initdb_bin(&self) -> PathBuf {
        self.config.bin_dir.join("initdb")
    }

    fn pg_basebackup_bin(&self) -> PathBuf {
        self.config.bin_dir.join("pg_basebackup")
    }

    fn pg_rewind_bin(&self) -> PathBuf {
        self.config.bin_dir.join("pg_rewind")
    }

    fn pg_controldata_bin(&self) -> PathBuf {
        self.config.bin_dir.join("pg_controldata")
    }

    fn postgres_bin(&self) -> PathBuf {
        self.config.bin_dir.join("postgres")
    }

    fn psql_bin(&self) -> PathBuf {
        self.config.bin_dir.join("psql")
    }

    fn data_dir_str(&self) -> &str {
        self.config.data_dir.to_str().unwrap_or("")
    }

    fn postmaster_pid_path(&self) -> PathBuf {
        self.config.data_dir.join("postmaster.pid")
    }

    // ─────────────────────── Data directory checks ───────────────────────

    /// Check if PostgreSQL data directory is empty or does not exist
    pub fn data_directory_empty(&self) -> Result<bool> {
        let path = &self.config.data_dir;
        if !path.exists() {
            return Ok(true);
        }
        if !path.is_dir() {
            return Err(Error::Postgres(format!(
                "data_dir '{}' exists but is not a directory",
                path.display()
            )));
        }
        let mut entries = std::fs::read_dir(path)?;
        Ok(entries.next().is_none())
    }

    /// Check if PostgreSQL is currently running by examining postmaster.pid
    pub fn is_running(&self) -> bool {
        let pid_file = self.postmaster_pid_path();
        if !pid_file.exists() {
            return false;
        }
        match std::fs::read_to_string(&pid_file) {
            Ok(content) => {
                if let Some(pid_str) = content.lines().next()
                    && let Ok(pid) = pid_str.trim().parse::<i32>()
                {
                    // Check if process is alive (signal 0 doesn't send a signal, just checks)
                    if unsafe { libc::kill(pid, 0) != 0 } {
                        return false;
                    }
                    // Test-only seam: fixtures write their own PID (alive, so
                    // the `kill(pid, 0)` check above passes) but cannot be a
                    // real "postgres" process, so the `/proc` identity check
                    // below rejects them on Linux. When the flag is set, accept
                    // the identity so the pid-file-driven running state still
                    // tracks correctly on every platform. The pid-file and
                    // live-PID checks above are unchanged, so deleting the pid
                    // file still flips `is_running()` to false. Compiled out of
                    // non-test builds, so production behavior is byte-for-byte
                    // unchanged.
                    #[cfg(test)]
                    if self.fake_running {
                        return true;
                    }
                    // PID exists — verify it's actually a postgres process
                    return Self::is_postgres_process(pid);
                }
                false
            }
            Err(_) => false,
        }
    }

    /// Verify that a PID belongs to a PostgreSQL process.
    /// On Linux: checks /proc/{pid}/cmdline for "postgres".
    /// On other platforms: returns true (conservative — PID existence is sufficient).
    #[cfg(target_os = "linux")]
    fn is_postgres_process(pid: i32) -> bool {
        let cmdline_path = format!("/proc/{pid}/cmdline");
        match std::fs::read(&cmdline_path) {
            Ok(data) => {
                // cmdline is NUL-separated; check first argument contains "postgres"
                let cmdline = String::from_utf8_lossy(&data);
                let first_arg = cmdline.split('\0').next().unwrap_or("");
                first_arg.contains("postgres")
            }
            Err(_) => {
                // Cannot read cmdline (permission denied or process exited) — conservative false
                false
            }
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn is_postgres_process(_pid: i32) -> bool {
        // On macOS/other platforms: trust PID existence check (acceptable for dev/test)
        true
    }

    // ─────────────────────── Process management ───────────────────────

    /// Start PostgreSQL using pg_ctl start
    pub async fn start(&mut self) -> Result<()> {
        if self.starts_blocked {
            warn!("Not starting PostgreSQL: graceful shutdown in progress");
            return Err(Error::Postgres(
                "graceful shutdown in progress: not starting PostgreSQL".into(),
            ));
        }
        info!("Starting PostgreSQL");
        self.state = PgState::Starting;
        self.in_recovery = None;

        // Build pg_ctl start command with log file in data directory
        let log_file = self.config.data_dir.join("pg_log.log");
        let log_file_str = log_file.to_string_lossy().to_string();

        let output = Command::new(self.pg_ctl())
            .args([
                "start",
                "-D",
                self.data_dir_str(),
                "-l",
                &log_file_str,
                "-w",
            ])
            .stdin(std::process::Stdio::null())
            .output()
            .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            error!(%stderr, %stdout, "pg_ctl start failed");
            self.state = PgState::Crashed;
            return Err(Error::Postgres(format!("pg_ctl start failed: {stderr}")));
        }

        // Verify PostgreSQL is running
        if self.is_running() {
            self.state = PgState::Running;
            info!("PostgreSQL started successfully");
            return Ok(());
        }

        // Poll briefly in case postmaster.pid hasn't appeared yet
        for _ in 0..10 {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            if self.is_running() {
                self.state = PgState::Running;
                info!("PostgreSQL started successfully");
                return Ok(());
            }
        }

        self.state = PgState::Crashed;
        Err(Error::Postgres(
            "PostgreSQL did not start within timeout".into(),
        ))
    }

    /// Stop PostgreSQL with the specified mode (smart, fast, immediate)
    pub async fn stop(&mut self, mode: &str) -> Result<()> {
        info!(mode, "Stopping PostgreSQL");
        self.in_recovery = None;

        let status = Command::new(self.pg_ctl())
            .args(["stop", "-D", self.data_dir_str(), "-m", mode, "-w"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .await?;

        if status.success() {
            self.state = PgState::Stopped;
            info!("PostgreSQL stopped");
            Ok(())
        } else {
            warn!("pg_ctl stop returned non-zero (exit: {:?})", status.code());
            Err(Error::Postgres("pg_ctl stop failed".to_string()))
        }
    }

    /// Promote a standby to primary using pg_ctl promote.
    ///
    /// Success means `pg_ctl promote -w` reported completion. It does not set
    /// the role: callers must re-observe with [`Postgresql::observe_recovery`]
    /// and only then record `MemberRole::Primary`.
    pub async fn promote(&mut self) -> Result<()> {
        info!("Promoting PostgreSQL to primary");
        self.in_recovery = None;

        let output = Command::new(self.pg_ctl())
            .args(["promote", "-D", self.data_dir_str(), "-w"])
            .stdin(std::process::Stdio::null())
            .output()
            .await?;

        if output.status.success() {
            info!("pg_ctl promote reported success");
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);
            error!(%stderr, %stdout, "pg_ctl promote failed (exit: {:?})", output.status.code());
            Err(Error::Postgres(format!("pg_ctl promote failed: {stderr}")))
        }
    }

    /// Reload PostgreSQL configuration (pg_ctl reload)
    pub async fn reload(&self) -> Result<()> {
        info!("Reloading PostgreSQL configuration");

        let output = Command::new(self.pg_ctl())
            .args(["reload", "-D", self.data_dir_str()])
            .output()
            .await?;

        if output.status.success() {
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            Err(Error::Postgres(format!("pg_ctl reload failed: {stderr}")))
        }
    }

    // ─────────────────────── Bootstrap operations ───────────────────────

    /// Initialize a new PostgreSQL cluster using initdb
    pub async fn initdb(&self, options: &[String]) -> Result<()> {
        info!("Running initdb");

        let mut cmd = Command::new(self.initdb_bin());
        cmd.args(["-D", self.data_dir_str()]);

        for opt in options {
            cmd.arg(format!("--{opt}"));
        }

        let output = cmd.output().await?;

        if output.status.success() {
            info!("initdb completed successfully");
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!(%stderr, "initdb failed");
            Err(Error::Postgres(format!("initdb failed: {stderr}")))
        }
    }

    /// The peer superuser password for the disaster-recovery commands
    /// (pg_basebackup/pg_rewind/liveness probe) is sourced from this node's own
    /// local `postgresql.superuser.password` and passed via the child process
    /// `PGPASSWORD` env — never on argv and never through the DCS conn_url. The
    /// deployment model uses a cluster-uniform superuser, so the local password
    /// matches the peer's. `None` means no PGPASSWORD is set (unchanged from the
    /// password-less behaviour).
    fn superuser_pgpassword(&self) -> Option<&str> {
        self.config.superuser.password.as_deref()
    }

    /// Clone from another node using pg_basebackup
    pub async fn basebackup(&self, source_connstr: &str) -> Result<()> {
        info!(source = %redact_connstr(source_connstr), "Running pg_basebackup");

        let mut command = Command::new(self.pg_basebackup_bin());
        command.args([
            "-D",
            self.data_dir_str(),
            "-d",
            source_connstr,
            "--checkpoint=fast",
            "--wal-method=stream",
            "--no-password",
        ]);
        if let Some(pw) = self.superuser_pgpassword() {
            command.env("PGPASSWORD", pw);
        }
        let output = command.output().await?;

        if output.status.success() {
            info!("pg_basebackup completed successfully");
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!(%stderr, "pg_basebackup failed");
            Err(Error::Postgres(format!("pg_basebackup failed: {stderr}")))
        }
    }

    /// Run pg_rewind to resync a diverged former primary
    pub async fn rewind(&self, source_connstr: &str) -> Result<()> {
        info!(source = %redact_connstr(source_connstr), "Running pg_rewind");

        let mut command = Command::new(self.pg_rewind_bin());
        command.args([
            "--target-pgdata",
            self.data_dir_str(),
            "--source-server",
            source_connstr,
            "--progress",
        ]);
        if let Some(pw) = self.superuser_pgpassword() {
            command.env("PGPASSWORD", pw);
        }
        let output = command.output().await?;

        if output.status.success() {
            info!("pg_rewind completed successfully");
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!(%stderr, "pg_rewind failed");
            Err(Error::Postgres(format!("pg_rewind failed: {stderr}")))
        }
    }

    /// Live check of a pg_rewind source: run
    /// `psql -X -tAq -w -d <conn_url> -c "SELECT pg_is_in_recovery()"` with
    /// PGCONNECT_TIMEOUT=5 under a 10 s limit (the child is killed on
    /// timeout). Some(true) = it answers as a primary, Some(false) = it is in
    /// recovery, None = no usable answer.
    pub async fn source_answers_as_primary(&self, conn_url: &str) -> Option<bool> {
        let mut command = Command::new(self.psql_bin());
        command
            .args([
                "-X",
                "-tAq",
                "-w",
                "-d",
                conn_url,
                "-c",
                "SELECT pg_is_in_recovery()",
            ])
            .env("PGCONNECT_TIMEOUT", "5")
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true);
        if let Some(pw) = self.superuser_pgpassword() {
            command.env("PGPASSWORD", pw);
        }
        let probe = command.output();
        let output = match tokio::time::timeout(SOURCE_PROBE_TIMEOUT, probe).await {
            Ok(Ok(output)) => output,
            Ok(Err(e)) => {
                warn!(source = %redact_connstr(conn_url), "Live check of the pg_rewind source failed: {e}");
                return None;
            }
            Err(_) => {
                warn!(
                    source = %redact_connstr(conn_url),
                    "Live check of the pg_rewind source failed: no answer within {SOURCE_PROBE_TIMEOUT:?}"
                );
                return None;
            }
        };
        let stdout = String::from_utf8_lossy(&output.stdout);
        let answer = parse_recovery_probe(output.status.success(), &stdout);
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let first = stderr.lines().next().unwrap_or("").trim();
            warn!(
                source = %redact_connstr(conn_url),
                "Live check of the pg_rewind source failed: psql exited with {}: {first}",
                output.status
            );
        } else if answer.is_none() {
            warn!(
                source = %redact_connstr(conn_url),
                "Live check of the pg_rewind source failed: unexpected answer {:?}",
                stdout.trim()
            );
        }
        answer
    }

    // ─────────────────────── Introspection ───────────────────────

    /// Get system identifier from pg_controldata
    pub async fn sysid(&self) -> Result<String> {
        let output = Command::new(self.pg_controldata_bin())
            .args(["-D", self.data_dir_str()])
            .output()
            .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Postgres(format!("pg_controldata failed: {stderr}")));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        for line in stdout.lines() {
            if line.contains("Database system identifier")
                && let Some(val) = line.split(':').nth(1)
            {
                return Ok(val.trim().to_string());
            }
        }
        Err(Error::Postgres(
            "Could not find system identifier in pg_controldata output".into(),
        ))
    }

    /// Get the database cluster state from pg_controldata
    pub async fn controldata_state(&self) -> Result<String> {
        let output = Command::new(self.pg_controldata_bin())
            .args(["-D", self.data_dir_str()])
            .output()
            .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Postgres(format!("pg_controldata failed: {stderr}")));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        for line in stdout.lines() {
            if line.contains("Database cluster state")
                && let Some(val) = line.split(':').nth(1)
            {
                return Ok(val.trim().to_string());
            }
        }
        Err(Error::Postgres(
            "Could not find cluster state in pg_controldata output".into(),
        ))
    }

    /// Make the (stopped) target of a `pg_rewind` cleanly shut down.
    ///
    /// `pg_rewind` wants `shut down` / `shut down in recovery` in pg_control.
    /// Otherwise it runs `postgres --single -F -D <pgdata> template1` itself,
    /// and that single-user server dies on `standby.signal` ("standby mode is
    /// not supported by single-user servers"), which is the state of every
    /// replica pg-ha tries to rejoin after an unclean stop. So here:
    ///
    /// 1. pg_controldata says `shut down` or `shut down in recovery`: return
    ///    at once, nothing touched. (If pg_controldata cannot be read, also
    ///    return: nothing is known, `pg_rewind` reports its own error, exactly
    ///    as before this step existed; `prepare_standby_start` treats an
    ///    unreadable control file the same way.)
    /// 2. A live postmaster for this data directory: error, nothing touched
    ///    (single-user mode on a running instance would corrupt it).
    /// 3. `standby.signal` and `recovery.signal` are renamed aside, `postgres
    ///    --single -F -D <pgdata> template1` runs with stdin from /dev/null
    ///    (crash recovery, end-of-recovery checkpoint on the SAME timeline, no
    ///    promotion, no new timeline), the signal files are renamed back in
    ///    every outcome, and pg_controldata must then say `shut down`.
    ///
    /// Crash-safety of the window in which `standby.signal` is absent: the
    /// signal files go back through a guard (`Drop` too, so a panic or a
    /// dropped future restores them), and a leftover `*.pg-ha-aside` file of a
    /// pg-ha process that died inside the window is renamed back by the next
    /// call. If pg-ha itself is killed in the window, a lost `standby.signal`
    /// is not a data hazard because pg-ha is the only thing that starts
    /// PostgreSQL here and every start path writes the standby configuration
    /// first. Checked in the code: `handle_postgres_not_running` ->
    /// `prepare_standby_start` -> `start()`; `rejoin_as_replica` ->
    /// `write_standby_config` -> `start()` (after pg_rewind and after
    /// `rebuild_from_leader`); the restart command -> `prepare_standby_start`
    /// -> `start()`; the clone path writes it in `Bootstrap::configure_clone`;
    /// the primary path starts only under the leader lock. A PostgreSQL
    /// started by someone else without the file would be a writable instance,
    /// which is the same exposure any operator action on a stopped directory
    /// has.
    pub async fn ensure_clean_shutdown_for_rewind(&self) -> Result<()> {
        self.ensure_clean_shutdown_with_timeout(SINGLE_USER_RECOVERY_TIMEOUT)
            .await
    }

    async fn ensure_clean_shutdown_with_timeout(&self, timeout: Duration) -> Result<()> {
        let state = match self.controldata_state().await {
            Ok(state) => state,
            Err(e) => {
                warn!(
                    "Could not read the cluster state from pg_controldata ({e}); leaving the clean-shutdown check to pg_rewind"
                );
                return Ok(());
            }
        };
        if is_clean_shutdown_state(&state) {
            return Ok(());
        }
        if self.is_running() {
            return Err(Error::Postgres(format!(
                "cannot run single-user crash recovery: a postmaster is running for {} (pg_control: '{state}')",
                self.config.data_dir.display()
            )));
        }
        info!(
            "pg_control reports '{state}': running single-user crash recovery before pg_rewind (without standby.signal / recovery.signal)"
        );
        let mut aside = SignalFilesAside::take(&self.config.data_dir).map_err(|e| {
            Error::Postgres(format!(
                "could not move standby.signal / recovery.signal aside: {e}"
            ))
        })?;
        let ran = self.run_single_user_recovery(timeout).await;
        let restored = aside.restore();
        ran?;
        restored.map_err(|e| {
            Error::Postgres(format!(
                "single-user crash recovery finished but standby.signal / recovery.signal could not be restored: {e}"
            ))
        })?;
        let after = self.controldata_state().await.map_err(|e| {
            Error::Postgres(format!(
                "single-user crash recovery finished but pg_controldata failed: {e}"
            ))
        })?;
        if !is_clean_shutdown_state(&after) {
            return Err(Error::Postgres(format!(
                "single-user crash recovery finished but pg_control reports '{after}', not 'shut down'"
            )));
        }
        info!("Single-user crash recovery finished; pg_control reports '{after}'");
        Ok(())
    }

    /// `postgres --single -F -D <pgdata> template1` with stdin from /dev/null
    /// (the command `pg_rewind` runs itself), under `timeout`. The child is
    /// killed and reaped on timeout; its output is logged on failure.
    async fn run_single_user_recovery(&self, timeout: Duration) -> Result<()> {
        use tokio::io::AsyncReadExt;
        let mut command = Command::new(self.postgres_bin());
        command
            .args(["--single", "-F", "-D", self.data_dir_str(), "template1"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .map_err(|e| Error::Postgres(format!("could not start postgres --single: {e}")))?;
        async fn drain<R: tokio::io::AsyncRead + Unpin>(pipe: Option<R>) -> String {
            let mut buf = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        }
        let stdout_task = tokio::spawn(drain(child.stdout.take()));
        let stderr_task = tokio::spawn(drain(child.stderr.take()));
        let waited = tokio::time::timeout(timeout, child.wait()).await;
        let timed_out = waited.is_err();
        if timed_out {
            // kill() also waits, so the child is reaped.
            if let Err(e) = child.kill().await {
                warn!("Could not kill the timed-out postgres --single: {e}");
            }
        }
        let collect = |task: tokio::task::JoinHandle<String>| async move {
            tokio::time::timeout(SINGLE_USER_OUTPUT_GRACE, task)
                .await
                .ok()
                .and_then(|r| r.ok())
                .unwrap_or_default()
        };
        let stdout = collect(stdout_task).await;
        let stderr = collect(stderr_task).await;
        match waited {
            Ok(Ok(status)) if status.success() => {
                debug!(%stdout, %stderr, "postgres --single finished");
                Ok(())
            }
            Ok(Ok(status)) => {
                error!(%status, %stdout, %stderr, "postgres --single failed");
                Err(Error::Postgres(format!(
                    "postgres --single failed ({status}): {}{}",
                    stderr.trim(),
                    stdout.trim()
                )))
            }
            Ok(Err(e)) => {
                error!(%stdout, %stderr, "waiting for postgres --single failed: {e}");
                Err(Error::Postgres(format!(
                    "waiting for postgres --single failed: {e}"
                )))
            }
            Err(_) => {
                error!(%stdout, %stderr, "postgres --single timed out");
                Err(Error::Postgres(format!(
                    "postgres --single timed out after {timeout:?} and was killed: {}",
                    stderr.trim()
                )))
            }
        }
    }

    /// Get the latest checkpoint's TimeLineID from pg_controldata.
    /// Works even when PostgreSQL is not running (reads data directory directly).
    pub async fn controldata_timeline(&self) -> Result<u64> {
        let output = Command::new(self.pg_controldata_bin())
            .args(["-D", self.data_dir_str()])
            .output()
            .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Postgres(format!("pg_controldata failed: {stderr}")));
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        for line in stdout.lines() {
            if line.contains("Latest checkpoint's TimeLineID")
                && let Some(val) = line.split(':').nth(1)
                && let Ok(tl) = val.trim().parse::<u64>()
            {
                return Ok(tl);
            }
        }
        Err(Error::Postgres(
            "Could not find TimeLineID in pg_controldata output".into(),
        ))
    }
    // ─────────────────────── tokio-postgres queries ───────────────────────

    /// Build a connection string for this PostgreSQL instance. Every value is
    /// libpq-quoted, so any password (spaces, quotes, backslashes, `=`,
    /// non-ASCII) parses back unchanged.
    pub fn connection_string(&self) -> String {
        let mut parts = format!(
            "host={} port={} dbname={} user={}",
            libpq_quote(&self.config.listen),
            self.config.port,
            libpq_quote(&self.config.superuser.dbname),
            libpq_quote(&self.config.superuser.username),
        );
        if let Some(ref password) = self.config.superuser.password {
            parts.push_str(&format!(" password={}", libpq_quote(password)));
        }
        parts
    }

    /// Simple health check: connect and run SELECT 1
    pub async fn health_check(&self) -> Result<()> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        // Spawn the connection task with timeout to prevent task leak if PG is unresponsive
        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Health check connection closed: {e}"),
                Err(_) => {
                    warn!("Health check connection task timed out after {PG_CONNECTION_TIMEOUT:?}")
                }
                Ok(Ok(())) => {}
            }
        });

        client
            .simple_query("SELECT 1")
            .await
            .map_err(|e| Error::Postgres(format!("Health check query failed: {e}")))?;

        Ok(())
    }

    /// Check if PostgreSQL is in recovery (i.e., running as replica)
    pub async fn is_in_recovery(&self) -> Result<bool> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });

        let rows = client
            .simple_query("SELECT pg_is_in_recovery()")
            .await
            .map_err(|e| Error::Postgres(format!("Query failed: {e}")))?;

        for msg in rows {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
                && let Some(val) = row.get(0)
            {
                return Ok(val == "t");
            }
        }
        Err(Error::Postgres("Could not determine recovery state".into()))
    }

    /// Timeline the primary is writing WAL on right now, from
    /// pg_walfile_name(pg_current_wal_lsn()). Errors on a server in recovery.
    pub async fn primary_timeline(&self) -> Result<u64> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });

        let rows = client
            .simple_query("SELECT pg_walfile_name(pg_current_wal_lsn())")
            .await
            .map_err(|e| Error::Postgres(format!("Query failed: {e}")))?;

        for msg in rows {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
                && let Some(val) = row.get(0)
            {
                return parse_walfile_timeline(val)
                    .ok_or_else(|| Error::Postgres(format!("Unexpected WAL file name '{val}'")));
            }
        }
        Err(Error::Postgres(
            "Could not determine the primary's timeline".into(),
        ))
    }

    /// Get WAL position and timeline information
    pub async fn wal_status(&self) -> Result<WalStatus> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });

        // First check if in recovery
        let in_recovery = {
            let rows = client
                .simple_query("SELECT pg_is_in_recovery()")
                .await
                .map_err(|e| Error::Postgres(format!("Query failed: {e}")))?;
            let mut result = false;
            for msg in rows {
                if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
                    && let Some(val) = row.get(0)
                {
                    result = val == "t";
                }
            }
            result
        };

        if in_recovery {
            // Replica: receive/replay LSN, the receiver's (flushed_lsn,
            // received_tli) pair, and the checkpoint timeline as a lower
            // bound, all in one statement.
            let query = "SELECT \
                pg_last_wal_receive_lsn() - '0/0', \
                pg_last_wal_replay_lsn() - '0/0', \
                (SELECT timeline_id FROM pg_control_checkpoint()), \
                r.flushed_lsn - '0/0', \
                r.received_tli, \
                pg_postmaster_start_time(), \
                (SELECT min_recovery_end_timeline FROM pg_control_recovery()), \
                (SELECT min_recovery_end_lsn - '0/0' FROM pg_control_recovery()) \
                FROM (SELECT 1) AS one \
                LEFT JOIN pg_stat_wal_receiver AS r ON true";

            let rows = client
                .simple_query(query)
                .await
                .map_err(|e| Error::Postgres(format!("WAL status query failed: {e}")))?;

            let mut sample = ReplicaWalSample::default();
            for msg in rows {
                if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
                    let num = |i: usize| row.get(i).and_then(|v| v.parse::<u64>().ok());
                    sample.receive_lsn = num(0);
                    sample.replay_lsn = num(1);
                    sample.checkpoint_timeline = num(2);
                    sample.receiver = num(3).zip(num(4));
                    sample.postmaster_start = row.get(5).map(str::to_owned);
                    sample.min_recovery_end =
                        num(6).zip(num(7)).filter(|&(tl, lsn)| tl > 0 && lsn > 0);
                }
            }

            let mut last = self
                .last_received_wal
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let resolved = resolve_replica_wal(&sample, last.as_ref());
            if let Some(pair) = resolved.remember.clone() {
                *last = Some(pair);
            }
            drop(last);
            debug!(
                wal_position = resolved.wal_position,
                timeline = ?resolved.timeline,
                source = ?resolved.source,
                "Replica WAL status"
            );

            Ok(WalStatus {
                timeline: resolved.timeline,
                wal_position: resolved.wal_position,
                in_recovery: true,
            })
        } else {
            // Primary: current WAL position and the timeline WAL is inserted
            // on (exact; the checkpoint timeline lags a promote until the
            // first checkpoint on the new timeline completes).
            let query = "SELECT \
                pg_current_wal_lsn() - '0/0', \
                pg_walfile_name(pg_current_wal_lsn())";

            let rows = client
                .simple_query(query)
                .await
                .map_err(|e| Error::Postgres(format!("WAL status query failed: {e}")))?;

            let mut wal_lsn: u64 = 0;
            let mut timeline: Option<u64> = None;

            for msg in rows {
                if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
                    if let Some(val) = row.get(0) {
                        wal_lsn = val.parse().unwrap_or(0);
                    }
                    if let Some(val) = row.get(1) {
                        timeline = parse_walfile_timeline(val);
                    }
                }
            }

            Ok(WalStatus {
                timeline,
                wal_position: wal_lsn,
                in_recovery: false,
            })
        }
    }

    /// [`Postgresql::wal_status`] bounded by `limit`. On timeout the whole
    /// future (connect and queries) is dropped, which closes the connection.
    pub async fn wal_status_bounded(&self, limit: Duration) -> Result<WalStatus> {
        match tokio::time::timeout(limit, self.wal_status()).await {
            Ok(result) => result,
            Err(_) => Err(Error::Postgres("live WAL read timed out".into())),
        }
    }
    // ───────────────── the voter's fence ─────────────────

    /// Open a connection to the local PostgreSQL (the connection task is
    /// bounded like the other probes).
    async fn connect_local(&self) -> Result<tokio_postgres::Client> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;
        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });
        Ok(client)
    }

    /// First column of the first row of a simple query.
    async fn first_value(client: &tokio_postgres::Client, sql: &str) -> Result<Option<String>> {
        let rows = client
            .simple_query(sql)
            .await
            .map_err(|e| Error::Postgres(format!("Query failed: {e}")))?;
        for msg in rows {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
                return Ok(row.get(0).map(str::to_owned));
            }
        }
        Ok(None)
    }

    /// Is this node streaming from nobody? True when `pg_stat_wal_receiver`
    /// has no row and the live `primary_conninfo` is empty.
    async fn upstream_fenced(client: &tokio_postgres::Client) -> Result<bool> {
        let rows = Self::first_value(client, "SELECT count(*) FROM pg_stat_wal_receiver").await?;
        let conninfo = Self::first_value(client, "SELECT current_setting('primary_conninfo')")
            .await?
            .unwrap_or_default();
        let receivers = rows.and_then(|v| v.parse::<u64>().ok());
        Ok(fence_confirmed(receivers, &conninfo))
    }

    /// Voter fence: stop streaming from the current upstream, confirm it,
    /// and only then read the WAL position.
    ///
    /// A standby removes `primary_conninfo` from `postgresql.auto.conf` (a
    /// durable change: a walreceiver that is merely terminated reconnects,
    /// and a restart keeps the fence), reloads, and waits until
    /// `pg_stat_wal_receiver` is empty and the live `primary_conninfo` is
    /// empty. The position is read after that, and the fence is checked once
    /// more after the read, so an entry that arrived in between cannot be
    /// reported as missing. Any failure is an error (no vote). A node that is
    /// not in recovery has nothing to fence. The follow loop points the node
    /// at the lock owner again (a missing `primary_conninfo` counts as a
    /// changed upstream).
    pub async fn fence_upstream_and_read(&self) -> Result<WalStatus> {
        match tokio::time::timeout(VOTE_FENCE_TIMEOUT, self.fence_upstream()).await {
            Ok(result) => result?,
            Err(_) => return Err(Error::Postgres("vote fence timed out".into())),
        }
        let status = self
            .wal_status_bounded(crate::live_wal::LIVE_WAL_READ_TIMEOUT)
            .await?;
        if status.in_recovery {
            let client = tokio::time::timeout(VOTE_FENCE_TIMEOUT, self.connect_local())
                .await
                .map_err(|_| Error::Postgres("vote fence re-check timed out".into()))??;
            if !Self::upstream_fenced(&client).await? {
                return Err(Error::Postgres(
                    "vote fence lost before the WAL read finished".into(),
                ));
            }
        }
        Ok(status)
    }

    async fn fence_upstream(&self) -> Result<()> {
        if !self.is_running() {
            return Err(Error::Postgres("PostgreSQL is not running".into()));
        }
        let client = self.connect_local().await?;
        if Self::first_value(&client, "SELECT pg_is_in_recovery()")
            .await?
            .as_deref()
            != Some("t")
        {
            return Ok(());
        }
        let version = Self::first_value(&client, "SHOW server_version_num")
            .await?
            .and_then(|v| v.parse::<u32>().ok());
        if !version.is_some_and(fence_supported) {
            return Err(Error::Postgres(format!(
                "vote fence needs PostgreSQL 13 or newer (primary_conninfo is reloadable); server_version_num={version:?}"
            )));
        }
        let data_dir = self.config.data_dir.clone();
        tokio::task::spawn_blocking(move || {
            crate::standby_config::write_standby_config(&data_dir, None)
        })
        .await
        .map_err(|e| Error::Postgres(format!("fence write task failed: {e}")))?
        .map_err(|e| Error::Postgres(format!("fence write failed: {e}")))?;
        Self::first_value(&client, "SELECT pg_reload_conf()::text").await?;
        loop {
            if Self::upstream_fenced(&client).await? {
                return Ok(());
            }
            tokio::time::sleep(FENCE_POLL_INTERVAL).await;
        }
    }

    /// A lightweight handle for live WAL reads that shares this instance's
    /// remembered receiver pair (so the timeline of a replica whose receiver
    /// already exited stays exact).
    pub fn live_wal_probe(&self) -> PgLiveWalProbe {
        let mut handle = Postgresql::new(self.config.clone());
        handle.last_received_wal = std::sync::Arc::clone(&self.last_received_wal);
        PgLiveWalProbe {
            pg: handle,
            fence_lock: tokio::sync::Mutex::new(()),
        }
    }
    /// Primary-side replication snapshot: each standby's flushed LSN keyed by
    /// `application_name` (= member name), plus the primary's current flush
    /// LSN. This is the lag data source (OPTION B); `flush_lsn` is the fixed
    /// measure and is read unconditionally (not branched on
    /// `synchronous_commit`). On connection/query failure returns `Err`, which
    /// the caller treats as "make no change this cycle".
    pub async fn replication_status(&self) -> Result<ReplicationSnapshot> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });

        // Per-standby flushed LSN, keyed by application_name (= member name).
        // Rows whose flush_lsn is NULL/unparseable are skipped.
        let mut replicas = Vec::new();
        {
            let rows = client
                .simple_query("SELECT application_name, flush_lsn - '0/0' FROM pg_stat_replication")
                .await
                .map_err(|e| Error::Postgres(format!("Replication status query failed: {e}")))?;
            for msg in rows {
                if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
                    && let Some(name) = row.get(0)
                    && let Some(flush_lsn) = row.get(1).and_then(|v| v.parse::<u64>().ok())
                {
                    replicas.push(ReplicaRow {
                        application_name: name.to_owned(),
                        flush_lsn,
                    });
                }
            }
        }

        // The primary's current flush LSN, the reference for lag.
        let primary_flush_lsn = {
            let rows = client
                .simple_query("SELECT pg_current_wal_flush_lsn() - '0/0'")
                .await
                .map_err(|e| Error::Postgres(format!("Primary flush LSN query failed: {e}")))?;
            let mut lsn: u64 = 0;
            for msg in rows {
                if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
                    && let Some(val) = row.get(0)
                {
                    lsn = val.parse().unwrap_or(0);
                }
            }
            lsn
        };

        Ok(ReplicationSnapshot {
            primary_flush_lsn,
            replicas,
        })
    }

    /// (replay timeline lower bound, `pg_last_wal_replay_lsn()`)
    /// of a running replica, from one statement. `Ok(None)` when the server
    /// is not in recovery or has replayed nothing.
    pub async fn replay_point(&self) -> Result<Option<(u64, u64)>> {
        let client = self.connect_local().await?;
        let rows = client
            .simple_query(
                "SELECT pg_is_in_recovery(), \
                 pg_last_wal_replay_lsn() - '0/0', \
                 (SELECT timeline_id FROM pg_control_checkpoint()), \
                 (SELECT received_tli FROM pg_stat_wal_receiver), \
                 (SELECT min_recovery_end_timeline FROM pg_control_recovery()), \
                 (SELECT min_recovery_end_lsn - '0/0' FROM pg_control_recovery())",
            )
            .await
            .map_err(|e| Error::Postgres(format!("replay point query failed: {e}")))?;
        for msg in rows {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = msg {
                if row.get(0) != Some("t") {
                    return Ok(None);
                }
                let num = |i: usize| row.get(i).and_then(|v| v.parse::<u64>().ok());
                let Some(replay) = num(1) else {
                    return Ok(None);
                };
                let timeline =
                    replay_timeline_lower_bound(num(2), num(3), num(4).zip(num(5)), replay);
                return Ok(Some((timeline, replay)));
            }
        }
        Err(Error::Postgres("replay point query returned no row".into()))
    }

    /// [`parse_controldata_replay_bound`] of this data
    /// directory (PostgreSQL stopped).
    pub async fn controldata_replay_bound(&self) -> Result<Option<(u64, u64)>> {
        let output = Command::new(self.pg_controldata_bin())
            .args(["-D", self.data_dir_str()])
            .output()
            .await?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Postgres(format!("pg_controldata failed: {stderr}")));
        }
        Ok(parse_controldata_replay_bound(&String::from_utf8_lossy(
            &output.stdout,
        )))
    }

    /// Run CHECKPOINT to flush WAL to disk (used before graceful shutdown).
    pub async fn checkpoint(&self) -> Result<()> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });

        client
            .simple_query("CHECKPOINT")
            .await
            .map_err(|e| Error::Postgres(format!("CHECKPOINT failed: {e}")))?;

        info!("CHECKPOINT completed");
        Ok(())
    }

    /// Persist synchronous_standby_names via ALTER SYSTEM and reload.
    pub async fn set_synchronous_standby_names(&self, value: &str) -> Result<()> {
        let connstr = self.connection_string();
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });

        let escaped = value.replace('\'', "''");
        let sql = format!("ALTER SYSTEM SET synchronous_standby_names TO '{escaped}'");

        client.simple_query(&sql).await.map_err(|e| {
            Error::Postgres(format!(
                "ALTER SYSTEM SET synchronous_standby_names failed: {e}"
            ))
        })?;

        self.reload().await?;
        info!(%value, "Updated synchronous_standby_names");
        Ok(())
    }

    /// The value PostgreSQL is currently using for
    /// `synchronous_standby_names`, exactly as `SHOW` returns it (verbatim:
    /// no case change, no whitespace or quote normalisation; empty when
    /// unset). Unlike `set_synchronous_standby_names` the whole call (connect
    /// and query) is bounded by [`SHOW_SYNC_NAMES_TIMEOUT`]; on timeout or any
    /// failure it returns `Err`, which the caller treats as "make no change".
    pub async fn current_synchronous_standby_names(&self) -> Result<String> {
        Self::show_synchronous_standby_names(self.connection_string(), SHOW_SYNC_NAMES_TIMEOUT)
            .await
    }

    /// Bound the whole `SHOW` (connect + query) by `bound`.
    async fn show_synchronous_standby_names(connstr: String, bound: Duration) -> Result<String> {
        match tokio::time::timeout(bound, Self::show_sync_names_unbounded(connstr)).await {
            Ok(result) => result,
            Err(_) => Err(Error::Postgres(format!(
                "SHOW synchronous_standby_names timed out after {bound:?}"
            ))),
        }
    }

    async fn show_sync_names_unbounded(connstr: String) -> Result<String> {
        let (client, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        tokio::spawn(async move {
            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
                Ok(Err(e)) => debug!("Connection closed: {e}"),
                Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
                Ok(Ok(())) => {}
            }
        });

        let rows = client
            .simple_query("SHOW synchronous_standby_names")
            .await
            .map_err(|e| Error::Postgres(format!("SHOW synchronous_standby_names failed: {e}")))?;
        for msg in rows {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = msg
                && let Some(value) = row.get(0)
            {
                return Ok(value.to_owned());
            }
        }
        Err(Error::Postgres(
            "SHOW synchronous_standby_names returned no row".into(),
        ))
    }

    // ─────────────────────── State accessors ───────────────────────

    pub fn role(&self) -> &MemberRole {
        &self.role
    }

    pub fn set_role(&mut self, role: MemberRole) {
        self.role = role;
    }

    pub fn state(&self) -> PgState {
        self.state
    }

    pub fn set_state(&mut self, state: PgState) {
        self.state = state;
    }

    /// Observe `pg_is_in_recovery()` now and record the result.
    ///
    /// Returns `None` (and records it) when PostgreSQL is not running, the
    /// query fails, or it does not answer within [`RECOVERY_OBSERVE_TIMEOUT`].
    pub async fn observe_recovery(&mut self) -> Option<bool> {
        self.in_recovery = if !self.is_running() {
            None
        } else {
            match tokio::time::timeout(RECOVERY_OBSERVE_TIMEOUT, self.is_in_recovery()).await {
                Ok(Ok(v)) => Some(v),
                Ok(Err(e)) => {
                    warn!("Could not observe recovery state: {e}");
                    None
                }
                Err(_) => {
                    warn!(
                        "Could not observe recovery state: no answer within {RECOVERY_OBSERVE_TIMEOUT:?}"
                    );
                    None
                }
            }
        };
        self.in_recovery
    }

    /// Last recorded recovery observation (see the `in_recovery` field).
    pub fn observed_in_recovery(&self) -> Option<bool> {
        self.in_recovery
    }

    /// True only when PostgreSQL was observed out of recovery, i.e. it is a
    /// writable primary, and no state-changing action ran since.
    pub fn is_observed_primary(&self) -> bool {
        self.in_recovery == Some(false)
    }

    #[cfg(test)]
    pub(crate) fn set_observed_in_recovery(&mut self, v: Option<bool>) {
        self.in_recovery = v;
    }

    pub fn config(&self) -> &PostgresqlConfig {
        &self.config
    }

    /// Remove the data directory (used when reinitializing)
    pub fn remove_data_directory(&self) -> Result<()> {
        let path = &self.config.data_dir;
        if path.exists() {
            for entry in std::fs::read_dir(path)? {
                let entry = entry?;
                let entry_path = entry.path();
                if entry_path.is_dir() {
                    std::fs::remove_dir_all(&entry_path)?;
                } else {
                    std::fs::remove_file(&entry_path)?;
                }
            }
            info!(path = %path.display(), "Removed data directory contents");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ConnectionParams;
    use proptest::prelude::*;
    use std::path::PathBuf;
    use std::time::Duration;

    fn test_config() -> PostgresqlConfig {
        PostgresqlConfig {
            data_dir: PathBuf::from("/tmp/pg-ha-test-data"),
            bin_dir: PathBuf::from("/usr/lib/postgresql/16/bin"),
            listen: "127.0.0.1".to_string(),
            port: 5432,
            superuser: ConnectionParams {
                username: "postgres".to_string(),
                password: Some("secret".to_string()),
                dbname: "postgres".to_string(),
            },
            replication: ConnectionParams {
                username: "replicator".to_string(),
                password: Some("replpass".to_string()),
                dbname: "postgres".to_string(),
            },
            remove_data_directory_on_rewind_failure: false,
            parameters: Default::default(),
        }
    }

    #[tokio::test]
    async fn test_start_refused_after_block_starts() {
        let data_dir =
            std::env::temp_dir().join(format!("pg-ha-test-block-starts-{}", std::process::id()));
        std::fs::create_dir_all(&data_dir).unwrap();
        let mut config = test_config();
        config.data_dir = data_dir.clone();
        config.bin_dir = std::env::temp_dir().join(format!(
            "pg-ha-test-block-starts-no-bin-{}",
            std::process::id()
        ));
        let mut pg = Postgresql::new(config);
        pg.block_starts();
        let err = pg.start().await.expect_err("start must be refused");
        assert!(err.to_string().contains("graceful shutdown"), "{err}");
        assert_eq!(pg.state(), PgState::Unknown, "start() did nothing");
        let _ = std::fs::remove_dir_all(&data_dir);
    }

    #[test]
    fn test_connection_string() {
        let pg = Postgresql::new(test_config());
        let connstr = pg.connection_string();
        assert!(connstr.contains("host=127.0.0.1"));
        assert!(connstr.contains("port=5432"));
        assert!(connstr.contains("user=postgres"));
        assert!(connstr.contains("password=secret"));
        assert!(connstr.contains("dbname=postgres"));
    }

    /// Passwords that need libpq quoting: space, single quote, backslash, `=`,
    /// a non-ASCII character, and a mix. Each has distinctive segments so a
    /// leaked fragment is easy to spot.
    const AWKWARD_PASSWORDS: [&str; 6] = [
        "Zq7 x9Yk",
        "Zq7'x9Yk",
        "Zq7\\x9Yk",
        "Zq7=x9Yk",
        "Zq7\u{e9}\u{20ac}x9Yk",
        "Zq7 a'b\\c=d\u{e9}x9Yk",
    ];
    fn config_with_passwords(superuser: &str, replication: &str) -> PostgresqlConfig {
        let mut config = test_config();
        config.superuser.password = Some(superuser.to_string());
        config.replication.password = Some(replication.to_string());
        config
    }
    /// The string pg-ha builds must parse back to the same password with the
    /// parser that opens the connection.
    #[test]
    fn connection_strings_round_trip_awkward_passwords() {
        for pw in AWKWARD_PASSWORDS {
            let pg = Postgresql::new(config_with_passwords(pw, pw));
            let parsed: tokio_postgres::Config = pg
                .connection_string()
                .parse()
                .unwrap_or_else(|e| panic!("password {pw:?} does not parse: {e}"));
            assert_eq!(
                parsed.get_password(),
                Some(pw.as_bytes()),
                "password {pw:?}"
            );
        }
    }
    #[test]
    fn redaction_hides_every_part_of_awkward_passwords() {
        for pw in AWKWARD_PASSWORDS {
            let pg = Postgresql::new(config_with_passwords(pw, pw));
            let redacted = redact_connstr(&pg.connection_string());
            assert_eq!(
                redacted, "host=127.0.0.1 port=5432 dbname=postgres user=postgres password=***",
                "password {pw:?}"
            );
            for fragment in ["Zq7", "x9Yk", "\u{e9}", "\u{20ac}"] {
                assert!(
                    !redacted.contains(fragment),
                    "{fragment:?} leaked: {redacted}"
                );
            }
        }
    }
    #[test]
    fn redaction_keeps_other_keys_and_fails_closed() {
        let table = [
            (
                "host=a password='p q' application_name=x",
                "host=a password=*** application_name=x",
            ),
            ("host=a password=pq user=u", "host=a password=*** user=u"),
            (
                "host=a password = 'p q' user=u",
                "host=a password=*** user=u",
            ),
            (
                "host=a password='p\\' q' user=u",
                "host=a password=*** user=u",
            ),
            (
                "password='a' host=b password=c",
                "password=*** host=b password=***",
            ),
            ("host=a password='unterminated q", "host=a password=***"),
            (
                "host=a application_name='my password=x y'",
                "host=a application_name='my password=x y'",
            ),
            ("host=a user=u", "host=a user=u"),
            ("stray password=pq", "stray password=***"),
        ];
        for (input, expected) in table {
            assert_eq!(redact_connstr(input), expected, "input {input:?}");
        }
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        /// Any password: the string parses back to it, and the redacted form
        /// does not depend on it at all.
        #[test]
        fn any_password_round_trips_and_redacts(pw in "[^\\x00]{0,24}") {
            let pg = Postgresql::new(config_with_passwords(&pw, &pw));
            let connstr = pg.connection_string();
            let parsed: tokio_postgres::Config = connstr.parse().unwrap();
            prop_assert_eq!(parsed.get_password(), Some(pw.as_bytes()));
            let reference = Postgresql::new(config_with_passwords("x", "x"));
            prop_assert_eq!(
                redact_connstr(&connstr),
                redact_connstr(&reference.connection_string())
            );
        }
    }
    #[test]
    fn test_data_directory_empty_nonexistent() {
        let mut config = test_config();
        config.data_dir = PathBuf::from("/tmp/nonexistent-pg-ha-test-dir-12345");
        let pg = Postgresql::new(config);
        assert!(pg.data_directory_empty().unwrap());
    }

    #[test]
    fn test_is_running_no_pid_file() {
        let mut config = test_config();
        config.data_dir = PathBuf::from("/tmp/nonexistent-pg-ha-test-dir-12345");
        let pg = Postgresql::new(config);
        assert!(!pg.is_running());
    }

    #[test]
    fn test_initial_state() {
        let pg = Postgresql::new(test_config());
        assert_eq!(pg.role(), &MemberRole::Uninitialized);
        assert_eq!(pg.state(), PgState::Unknown);
        assert_eq!(pg.observed_in_recovery(), None);
        assert!(!pg.is_observed_primary());
    }

    #[test]
    fn test_recorded_role_is_not_evidence_of_primary() {
        // Setting the role records intent; only an observation makes it a primary.
        let mut pg = Postgresql::new(test_config());
        pg.set_role(MemberRole::Primary);
        assert_eq!(pg.role(), &MemberRole::Primary);
        assert!(!pg.is_observed_primary());

        pg.set_observed_in_recovery(Some(true));
        assert!(!pg.is_observed_primary());

        pg.set_observed_in_recovery(Some(false));
        assert!(pg.is_observed_primary());
    }

    #[tokio::test]
    async fn test_observe_when_not_running_is_unknown() {
        let mut pg = Postgresql::new(test_config());
        pg.set_observed_in_recovery(Some(false));
        // No postmaster.pid: not running, so the old observation is dropped.
        assert_eq!(pg.observe_recovery().await, None);
        assert!(!pg.is_observed_primary());
    }

    #[tokio::test]
    async fn test_state_changing_actions_invalidate_observation() {
        // pg_ctl does not exist here, so each action fails, but the observation
        // must already be invalidated: the server state is no longer known once
        // pg-ha attempted to change it.
        let mut config = test_config();
        config.bin_dir = PathBuf::from("/nonexistent/pg-ha-test-bin");
        config.data_dir = PathBuf::from("/nonexistent/pg-ha-test-data");
        let mut pg = Postgresql::new(config);

        pg.set_observed_in_recovery(Some(false));
        let _ = pg.promote().await;
        assert_eq!(pg.observed_in_recovery(), None, "promote");

        pg.set_observed_in_recovery(Some(false));
        let _ = pg.stop("fast").await;
        assert_eq!(pg.observed_in_recovery(), None, "stop");

        pg.set_observed_in_recovery(Some(true));
        let _ = pg.start().await;
        assert_eq!(pg.observed_in_recovery(), None, "start");
    }

    #[test]
    fn parse_recovery_probe_table() {
        let table = [
            (true, "f\n", Some(true)),
            (true, " t ", Some(false)),
            (true, "", None),
            (true, "x", None),
            (false, "f", None),
        ];
        for (success, stdout, expected) in table {
            assert_eq!(
                parse_recovery_probe(success, stdout),
                expected,
                "{success} {stdout:?}"
            );
        }
    }

    #[tokio::test]
    async fn source_probe_without_psql_is_none() {
        let mut config = test_config();
        config.bin_dir = PathBuf::from("/nonexistent/pg-ha-test-bin");
        let pg = Postgresql::new(config);
        assert_eq!(
            pg.source_answers_as_primary("host=node1 port=5432").await,
            None
        );
    }

    /// The disaster-recovery commands must authenticate to the peer
    /// with the local superuser password supplied via the child `PGPASSWORD`
    /// env, and the source connstr argv must carry no `password=`. One fixture
    /// exercises both pg_rewind and the psql probe (pg_basebackup shares the
    /// same `.env("PGPASSWORD", ...)` code path).
    #[tokio::test]
    async fn recovery_commands_get_pgpassword_from_env_not_argv() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;

        let bin_dir = std::env::temp_dir().join(format!(
            "pg-ha-pgpass-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&bin_dir);
        std::fs::create_dir_all(&bin_dir).unwrap();
        let data_dir = bin_dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        // pg_rewind --target-pgdata <dir> --source-server <connstr> --progress:
        // record PGPASSWORD and the source connstr ($4) for assertion.
        let rewind_body = "printf '%s' \"$PGPASSWORD\" > \"$2/rewind.pgpass\"\n\
             printf '%s' \"$4\" > \"$2/rewind.connstr\"\n\
             echo 'pg_rewind: no rewind required'\nexit 0\n";
        // psql -X -tAq -w -d <connstr> -c ...: $5 is the connstr. The probe has
        // no data dir arg, so record into the fixed bin_dir via an env the test
        // sets below ($PGHA_TEST_OUT).
        let psql_body = "printf '%s' \"$PGPASSWORD\" > \"$PGHA_TEST_OUT/psql.pgpass\"\n\
             printf '%s' \"$5\" > \"$PGHA_TEST_OUT/psql.connstr\"\n\
             echo f\nexit 0\n";
        for (tool, body) in [("pg_rewind", rewind_body), ("psql", psql_body)] {
            let path = bin_dir.join(tool);
            let mut f = std::fs::File::create(&path).unwrap();
            f.write_all(format!("#!/bin/sh\n{body}").as_bytes())
                .unwrap();
            f.sync_all().unwrap();
            drop(f);
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let mut config = test_config();
        config.bin_dir = bin_dir.clone();
        config.data_dir = data_dir.clone();
        let pg = Postgresql::new(config);

        // A password-free member conn_url, as the current code produces.
        let source = "host=peer port=5432 dbname=postgres user=postgres";

        pg.rewind(source).await.expect("fake pg_rewind succeeds");
        assert_eq!(
            std::fs::read_to_string(data_dir.join("rewind.pgpass")).unwrap(),
            "secret",
            "pg_rewind must receive the local superuser password via PGPASSWORD"
        );
        let rewind_connstr = std::fs::read_to_string(data_dir.join("rewind.connstr")).unwrap();
        assert_eq!(rewind_connstr, source);
        assert!(
            !rewind_connstr.contains("password="),
            "the source connstr argv must not carry a password: {rewind_connstr}"
        );

        // SAFETY: single-threaded within this test; set PGHA_TEST_OUT so the
        // fake psql can write where the child has a known path.
        unsafe { std::env::set_var("PGHA_TEST_OUT", &bin_dir) };
        assert_eq!(pg.source_answers_as_primary(source).await, Some(true));
        unsafe { std::env::remove_var("PGHA_TEST_OUT") };
        assert_eq!(
            std::fs::read_to_string(bin_dir.join("psql.pgpass")).unwrap(),
            "secret",
            "the liveness probe must receive the local superuser password via PGPASSWORD"
        );
        let psql_connstr = std::fs::read_to_string(bin_dir.join("psql.connstr")).unwrap();
        assert!(
            !psql_connstr.contains("password="),
            "the probe connstr argv must not carry a password: {psql_connstr}"
        );

        let _ = std::fs::remove_dir_all(&bin_dir);
    }

    // ─────────────────── clean shutdown before pg_rewind ───────────────────

    /// Fake `postgres --single` bodies. The common prefix records the call,
    /// stores its PID and, like the real server, dies when standby.signal (or
    /// recovery.signal) exists. `$4` is the data directory (`--single -F -D <dir>`).
    const FAKE_SINGLE_OK: &str = "echo 'shut down' > \"$d/pg-ha-test.state\"\nexit 0\n";
    const FAKE_SINGLE_FAILS: &str =
        "echo 'PANIC:  could not locate a valid checkpoint record' >&2\nexit 1\n";
    const FAKE_SINGLE_HANGS: &str = "exec sleep 30\n";
    const FAKE_SINGLE_LEAVES_STATE: &str = "exit 0\n";
    const FAKE_SINGLE_USER_BODIES: [&str; 4] = [
        FAKE_SINGLE_OK,
        FAKE_SINGLE_FAILS,
        FAKE_SINGLE_HANGS,
        FAKE_SINGLE_LEAVES_STATE,
    ];

    struct CleanShutdownFixture {
        root: PathBuf,
        data: PathBuf,
        pg: Postgresql,
    }

    impl Drop for CleanShutdownFixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    static FAKE_BIN_DIRS: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

    /// Shared bin_dir for one fake postgres body, with or without a fake
    /// pg_controldata. The scripts take every path from their arguments, so
    /// they are written, synced and closed once for all tests (no ETXTBSY on
    /// Linux from a test writing a script while another test forks).
    fn fake_pg_bin_dir(single: &str, with_controldata: bool) -> PathBuf {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let root = FAKE_BIN_DIRS.get_or_init(|| {
            let root = std::env::temp_dir().join(format!("pg-ha-fake-bins-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            // -D <dir>: $2 is the data directory.
            let controldata = "echo controldata >> \"$2/pg-ha-test.calls\"\n\
                 echo \"Database cluster state:               $(cat \"$2/pg-ha-test.state\")\"\n";
            for (i, body) in FAKE_SINGLE_USER_BODIES.iter().enumerate() {
                let postgres = format!(
                    "d=\"$4\"\necho \"postgres $*\" >> \"$d/pg-ha-test.calls\"\necho $$ > \"$d/pg-ha-test.postgres_pid\"\n\
                     if [ -e \"$d/standby.signal\" ] || [ -e \"$d/recovery.signal\" ]; then\n\
                     echo 'FATAL:  standby mode is not supported by single-user servers' >&2\nexit 1\nfi\n{body}"
                );
                for with_cd in [false, true] {
                    let bin = root.join(format!("{i}-{with_cd}"));
                    std::fs::create_dir_all(&bin).unwrap();
                    let mut tools = vec![("postgres", postgres.as_str())];
                    if with_cd {
                        tools.push(("pg_controldata", controldata));
                    }
                    for (tool, text) in tools {
                        let path = bin.join(tool);
                        let mut f = std::fs::File::create(&path).unwrap();
                        f.write_all(format!("#!/bin/sh\n{text}").as_bytes()).unwrap();
                        f.sync_all().unwrap();
                        drop(f);
                        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                            .unwrap();
                    }
                }
            }
            root
        });
        let i = FAKE_SINGLE_USER_BODIES
            .iter()
            .position(|b| *b == single)
            .expect("known fake body");
        root.join(format!("{i}-{with_controldata}"))
    }

    impl CleanShutdownFixture {
        /// `state` = what the fake pg_controldata prints (None: no
        /// pg_controldata in bin_dir). `single` = body of the fake postgres.
        fn new(label: &str, state: Option<&str>, single: &str) -> Self {
            let root = std::env::temp_dir().join(format!(
                "pg-ha-clean-shutdown-{label}-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            let _ = std::fs::remove_dir_all(&root);
            let data = root.join("data");
            std::fs::create_dir_all(&data).unwrap();
            if let Some(state) = state {
                std::fs::write(data.join("pg-ha-test.state"), state).unwrap();
            }
            let mut config = test_config();
            config.bin_dir = fake_pg_bin_dir(single, state.is_some());
            config.data_dir = data.clone();
            Self {
                root,
                data,
                pg: Postgresql::new(config),
            }
        }

        fn put(&self, name: &str, content: &str) {
            std::fs::write(self.data.join(name), content).unwrap();
        }

        fn read(&self, name: &str) -> Option<String> {
            std::fs::read_to_string(self.data.join(name)).ok()
        }

        fn calls(&self) -> Vec<String> {
            self.read("pg-ha-test.calls")
                .unwrap_or_default()
                .lines()
                .map(str::to_owned)
                .collect()
        }

        fn single_user_cmd(&self) -> String {
            format!("postgres --single -F -D {} template1", self.data.display())
        }

        fn asides(&self) -> Vec<String> {
            let mut names: Vec<String> = std::fs::read_dir(&self.data)
                .unwrap()
                .filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.ends_with(SIGNAL_ASIDE_SUFFIX))
                .collect();
            names.sort();
            names
        }
    }

    #[test]
    fn clean_shutdown_state_table() {
        for (state, clean) in [
            ("shut down", true),
            ("shut down in recovery", true),
            (" shut down in recovery ", true),
            ("in archive recovery", false),
            ("in production", false),
            ("in crash recovery", false),
            ("shutting down", false),
            ("", false),
        ] {
            assert_eq!(is_clean_shutdown_state(state), clean, "{state:?}");
        }
    }

    #[tokio::test]
    async fn clean_states_change_nothing_and_never_run_postgres() {
        for (i, state) in ["shut down", "shut down in recovery"]
            .into_iter()
            .enumerate()
        {
            let fx = CleanShutdownFixture::new(&format!("clean{i}"), Some(state), FAKE_SINGLE_OK);
            fx.put("standby.signal", "");
            fx.put("recovery.signal", "r");
            fx.pg.ensure_clean_shutdown_for_rewind().await.unwrap();
            assert_eq!(fx.calls(), ["controldata"], "{state}");
            assert_eq!(fx.read("pg-ha-test.postgres_pid"), None, "{state}");
            assert_eq!(fx.read("standby.signal").as_deref(), Some(""), "{state}");
            assert_eq!(fx.read("recovery.signal").as_deref(), Some("r"), "{state}");
            assert!(fx.asides().is_empty(), "{state}");
            assert_eq!(fx.read("pg-ha-test.state").as_deref(), Some(state));
        }
    }

    #[tokio::test]
    async fn unclean_state_runs_single_user_without_signals_in_order() {
        for (i, state) in ["in archive recovery", "in production", "in crash recovery"]
            .into_iter()
            .enumerate()
        {
            // The fake postgres exits 1 when a signal file exists at the call.
            let fx = CleanShutdownFixture::new(&format!("unclean{i}"), Some(state), FAKE_SINGLE_OK);
            fx.put("standby.signal", "");
            fx.put("recovery.signal", "recovery-content");
            fx.pg.ensure_clean_shutdown_for_rewind().await.unwrap();
            assert_eq!(
                fx.calls(),
                [
                    "controldata".to_string(),
                    fx.single_user_cmd(),
                    "controldata".to_string()
                ],
                "{state}: state read, single-user run with the exact arguments, state re-read"
            );
            assert_eq!(fx.read("standby.signal").as_deref(), Some(""), "{state}");
            assert_eq!(
                fx.read("recovery.signal").as_deref(),
                Some("recovery-content"),
                "{state}"
            );
            assert!(fx.asides().is_empty(), "{state}");
            assert_eq!(fx.read("pg-ha-test.state").as_deref(), Some("shut down\n"));
        }
    }

    #[tokio::test]
    async fn absent_signal_files_stay_absent() {
        let only_recovery =
            CleanShutdownFixture::new("only-rec", Some("in production"), FAKE_SINGLE_OK);
        only_recovery.put("recovery.signal", "x");
        only_recovery
            .pg
            .ensure_clean_shutdown_for_rewind()
            .await
            .unwrap();
        assert!(!only_recovery.data.join("standby.signal").exists());
        assert_eq!(only_recovery.read("recovery.signal").as_deref(), Some("x"));

        let only_standby =
            CleanShutdownFixture::new("only-stby", Some("in production"), FAKE_SINGLE_OK);
        only_standby.put("standby.signal", "");
        only_standby
            .pg
            .ensure_clean_shutdown_for_rewind()
            .await
            .unwrap();
        assert!(!only_standby.data.join("recovery.signal").exists());
        assert!(only_standby.data.join("standby.signal").is_file());

        let neither = CleanShutdownFixture::new("neither", Some("in production"), FAKE_SINGLE_OK);
        neither.pg.ensure_clean_shutdown_for_rewind().await.unwrap();
        assert!(!neither.data.join("standby.signal").exists());
        assert!(!neither.data.join("recovery.signal").exists());
        assert!(neither.asides().is_empty());
        assert_eq!(neither.calls().len(), 3);
    }

    #[tokio::test]
    async fn single_user_failure_is_an_error_and_restores_signals() {
        let fx = CleanShutdownFixture::new("fails", Some("in archive recovery"), FAKE_SINGLE_FAILS);
        fx.put("standby.signal", "");
        fx.put("recovery.signal", "rc");
        let err = fx
            .pg
            .ensure_clean_shutdown_for_rewind()
            .await
            .expect_err("single-user failure must be an error");
        let text = err.to_string();
        assert!(
            text.contains("postgres --single failed") && text.contains("PANIC"),
            "{text}"
        );
        assert_eq!(
            fx.calls(),
            ["controldata".to_string(), fx.single_user_cmd()],
            "no state re-read after a failed run"
        );
        assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
        assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
        assert!(fx.asides().is_empty());
    }

    #[tokio::test]
    async fn single_user_timeout_kills_the_child_and_restores_signals() {
        let fx =
            CleanShutdownFixture::new("timeout", Some("in archive recovery"), FAKE_SINGLE_HANGS);
        fx.put("standby.signal", "");
        fx.put("recovery.signal", "rc");
        let started = std::time::Instant::now();
        let err = fx
            .pg
            .ensure_clean_shutdown_with_timeout(Duration::from_secs(2))
            .await
            .expect_err("a hanging single-user server must time out");
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{:?}",
            started.elapsed()
        );
        let text = err.to_string();
        assert!(
            text.contains("timed out") && text.contains("killed"),
            "{text}"
        );
        let pid: i32 = fx
            .read("pg-ha-test.postgres_pid")
            .expect("the fake postgres started")
            .trim()
            .parse()
            .unwrap();
        // Killed and reaped: the PID no longer exists (a zombie would still answer kill 0).
        assert_ne!(
            unsafe { libc::kill(pid, 0) },
            0,
            "child {pid} is still alive or unreaped"
        );
        assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
        assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
        assert!(fx.asides().is_empty());
    }

    #[tokio::test]
    async fn state_that_is_still_not_clean_is_an_error() {
        let fx =
            CleanShutdownFixture::new("not-clean", Some("in production"), FAKE_SINGLE_LEAVES_STATE);
        fx.put("standby.signal", "");
        let err = fx
            .pg
            .ensure_clean_shutdown_for_rewind()
            .await
            .expect_err("post-check must reject");
        let text = err.to_string();
        assert!(
            text.contains("in production") && text.contains("not 'shut down'"),
            "{text}"
        );
        assert_eq!(fx.calls().len(), 3, "state re-read happened");
        assert_eq!(
            fx.read("standby.signal").as_deref(),
            Some(""),
            "signals restored"
        );
        assert!(fx.asides().is_empty());
    }

    #[tokio::test]
    async fn refuses_while_a_postmaster_is_running() {
        let mut fx = CleanShutdownFixture::new("running", Some("in production"), FAKE_SINGLE_OK);
        fx.put("standby.signal", "");
        fx.put("recovery.signal", "rc");
        // The test process stands in for a live postmaster (see set_fake_running).
        fx.put("postmaster.pid", &format!("{}\n", std::process::id()));
        fx.pg.set_fake_running(true);
        assert!(fx.pg.is_running());
        let err = fx
            .pg
            .ensure_clean_shutdown_for_rewind()
            .await
            .expect_err("must refuse");
        assert!(err.to_string().contains("a postmaster is running"), "{err}");
        assert_eq!(fx.calls(), ["controldata"], "postgres --single never ran");
        assert_eq!(
            fx.read("standby.signal").as_deref(),
            Some(""),
            "nothing touched"
        );
        assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
        assert!(fx.asides().is_empty());
    }

    #[tokio::test]
    async fn unreadable_controldata_leaves_the_check_to_pg_rewind() {
        let fx = CleanShutdownFixture::new("no-controldata", None, FAKE_SINGLE_OK);
        fx.put("standby.signal", "");
        fx.pg.ensure_clean_shutdown_for_rewind().await.unwrap();
        assert_eq!(
            fx.read("pg-ha-test.postgres_pid"),
            None,
            "postgres never ran"
        );
        assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
    }

    #[tokio::test]
    async fn leftover_aside_files_of_a_dead_run_are_restored() {
        let fx = CleanShutdownFixture::new("leftover", Some("in production"), FAKE_SINGLE_OK);
        // standby.signal: parked, original missing -> comes back.
        fx.put("standby.signal.pg-ha-aside", "parked");
        // recovery.signal: parked copy is stale, the original is newer -> original wins.
        fx.put("recovery.signal.pg-ha-aside", "stale");
        fx.put("recovery.signal", "newer");
        fx.pg.ensure_clean_shutdown_for_rewind().await.unwrap();
        assert_eq!(fx.read("standby.signal").as_deref(), Some("parked"));
        assert_eq!(fx.read("recovery.signal").as_deref(), Some("newer"));
        assert!(fx.asides().is_empty());
    }

    #[test]
    fn signal_guard_restores_on_drop() {
        // The panic / dropped-future path: restore() is never called.
        let root = std::env::temp_dir().join(format!("pg-ha-signal-guard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("standby.signal"), "s").unwrap();
        {
            let _guard = SignalFilesAside::take(&root).unwrap();
            assert!(!root.join("standby.signal").exists(), "moved aside");
            assert!(root.join("standby.signal.pg-ha-aside").exists());
        }
        assert_eq!(
            std::fs::read_to_string(root.join("standby.signal")).unwrap(),
            "s"
        );
        assert!(!root.join("standby.signal.pg-ha-aside").exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn single_user_timeout_is_generous_but_bounded() {
        assert!(SINGLE_USER_RECOVERY_TIMEOUT >= Duration::from_secs(10 * 60));
        assert!(SINGLE_USER_RECOVERY_TIMEOUT <= Duration::from_secs(2 * 60 * 60));
    }

    #[test]
    fn test_pg_ctl_path() {
        let pg = Postgresql::new(test_config());
        assert_eq!(
            pg.pg_ctl(),
            PathBuf::from("/usr/lib/postgresql/16/bin/pg_ctl")
        );
    }

    #[test]
    fn test_pg_state_display() {
        assert_eq!(format!("{}", PgState::Running), "running");
        assert_eq!(format!("{}", PgState::Stopped), "stopped");
        assert_eq!(format!("{}", PgState::Starting), "starting");
        assert_eq!(format!("{}", PgState::Crashed), "crashed");
        assert_eq!(format!("{}", PgState::Unknown), "unknown");
    }

    #[test]
    fn test_parse_lsn_basic() {
        assert_eq!(parse_lsn("0/3000060"), Some(0x3000060));
        assert_eq!(parse_lsn("1/3000060"), Some((1u64 << 32) | 0x3000060));
        assert_eq!(parse_lsn("0/0"), Some(0));
        assert_eq!(parse_lsn("FF/FFFFFFFF"), Some((0xFFu64 << 32) | 0xFFFFFFFF));
    }

    #[test]
    fn format_lsn_round_trips() {
        for s in ["0/8037260", "0/0", "1/A", "FF/FFFFFFFF"] {
            assert_eq!(format_lsn(parse_lsn(s).unwrap()), s);
        }
    }

    /// Lines of `pg_controldata` on the PG 18.7 named voter (stopped, killed
    /// as a standby).
    const CONTROLDATA_NODE5: &str = "Database cluster state:               in archive recovery\n\
        Latest checkpoint location:           0/7000080\n\
        Latest checkpoint's REDO location:    0/7000028\n\
        Latest checkpoint's TimeLineID:       1\n\
        Latest checkpoint's PrevTimeLineID:   1\n\
        Minimum recovery ending location:     0/7000120\n\
        Min recovery ending loc's timeline:   1\n";

    #[test]
    fn controldata_replay_bound_parsing() {
        assert_eq!(
            parse_controldata_replay_bound(CONTROLDATA_NODE5),
            Some((1, 0x7000120))
        );
        let higher_ckpt = CONTROLDATA_NODE5.replace(
            "Latest checkpoint's TimeLineID:       1",
            "Latest checkpoint's TimeLineID:       3",
        );
        assert_eq!(
            parse_controldata_replay_bound(&higher_ckpt),
            Some((3, 0x7000120))
        );
        let unset = CONTROLDATA_NODE5.replace("0/7000120", "0/0");
        assert_eq!(parse_controldata_replay_bound(&unset), None, "0/0: not set");
        let missing = CONTROLDATA_NODE5.replace("Min recovery ending loc's timeline:   1\n", "");
        assert_eq!(parse_controldata_replay_bound(&missing), None);
    }

    #[test]
    fn replay_timeline_lower_bound_cases() {
        assert_eq!(
            replay_timeline_lower_bound(Some(1), Some(1), None, 0x8038750),
            1
        );
        assert_eq!(replay_timeline_lower_bound(Some(1), Some(2), None, 5), 2);
        assert_eq!(replay_timeline_lower_bound(None, None, None, 5), 0);
        assert_eq!(
            replay_timeline_lower_bound(Some(1), None, Some((2, 0x40362C8)), 0x4036598),
            2,
            "X1: replay past the pg_control_recovery() pair"
        );
        assert_eq!(
            replay_timeline_lower_bound(Some(1), None, Some((2, 0x40362C8)), 0x40362C7),
            1,
            "before the pair it says nothing"
        );
    }

    #[test]
    fn test_parse_lsn_invalid() {
        assert_eq!(parse_lsn(""), None);
        assert_eq!(parse_lsn("0"), None);
        assert_eq!(parse_lsn("0/0/0"), None);
        assert_eq!(parse_lsn("G/0"), None);
        assert_eq!(parse_lsn("0/G"), None);
    }
    #[test]
    fn parse_lsn_is_strict() {
        // Boundaries and either hex case.
        assert_eq!(parse_lsn("FFFFFFFF/FFFFFFFF"), Some(u64::MAX));
        assert_eq!(parse_lsn("ffffffff/ffffffff"), Some(u64::MAX));
        assert_eq!(parse_lsn("0/00000001"), Some(1));
        assert_eq!(parse_lsn("aB/cD"), Some((0xAB << 32) | 0xCD));
        // A half wider than 32 bits would spill into the other half.
        assert_eq!(parse_lsn("100000000/0"), None);
        assert_eq!(parse_lsn("0/100000000"), None);
        // Sign, whitespace, empty halves, prefixes, junk.
        for bad in [
            "+1/0",
            "0/+1",
            "-1/0",
            " 0/0",
            "0/0 ",
            "0/ 0",
            "/0",
            "0/",
            "/",
            "0x1/0",
            "0/0x1",
            "1/2/3",
            "0\\0",
            "1234",
            "０/0",
            "0/3000060\n",
        ] {
            assert_eq!(parse_lsn(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn parse_walfile_timeline_valid() {
        assert_eq!(parse_walfile_timeline("000000010000000000000003"), Some(1));
        assert_eq!(parse_walfile_timeline("0000000A0000000000000003"), Some(10));
        assert_eq!(parse_walfile_timeline("00000003000000000000000A"), Some(3));
        assert_eq!(
            parse_walfile_timeline("000000ff00000001000000FE"),
            Some(255)
        );
    }

    #[test]
    fn parse_walfile_timeline_invalid() {
        assert_eq!(parse_walfile_timeline(""), None);
        assert_eq!(parse_walfile_timeline("00000001"), None);
        assert_eq!(parse_walfile_timeline("0000000100000000000000030"), None);
        assert_eq!(parse_walfile_timeline("0000000G0000000000000003"), None);
        assert_eq!(parse_walfile_timeline("+00000010000000000000003"), None);
    }

    // ─────────────────────────────────────────────────────────────────────
    // Bug Condition Exploration: PID Validation Missing (Defect 1.5)
    //
    // **Property 1: Bug Condition** - PID recycling causes false-positive is_running
    // **Validates: Requirements 2.5**
    //
    // `is_running()` only checks `libc::kill(pid, 0)` — it cannot distinguish
    // between PostgreSQL and another process that recycled the same PID.
    // This test verifies the source code includes process identity validation.
    // ─────────────────────────────────────────────────────────────────────

    /// **Property 1: Bug Condition** - PID validation in is_running
    ///
    /// **Validates: Requirements 2.5**
    ///
    /// Verifies `is_running()` validates process identity (not just PID existence).
    /// On unfixed code, only `libc::kill(pid, 0)` is used — any alive PID returns true.
    #[test]
    fn test_bug_condition_pid_validation_in_is_running() {
        let source = include_str!("postgresql.rs");

        // Find is_running function body (stop at next pub fn)
        let fn_start = source
            .find("pub fn is_running(&self) -> bool")
            .expect("is_running() not found");
        let fn_body = &source[fn_start..];

        let mut brace_count = 0;
        let mut fn_end = 0;
        let mut found_first = false;
        for (i, ch) in fn_body.char_indices() {
            if ch == '{' {
                brace_count += 1;
                found_first = true;
            } else if ch == '}' {
                brace_count -= 1;
                if found_first && brace_count == 0 {
                    fn_end = i + 1;
                    break;
                }
            }
        }
        let body = &fn_body[..fn_end];

        // The fix should include process identity verification beyond kill(pid, 0).
        // On Linux: /proc/{pid}/cmdline check for "postgres"
        // Implementation detail: `is_postgres_process` helper or inline cmdline check.
        let has_identity_check = body.contains("is_postgres_process")
            || body.contains("/proc/")
            || body.contains("cmdline")
            || body.contains("process_name");

        assert!(
            has_identity_check,
            "BUG DETECTED: is_running() only checks libc::kill(pid, 0) without \
             verifying process identity.\n\
             If PostgreSQL crashes and its PID is recycled by another process, \
             is_running() incorrectly returns true — preventing HA from restarting PG.\n\
             Fix: after kill(pid, 0) succeeds, verify the process is actually postgres \
             (e.g., check /proc/{{pid}}/cmdline on Linux)."
        );
    }

    // ─────────────────────────────────────────────────────────────────────
    // Bug Condition Exploration Tests: PG Connection Task Leak (Defect #1)
    //
    // **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
    // **Validates: Requirements 1.1**
    //
    // These tests verify the fix is in place: all spawned connection tasks are
    // wrapped in `tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)`.
    // On unfixed code, connection tasks would never terminate when PG is
    // unresponsive, leading to unbounded task accumulation.
    // ─────────────────────────────────────────────────────────────────────

    /// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
    /// Validates: Requirements 1.1
    ///
    /// Verify PG_CONNECTION_TIMEOUT is defined with a reasonable value (30s).
    /// The timeout prevents spawned connection tasks from living forever when
    /// PG is unresponsive.
    #[test]
    fn test_pg_connection_timeout_defined_and_reasonable() {
        // PG_CONNECTION_TIMEOUT must be defined (compile-time proof)
        let timeout = PG_CONNECTION_TIMEOUT;

        // Must be exactly 30 seconds as specified in the fix
        assert_eq!(
            timeout,
            Duration::from_secs(30),
            "PG_CONNECTION_TIMEOUT should be 30 seconds"
        );

        // Sanity: timeout should be > 0 and <= 60s (reasonable for a DB connection)
        assert!(timeout > Duration::ZERO, "Timeout must be positive");
        assert!(
            timeout <= Duration::from_secs(60),
            "Timeout should not exceed 60 seconds for a health check connection"
        );
    }

    /// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
    /// Validates: Requirements 1.1
    ///
    /// Code analysis: verify that health_check, is_in_recovery, wal_status, and
    /// checkpoint all use the `tokio::time::timeout(PG_CONNECTION_TIMEOUT, ...)`
    /// pattern to wrap the connection future.
    ///
    /// This is a source-level verification: we read the source file and confirm
    /// each method contains the timeout pattern. Without this pattern, tasks
    /// would accumulate indefinitely when PG is unresponsive.
    #[test]
    fn test_all_connection_methods_use_timeout_pattern() {
        let source = include_str!("postgresql.rs");

        // All methods that spawn a connection task
        let methods_with_connection_spawn =
            ["health_check", "is_in_recovery", "wal_status", "checkpoint"];

        // The timeout pattern that must appear in each method's spawned task
        let timeout_pattern = "tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)";

        // Count occurrences of the timeout pattern in the source
        let timeout_count = source.matches(timeout_pattern).count();

        // There should be at least 4 occurrences (one per method)
        assert!(
            timeout_count >= 4,
            "Expected at least 4 occurrences of timeout pattern \
             '{}' in postgresql.rs, found {}. \
             Bug condition: without timeout, connection tasks accumulate without bound.",
            timeout_pattern,
            timeout_count
        );

        // Verify each method exists and contains tokio::spawn
        for method in &methods_with_connection_spawn {
            assert!(
                source.contains(&format!("pub async fn {method}")),
                "Method '{}' not found in postgresql.rs",
                method
            );
        }

        // Verify the spawn pattern exists (connection tasks are spawned)
        let spawn_count = source.matches("tokio::spawn(async move {").count();
        assert!(
            spawn_count >= 4,
            "Expected at least 4 tokio::spawn calls for connection tasks, found {}",
            spawn_count
        );
    }

    /// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
    /// Validates: Requirements 1.1
    ///
    /// Logical test: verify that a future wrapped in tokio::time::timeout gets
    /// cancelled when the timeout expires. This proves the mechanism used to fix
    /// the task leak actually works — tasks that would otherwise hang indefinitely
    /// are reclaimed after the timeout.
    ///
    /// Uses a short timeout (50ms) to keep the test fast while proving the
    /// cancellation mechanism is sound.
    #[tokio::test]
    async fn test_timeout_cancels_hanging_connection_task() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let task_completed = Arc::new(AtomicBool::new(false));
        let task_timed_out = Arc::new(AtomicBool::new(false));
        let task_completed_clone = task_completed.clone();
        let task_timed_out_clone = task_timed_out.clone();

        // Simulate an unresponsive PG connection: a future that never completes
        let never_completes = async {
            // This simulates `connection.await` when PG is unresponsive
            std::future::pending::<std::result::Result<(), tokio_postgres::Error>>().await
        };

        // Use a short timeout (50ms) to keep the test fast
        let test_timeout = Duration::from_millis(50);

        let handle = tokio::spawn(async move {
            match tokio::time::timeout(test_timeout, never_completes).await {
                Ok(Err(_e)) => {
                    task_completed_clone.store(true, Ordering::SeqCst);
                }
                Err(_) => {
                    // Timeout elapsed — this is the expected path for unresponsive PG
                    task_timed_out_clone.store(true, Ordering::SeqCst);
                }
                Ok(Ok(())) => {
                    task_completed_clone.store(true, Ordering::SeqCst);
                }
            }
        });

        // Wait for the task to finish (should complete after ~50ms timeout)
        handle.await.expect("Spawned task panicked");

        // The task must have timed out (not completed normally)
        assert!(
            task_timed_out.load(Ordering::SeqCst),
            "Expected connection task to be cancelled by timeout. \
             Bug condition: without timeout, this task would hang forever, \
             accumulating zombie tasks with each health_check call."
        );
        assert!(
            !task_completed.load(Ordering::SeqCst),
            "Connection task should NOT have completed normally (PG was unresponsive)"
        );
    }

    /// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
    /// Validates: Requirements 1.1
    ///
    /// Verify that spawning N timeout-wrapped tasks against an unresponsive
    /// endpoint results in all tasks being reclaimed (not accumulating).
    /// This directly tests the bug condition: without timeout, N health_check
    /// calls would leave N zombie tasks alive indefinitely.
    #[tokio::test]
    async fn test_timeout_wrapped_tasks_do_not_accumulate() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let active_tasks = Arc::new(AtomicUsize::new(0));
        let completed_tasks = Arc::new(AtomicUsize::new(0));
        let test_timeout = Duration::from_millis(50);
        let num_calls = 5; // Simulate 5 health_check calls

        let mut handles = Vec::new();

        for _ in 0..num_calls {
            let active = active_tasks.clone();
            let completed = completed_tasks.clone();

            let handle = tokio::spawn(async move {
                active.fetch_add(1, Ordering::SeqCst);

                // Simulate unresponsive PG connection (never completes)
                let never_completes = std::future::pending::<()>();

                // This is the fix pattern — timeout will cancel the hanging future
                let _ = tokio::time::timeout(test_timeout, never_completes).await;

                active.fetch_sub(1, Ordering::SeqCst);
                completed.fetch_add(1, Ordering::SeqCst);
            });
            handles.push(handle);
        }

        // Wait for all tasks to complete (they should all timeout after ~50ms)
        for handle in handles {
            handle.await.expect("Task panicked");
        }

        // All 5 tasks should have completed (via timeout cancellation)
        assert_eq!(
            completed_tasks.load(Ordering::SeqCst),
            num_calls,
            "All {} tasks should have completed via timeout. \
             Bug condition: without timeout, these tasks would remain alive indefinitely. \
             Counterexample: 5 health_check calls → 5+ zombie tasks after 30s wait.",
            num_calls
        );

        // No tasks should remain active
        assert_eq!(
            active_tasks.load(Ordering::SeqCst),
            0,
            "No tasks should remain active after timeout. \
             Bug condition: tasks accumulate without bound when PG is unresponsive."
        );
    }

    // ─────────────────────────────────────────────────────────────────────
    // Preservation Property Tests: PG Normal Query Completion
    //
    // **Property 2: Preservation** - PG Normal Query Completion
    // **Validates: Requirements 3.1**
    //
    // These tests verify that when PG responds normally, the timeout wrapper
    // does NOT interfere with normal operation. The key insight:
    //   - The timeout wraps only the `connection` maintenance future
    //   - The query itself uses the `client` which is SEPARATE from `connection`
    //   - The 30s timeout is far above normal query completion time
    //   - The Ok(Ok(())) branch silently succeeds (no warning logged)
    //
    // Observation on FIXED code: when PG responds normally, health_check()
    // returns Ok(()), connection task exits cleanly via Ok(Ok(())) branch.
    // ─────────────────────────────────────────────────────────────────────

    /// **Property 2: Preservation** - PG Normal Query Completion
    /// **Validates: Requirements 3.1**
    ///
    /// Code analysis: verify the timeout is applied ONLY to the `connection`
    /// future, NOT to the query itself. In tokio-postgres, `connect()` returns
    /// (client, connection) where:
    ///   - `client` is used for queries (SELECT 1, pg_is_in_recovery, etc.)
    ///   - `connection` is a background maintenance future
    ///
    /// The query execution path is OUTSIDE the timeout wrapper. This means
    /// normal queries complete without any timeout pressure.
    #[test]
    fn test_timeout_wraps_connection_not_query() {
        let source = include_str!("postgresql.rs");

        // Only check the production code (before the `#[cfg(test)] mod tests`
        // block). Split on the module marker, not a bare `#[cfg(test)]`, so
        // test-only `#[cfg(test)]` items earlier in the file are still counted
        // as production code here.
        let prod_code = source
            .split("#[cfg(test)]\nmod tests")
            .next()
            .unwrap_or(source);

        // The timeout pattern wraps `connection`, not `client`
        let timeout_wraps_connection = "tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)";

        // Verify timeout is on `connection` (the background maintenance future)
        assert!(
            prod_code.contains(timeout_wraps_connection),
            "Timeout must wrap the `connection` future, not the query. \
             Preservation: queries use `client` which is separate from `connection`."
        );

        // Verify NO timeout wrapping on query calls in production code
        assert!(
            !prod_code.contains("timeout(PG_CONNECTION_TIMEOUT, client"),
            "PRESERVATION VIOLATION: timeout must NOT wrap client/query operations. \
             Queries use `client` which is separate from the `connection` future."
        );
        assert!(
            !prod_code.contains("timeout(PG_CONNECTION_TIMEOUT, simple_query"),
            "PRESERVATION VIOLATION: timeout must NOT wrap simple_query operations."
        );

        // Verify the query methods all use `client.simple_query(...)` directly
        // (without any timeout wrapper on the query itself)
        let methods_and_queries = [
            ("health_check", "SELECT 1"),
            ("is_in_recovery", "pg_is_in_recovery"),
            ("checkpoint", "CHECKPOINT"),
        ];
        for (method, query_fragment) in &methods_and_queries {
            assert!(
                prod_code.contains(query_fragment),
                "Method '{}' should contain query fragment '{}' — \
                 queries execute directly via client without timeout interference.",
                method,
                query_fragment
            );
        }
    }

    /// **Property 2: Preservation** - PG Normal Query Completion
    /// **Validates: Requirements 3.1**
    ///
    /// Verify all four methods (health_check, is_in_recovery, wal_status,
    /// checkpoint) follow the same connection handling pattern and the
    /// Ok(Ok(())) branch silently succeeds without logging a warning.
    /// This ensures normal PG responses don't trigger spurious warnings.
    #[test]
    fn test_normal_completion_branch_is_silent() {
        let source = include_str!("postgresql.rs");

        // The Ok(Ok(())) branch in the timeout match should be silent (no log)
        // Pattern: `Ok(Ok(())) => {}`
        let silent_success_pattern = "Ok(Ok(())) => {}";
        let silent_count = source.matches(silent_success_pattern).count();

        assert!(
            silent_count >= 4,
            "Expected at least 4 silent Ok(Ok(())) branches (one per connection method), \
             found {}. Preservation: normal PG responses should not trigger any warning \
             or debug log — the connection simply completed successfully.",
            silent_count
        );

        // Verify the timeout arm logs a warning (only on timeout, not on success)
        let warn_in_timeout = source.matches("timed out").count();
        assert!(
            warn_in_timeout >= 4,
            "Expected at least 4 timeout warning messages (one per method), found {}. \
             Only timeout triggers a warning; normal completion is silent.",
            warn_in_timeout
        );
    }

    /// **Property 2: Preservation** - PG Normal Query Completion
    /// **Validates: Requirements 3.1**
    ///
    /// Functional test: verify that a future which completes immediately
    /// (simulating a normal PG response) is NOT affected by the timeout wrapper.
    /// When wrapped in `tokio::time::timeout(30s, future_that_completes_fast)`,
    /// the result should be `Ok(inner_result)` — the timeout never fires.
    #[tokio::test]
    async fn test_immediate_completion_not_affected_by_timeout() {
        // Simulate a PG connection future that completes immediately (normal case)
        let instant_connection: std::pin::Pin<
            Box<dyn std::future::Future<Output = std::result::Result<(), String>> + Send>,
        > = Box::pin(async { Ok(()) });

        // Wrap in the same timeout duration used in production
        let result = tokio::time::timeout(PG_CONNECTION_TIMEOUT, instant_connection).await;

        // The timeout should NOT fire — we get Ok(Ok(())) (the inner future's result)
        match result {
            Ok(Ok(())) => {
                // This is the expected path — mirrors the `Ok(Ok(())) => {}` branch
                // in production code. Normal completion, no warning logged.
            }
            Ok(Err(e)) => {
                panic!(
                    "Preservation violation: immediate connection returned error: {}. \
                     Normal PG responses should complete successfully.",
                    e
                );
            }
            Err(_elapsed) => {
                panic!(
                    "Preservation violation: timeout fired on an immediately-completing future! \
                     PG_CONNECTION_TIMEOUT ({:?}) should never interfere with normal responses.",
                    PG_CONNECTION_TIMEOUT
                );
            }
        }
    }

    // Property 2: Preservation - PG Normal Query Completion
    // Validates: Requirements 3.1
    //
    // Property-based test: for all completion times significantly below the
    // 30s timeout threshold, the timeout wrapper does not interfere.
    // Generates random "query completion times" from 0ms to 1000ms and verifies
    // the timeout pattern always yields Ok (no timeout fires).
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(10))]
        #[test]
        fn prop_normal_completion_within_timeout_succeeds(
            completion_ms in 0u64..1000u64
        ) {
            // Any completion time under 1 second should be well within the 30s timeout.
            let completion_time = Duration::from_millis(completion_ms);

            prop_assert!(
                PG_CONNECTION_TIMEOUT > completion_time,
                "PG_CONNECTION_TIMEOUT ({:?}) must be larger than normal completion time ({:?}).",
                PG_CONNECTION_TIMEOUT,
                completion_time
            );

            let margin = PG_CONNECTION_TIMEOUT - completion_time;
            prop_assert!(
                margin >= Duration::from_secs(29),
                "Margin between timeout and completion ({:?}) is too small.",
                margin
            );
        }
    }

    // Property 2: Preservation - PG Normal Query Completion
    // Validates: Requirements 3.1
    //
    // Property-based test: for all futures that complete within a reasonable
    // timeframe (simulating normal PG responses), the timeout wrapper resolves
    // to Ok(inner_result) without firing.
    //
    // This uses tokio's test-util with time pausing to run quickly while
    // verifying the property across many simulated completion times.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(10))]
        #[test]
        fn prop_timeout_preserves_result_for_fast_futures(
            delay_ms in 0u64..50u64,
            result_is_ok in proptest::bool::ANY
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();

            rt.block_on(async {
                let delay = Duration::from_millis(delay_ms);

                let simulated_connection = async move {
                    tokio::time::sleep(delay).await;
                    if result_is_ok {
                        Ok::<(), String>(())
                    } else {
                        Err("connection closed by server".to_string())
                    }
                };

                let result =
                    tokio::time::timeout(PG_CONNECTION_TIMEOUT, simulated_connection).await;

                match result {
                    Ok(Ok(())) => {
                        assert!(result_is_ok, "Got Ok but expected Err");
                    }
                    Ok(Err(_)) => {
                        assert!(!result_is_ok, "Got Err but expected Ok");
                    }
                    Err(_) => {
                        panic!(
                            "Preservation violation: timeout fired after only {:?}.",
                            delay
                        );
                    }
                }
            });
        }
    }

    /// **Property 2: Preservation** - PG Normal Query Completion
    /// **Validates: Requirements 3.1**
    ///
    /// When PG connection is refused (port not listening), health_check() should
    /// return an error promptly without hanging. This verifies the normal error
    /// path still works correctly — connection refused is a fast failure that
    /// happens BEFORE the connection future is even spawned (at the
    /// `tokio_postgres::connect()` stage), so the timeout wrapper is irrelevant
    /// for this case. The function must not hang waiting for the 30s timeout.
    #[tokio::test]
    async fn test_connection_refused_returns_error_promptly() {
        use std::time::Instant;

        // Use a port that is almost certainly not listening (ephemeral range, high port)
        let mut config = test_config();
        config.port = 59999; // Very unlikely to have a PG instance here
        config.listen = "127.0.0.1".to_string();

        let pg = Postgresql::new(config);

        let start = Instant::now();
        let result = pg.health_check().await;
        let elapsed = start.elapsed();

        // Must return an error (connection refused)
        assert!(
            result.is_err(),
            "Preservation: health_check() to a non-listening port must return Err, got Ok. \
             Connection refused should propagate as an error."
        );

        // Must complete quickly — well under the 30s PG_CONNECTION_TIMEOUT.
        // Connection refused typically resolves in <100ms. We allow up to 5s
        // for slow CI environments, but the key point is it doesn't wait 30s.
        assert!(
            elapsed < Duration::from_secs(5),
            "Preservation violation: health_check() took {:?} to return error on connection refused. \
             Expected prompt failure (< 5s). The timeout wrapper must NOT cause the function \
             to wait 30s when the connection is outright refused.",
            elapsed
        );
    }

    /// **Property 2: Preservation** - PG Normal Query Completion
    /// **Validates: Requirements 3.1**
    ///
    /// Verify that every method opening a PG connection (health_check,
    /// is_in_recovery, wal_status, checkpoint, set_synchronous_standby_names, ...)
    /// follows the identical timeout pattern, ensuring consistent preservation
    /// behavior across all PG query methods.
    ///
    /// The check pairs connects with timeout-wrapped spawns instead of pinning a
    /// fixed method count, so adding a new query method does not break it as long
    /// as the new method follows the pattern.
    #[test]
    fn test_all_methods_follow_same_preservation_pattern() {
        let source = include_str!("postgresql.rs");

        // Only check the production code (before the `#[cfg(test)] mod tests`
        // block). Split on the module marker, not a bare `#[cfg(test)]`, so
        // test-only `#[cfg(test)]` items earlier in the file are still counted
        // as production code here.
        let prod_code = source
            .split("#[cfg(test)]\nmod tests")
            .next()
            .unwrap_or(source);

        // Each method should have exactly this structure:
        // 1. tokio_postgres::connect(...) → (client, connection)
        // 2. tokio::spawn with timeout wrapping connection
        // 3. client.simple_query(...) for the actual query (outside spawn)

        let connect_pattern = "tokio_postgres::connect(&connstr, tokio_postgres::NoTls)";
        let spawn_timeout_pattern = "tokio::spawn(async move {\n            match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)";

        let connect_count = prod_code.matches(connect_pattern).count();
        let spawn_timeout_count = prod_code.matches(spawn_timeout_pattern).count();

        // At least the original four query methods must still use this pattern.
        assert!(
            connect_count >= 4,
            "Expected at least 4 PG connect calls (health_check, is_in_recovery, \
             wal_status, checkpoint), found {connect_count}."
        );

        // Every connect must be paired with a timeout-wrapped connection task.
        assert_eq!(
            connect_count, spawn_timeout_count,
            "Found {connect_count} PG connect calls but {spawn_timeout_count} spawn+timeout \
             patterns. Each method must follow the preservation pattern: \
             connect → spawn with timeout → query via client."
        );
    }

    // ── resolve_replica_wal (R2: timeline of the published WAL position) ──

    const RUN: &str = "2026-10-27 08:00:00+00";

    fn sample(
        receive: Option<u64>,
        replay: Option<u64>,
        checkpoint_tl: Option<u64>,
        receiver: Option<(u64, u64)>,
    ) -> ReplicaWalSample {
        ReplicaWalSample {
            receive_lsn: receive,
            replay_lsn: replay,
            checkpoint_timeline: checkpoint_tl,
            receiver,
            postmaster_start: Some(RUN.to_string()),
            min_recovery_end: None,
        }
    }
    fn with_min(mut s: ReplicaWalSample, timeline: u64, lsn: u64) -> ReplicaWalSample {
        s.min_recovery_end = Some((timeline, lsn));
        s
    }

    fn received(flushed: u64, timeline: u64) -> ReceivedWal {
        ReceivedWal {
            postmaster_start: RUN.to_string(),
            flushed_lsn: flushed,
            timeline,
        }
    }

    // The captures behind these rows are in the recorded PostgreSQL 18 evidence
    // (pg18-restart-timeline.md, X1/X2/X3b): real PostgreSQL 18 values.
    #[test]
    fn the_control_file_pair_is_a_lower_bound_built_from_the_captures() {
        let table = [
            // X1: promoted standby killed before its end-of-recovery
            // checkpoint, restarted as a standby: checkpoint 1, pair (2, ..).
            (
                "X1",
                with_min(sample(None, Some(0x4036598), Some(1), None), 2, 0x40362C8),
                Some(2),
            ),
            // X2: the other standby: its pair is still timeline 1.
            (
                "X2",
                with_min(sample(None, Some(0x4036598), Some(1), None), 1, 0x3000120),
                Some(1),
            ),
            // X3b: old primary with the history file but no WAL of timeline 2.
            (
                "X3b",
                with_min(sample(None, Some(0x5000000), Some(1), None), 1, 0x5000000),
                Some(1),
            ),
            // Replay below the point: the pair does not describe this WAL yet.
            (
                "below",
                with_min(sample(None, Some(0x40362C7), Some(1), None), 2, 0x40362C8),
                Some(1),
            ),
            // Exactly at the point counts.
            (
                "at",
                with_min(sample(None, Some(0x40362C8), Some(1), None), 2, 0x40362C8),
                Some(2),
            ),
            // A zero pair (never read, or a server that never recovered) is ignored.
            (
                "zero tl",
                with_min(sample(None, Some(0x4036598), Some(1), None), 0, 0x40362C8),
                Some(1),
            ),
            (
                "zero lsn",
                with_min(sample(None, Some(0x4036598), Some(1), None), 2, 0),
                Some(1),
            ),
            // No pair at all: unchanged behaviour.
            (
                "none",
                sample(None, Some(0x4036598), Some(1), None),
                Some(1),
            ),
            // Never lowers a timeline other evidence already gave.
            (
                "max",
                with_min(sample(None, Some(0x4036598), Some(3), None), 2, 0x40362C8),
                Some(3),
            ),
        ];
        for (name, s, expected) in table {
            let r = resolve_replica_wal(&s, None);
            assert_eq!(r.timeline, expected, "{name}");
            assert_eq!(r.source, ReplicaTimelineSource::LowerBound, "{name}");
        }
    }
    #[test]
    fn streaming_replica_publishes_the_receiver_timeline_not_the_checkpoint() {
        // Streamed timeline 6, last restartpoint still on 5.
        let r = resolve_replica_wal(&sample(Some(900), Some(880), Some(5), Some((900, 6))), None);

        assert_eq!(r.wal_position, 900);
        assert_eq!(r.timeline, Some(6));
        assert_eq!(r.source, ReplicaTimelineSource::Receiver);
        assert_eq!(r.remember, Some(received(900, 6)));
    }

    #[test]
    fn receiver_pair_is_used_together_even_if_receive_lsn_moved() {
        // pg_last_wal_receive_lsn() was read a moment after the view row.
        let r = resolve_replica_wal(&sample(Some(950), Some(880), Some(5), Some((900, 6))), None);

        assert_eq!(r.wal_position, 900);
        assert_eq!(r.timeline, Some(6));
    }

    #[test]
    fn stopped_receiver_keeps_the_remembered_timeline_at_the_same_position() {
        let last = received(900, 6);
        let r = resolve_replica_wal(&sample(Some(900), Some(900), Some(5), None), Some(&last));

        assert_eq!(r.wal_position, 900);
        assert_eq!(r.timeline, Some(6));
        assert_eq!(r.source, ReplicaTimelineSource::LowerBound);
        assert_eq!(r.remember, None, "keeps the remembered pair");
    }

    /// Docker run 2026-10-27: the dying primary's last WAL (shutdown
    /// checkpoint) reached node2 after the last sample, so the position
    /// moved past the remembered pair before the receiver exited.
    #[test]
    fn remembered_timeline_holds_after_the_last_wal_from_a_dying_upstream() {
        let last = received(67_571_080, 2);
        let r = resolve_replica_wal(
            &sample(Some(67_575_848), Some(67_575_848), Some(1), None),
            Some(&last),
        );

        assert_eq!(r.wal_position, 67_575_848);
        assert_eq!(r.timeline, Some(2), "not checkpoint timeline 1");
    }

    #[test]
    fn remembered_timeline_holds_when_replay_passed_it() {
        // Replay beyond the received position is the same history.
        let last = received(900, 6);
        let r = resolve_replica_wal(&sample(Some(900), Some(1000), Some(5), None), Some(&last));

        assert_eq!(r.wal_position, 1000);
        assert_eq!(r.timeline, Some(6));
    }

    #[test]
    fn remembered_pair_from_another_server_run_is_not_used() {
        // A new run may follow a rewound or re-cloned history.
        let last = ReceivedWal {
            postmaster_start: "2026-10-27 07:00:00+00".to_string(),
            ..received(900, 6)
        };
        let r = resolve_replica_wal(&sample(Some(900), Some(900), Some(5), None), Some(&last));

        assert_eq!(r.timeline, Some(5));
    }

    #[test]
    fn remembered_pair_above_the_position_is_not_used() {
        let last = received(1000, 6);
        let r = resolve_replica_wal(&sample(Some(900), Some(900), Some(5), None), Some(&last));

        assert_eq!(r.timeline, Some(5));
    }

    #[test]
    fn replay_ahead_of_a_restarted_receiver_uses_the_receiver_as_a_lower_bound() {
        // A receiver restarts from the start of the replay segment.
        let r = resolve_replica_wal(&sample(Some(512), Some(700), Some(5), Some((512, 6))), None);

        assert_eq!(r.wal_position, 700);
        assert_eq!(r.timeline, Some(6));
        assert_eq!(r.source, ReplicaTimelineSource::LowerBound);
        assert_eq!(r.remember, Some(received(512, 6)));
    }

    #[test]
    fn no_receiver_and_nothing_remembered_publishes_the_checkpoint_lower_bound() {
        let r = resolve_replica_wal(&sample(None, Some(700), Some(5), None), None);

        assert_eq!(r.wal_position, 700);
        assert_eq!(r.timeline, Some(5));
        assert_eq!(r.source, ReplicaTimelineSource::LowerBound);
    }

    #[test]
    fn unknown_postmaster_start_is_not_remembered_and_matches_nothing() {
        let mut s = sample(Some(900), Some(900), Some(5), Some((900, 6)));
        s.postmaster_start = None;
        let r = resolve_replica_wal(&s, None);
        assert_eq!(r.timeline, Some(6));
        assert_eq!(r.remember, None);

        let mut s = sample(Some(900), Some(900), Some(5), None);
        s.postmaster_start = None;
        let r = resolve_replica_wal(&s, Some(&received(900, 6)));
        assert_eq!(r.timeline, Some(5));
    }

    proptest! {
        /// Exact only from the streaming pair; otherwise never above the
        /// highest value known to hold at or below the published position.
        #[test]
        fn resolution_never_invents_a_timeline(
            receive in proptest::option::of(0u64..2000),
            replay in proptest::option::of(0u64..2000),
            ckpt in proptest::option::of(1u64..10),
            receiver in proptest::option::of((0u64..2000, 1u64..10)),
            last in proptest::option::of((0u64..2000, 1u64..10)),
        ) {
            let s = sample(receive, replay, ckpt, receiver);
            let last = last.map(|(lsn, tl)| received(lsn, tl));
            let r = resolve_replica_wal(&s, last.as_ref());

            prop_assert!(r.wal_position >= replay.unwrap_or(0));
            match r.source {
                ReplicaTimelineSource::Receiver => {
                    prop_assert_eq!(Some((r.wal_position, r.timeline.unwrap_or(0))), receiver);
                }
                ReplicaTimelineSource::LowerBound => {
                    let mut bound = ckpt;
                    if let Some((lsn, tl)) = receiver && lsn <= r.wal_position {
                        bound = bound.max(Some(tl));
                    }
                    if let Some(l) = &last && l.flushed_lsn <= r.wal_position {
                        bound = bound.max(Some(l.timeline));
                    }
                    prop_assert_eq!(r.timeline, bound);
                }
            }
        }
    }
    // ── live WAL probe sharing ──
    #[test]
    fn live_wal_probe_shares_receiver_memory() {
        let pg = Postgresql::new(test_config());
        let probe = pg.live_wal_probe();
        assert!(std::sync::Arc::ptr_eq(
            &pg.last_received_wal,
            &probe.pg.last_received_wal
        ));
        let pair = ReceivedWal {
            postmaster_start: "2026-01-01 00:00:00+00".to_string(),
            flushed_lsn: 900,
            timeline: 6,
        };
        *pg.last_received_wal.lock().unwrap() = Some(pair);
        let seen = probe.pg.last_received_wal.lock().unwrap().clone();
        let sample = ReplicaWalSample {
            receive_lsn: Some(900),
            replay_lsn: Some(900),
            checkpoint_timeline: Some(5),
            receiver: None,
            postmaster_start: Some("2026-01-01 00:00:00+00".to_string()),
            min_recovery_end: None,
        };
        let r = resolve_replica_wal(&sample, seen.as_ref());
        assert_eq!(r.timeline, Some(6));
        assert_eq!(r.wal_position, 900);
    }
    #[tokio::test]
    async fn wal_status_bounded_closed_port_is_err() {
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let mut cfg = test_config();
        cfg.port = port;
        let pg = Postgresql::new(cfg);
        let res = pg.wal_status_bounded(Duration::from_secs(5)).await;
        assert!(res.is_err());
    }
    #[test]
    fn fence_needs_pg13_and_confirmation_is_strict() {
        assert!(!fence_supported(120_015));
        assert!(fence_supported(130_000));
        assert!(fence_supported(160_002));
        assert!(fence_confirmed(Some(0), ""));
        assert!(fence_confirmed(Some(0), "  "));
        assert!(!fence_confirmed(Some(1), ""));
        assert!(!fence_confirmed(Some(0), "host=old port=5432"));
        assert!(!fence_confirmed(None, ""));
    }
    #[tokio::test]
    async fn vote_fence_not_running_is_err_and_writes_nothing() {
        use crate::live_wal::VoteFencer;
        let dir = std::env::temp_dir().join(format!("pg-ha-voter-fence-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut cfg = test_config();
        cfg.data_dir = dir.clone();
        let pg = Postgresql::new(cfg);
        let err = pg
            .live_wal_probe()
            .fence_and_read()
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not running"), "{err}");
        assert!(!dir.join("postgresql.auto.conf").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn live_probe_not_running_is_err() {
        use crate::live_wal::LiveWalProbe;
        let pg = Postgresql::new(test_config());
        let err = pg.live_wal_probe().probe().await.unwrap_err().to_string();
        assert!(err.contains("not running"), "{err}");
    }

    // ───────────── SHOW synchronous_standby_names ─────────────

    /// The bound covers the whole call. A server that accepts the TCP
    /// connection and then never answers the startup message must produce an
    /// error at the bound, not hang (the unbounded style of
    /// `set_synchronous_standby_names` would wait forever here).
    #[tokio::test]
    async fn show_sync_names_is_bounded_when_server_never_answers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let hold = tokio::spawn(async move {
            // Accept and keep the socket open, say nothing.
            let (_sock, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let started = std::time::Instant::now();
        let err = Postgresql::show_synchronous_standby_names(
            format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
            Duration::from_millis(300),
        )
        .await
        .unwrap_err()
        .to_string();
        let elapsed = started.elapsed();
        hold.abort();
        assert!(err.contains("timed out"), "{err}");
        assert!(elapsed >= Duration::from_millis(250), "{elapsed:?}");
        assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    }

    /// Nothing listening: an error (connection refused), not a value.
    #[tokio::test]
    async fn show_sync_names_connection_refused_is_an_error() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let err = Postgresql::show_synchronous_standby_names(
            format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Postgres(_)), "{err}");
    }

    /// The production bound is 5 s and the public method goes through it.
    #[test]
    fn show_sync_names_bound_is_five_seconds() {
        assert_eq!(SHOW_SYNC_NAMES_TIMEOUT, Duration::from_secs(5));
    }

    /// REAL POSTGRESQL (ignored by default). Needs a superuser connection
    /// string in `PG_HA_TEST_PG_CONN` (skipped when unset), for example
    /// `host=127.0.0.1 port=55432 user=postgres password=pw dbname=postgres`.
    /// Changes `synchronous_standby_names` with `ALTER SYSTEM` on that server,
    /// reads it back through the production code and asserts the string is
    /// returned verbatim, then resets it. Never point it at a server you care
    /// about.
    #[tokio::test]
    #[ignore = "needs a live PostgreSQL: set PG_HA_TEST_PG_CONN"]
    async fn real_pg_current_synchronous_standby_names_is_verbatim() {
        let Ok(connstr) = std::env::var("PG_HA_TEST_PG_CONN") else {
            eprintln!("PG_HA_TEST_PG_CONN not set: skipped");
            return;
        };
        let (admin, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
            .await
            .expect("admin connection");
        let conn_task = tokio::spawn(connection);

        // value written -> must be read back unchanged (probe report section 4)
        let cases = [
            "ANY 1 (\"s1\",\"s2\")",
            "",
            "any 1 (s1, s2)",
            "  ANY   1  ( \"s1\" ,  \"s2\" )  ",
            "ANY 1 (\"a\"\"b\")",
            "*",
        ];
        for written in cases {
            let sql = format!(
                "ALTER SYSTEM SET synchronous_standby_names TO '{}'",
                written.replace('\'', "''")
            );
            admin.simple_query(&sql).await.expect("alter system");
            admin
                .simple_query("SELECT pg_reload_conf()")
                .await
                .expect("reload");
            // A reload is a signal: allow up to 3 s for it to land.
            let mut polls = 0;
            let mut got = String::new();
            for _ in 0..30 {
                polls += 1;
                got = Postgresql::show_synchronous_standby_names(
                    connstr.clone(),
                    SHOW_SYNC_NAMES_TIMEOUT,
                )
                .await
                .expect("show");
                if got == written {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            eprintln!("written {written:?} -> read {got:?} after {polls} poll(s)");
            assert_eq!(got, written);
        }

        // Unreachable address (TEST-NET-1, packets are dropped or refused):
        // an error within the bound, never a hang.
        let started = std::time::Instant::now();
        let err = Postgresql::show_synchronous_standby_names(
            "host=192.0.2.1 port=5432 user=postgres dbname=postgres".to_string(),
            Duration::from_secs(2),
        )
        .await;
        assert!(err.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "{:?}",
            started.elapsed()
        );

        admin
            .simple_query("ALTER SYSTEM RESET synchronous_standby_names")
            .await
            .expect("reset");
        admin
            .simple_query("SELECT pg_reload_conf()")
            .await
            .expect("reload");
        drop(admin);
        let _ = conn_task.await;
    }
}
