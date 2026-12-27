//! PostgreSQL lifecycle management
//!
//! Manages the local PostgreSQL instance via pg_ctl, initdb, pg_basebackup,
//! pg_rewind, and tokio-postgres for health checks and queries.

use crate::cluster::MemberRole;
use crate::config::PostgresqlConfig;
use crate::error::{Error, Result};
use crate::pg_conn::{PG_CALL_TIMEOUT, PgClient, connect_pg};
use crate::standby_config::libpq_quote;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::process::Command;
use tracing::{debug, error, info, warn};

/// How long a stop request may go unanswered: the postmaster neither exits nor
/// writes `stopping` to `postmaster.pid`. Same bound as `PG_CALL_TIMEOUT` (a
/// postmaster that does not answer), below the default `loop_wait`.
pub(crate) const STOP_ACK_TIMEOUT: Duration = Duration::from_secs(5);
/// After the postmaster answered, how long the stop may take (`pg_ctl -w`
/// default). A large database can legitimately need this long to checkpoint.
const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(60);
/// `immediate` kills the children after at most 5 s (`SIGKILL_CHILDREN_AFTER_SECS`
/// in PostgreSQL), so it never needs the full wait.
const STOP_IMMEDIATE_WAIT_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Time bounds of one stop.
#[derive(Debug, Clone, Copy)]
struct StopLimits {
    /// Until the postmaster must have answered (exited or written `stopping`).
    ack: Duration,
    /// From the answer until the postmaster must be gone.
    wait: Duration,
}

impl StopLimits {
    fn for_mode(mode: &str) -> Self {
        Self {
            ack: STOP_ACK_TIMEOUT,
            wait: if mode == "immediate" {
                STOP_IMMEDIATE_WAIT_TIMEOUT
            } else {
                STOP_WAIT_TIMEOUT
            },
        }
    }
}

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

/// Connection options added to the source connection string of `pg_rewind`
/// and `pg_basebackup`, unless the string already sets them: a connect
/// bound, and TCP keepalives so a peer that vanished mid-transfer ends the
/// connection in about a minute (30 s idle + 3 probes 10 s apart).
const TOOL_CONNECTION_OPTIONS: [(&str, &str); 5] = [
    ("connect_timeout", "10"),
    ("keepalives", "1"),
    ("keepalives_idle", "30"),
    ("keepalives_interval", "10"),
    ("keepalives_count", "3"),
];

/// `connstr` plus the `TOOL_CONNECTION_OPTIONS` it does not set itself.
/// Handles both libpq forms: `key=value` lists and `postgresql://` URIs.
/// Options the user wrote are kept as they are.
pub(crate) fn with_tool_connection_options(connstr: &str) -> String {
    let trimmed = connstr.trim();
    let is_uri = trimmed.starts_with("postgresql://") || trimmed.starts_with("postgres://");
    if is_uri {
        let query = trimmed.split_once('?').map(|(_, q)| q).unwrap_or("");
        let set: Vec<&str> = query
            .split('&')
            .filter_map(|kv| kv.split('=').next())
            .collect();
        let mut out = trimmed.to_string();
        let mut sep = if trimmed.contains('?') { '&' } else { '?' };
        if trimmed.ends_with('?') || trimmed.ends_with('&') {
            sep = '\0';
        }
        for (k, v) in TOOL_CONNECTION_OPTIONS {
            if !set.contains(&k) {
                if sep != '\0' {
                    out.push(sep);
                }
                out.push_str(&format!("{k}={v}"));
                sep = '&';
            }
        }
        return out;
    }
    let mut set: Vec<&str> = Vec::new();
    let mut rest = trimmed;
    while !rest.is_empty() {
        let key_len = rest
            .find(|c: char| c == '=' || c.is_whitespace())
            .unwrap_or(rest.len());
        let (key, after_key) = rest.split_at(key_len);
        let Some(after_eq) = after_key.trim_start().strip_prefix('=') else {
            rest = after_key.trim_start();
            continue;
        };
        set.push(key);
        let value = after_eq.trim_start();
        rest = value[libpq_value_len(value)..].trim_start();
    }
    let mut out = trimmed.to_string();
    for (k, v) in TOOL_CONNECTION_OPTIONS {
        if !set.contains(&k) {
            out.push_str(&format!(" {k}={v}"));
        }
    }
    out
}

/// `(pid, arguments)` of every process. Linux reads `/proc`; elsewhere
/// `ps` is used and arguments are split at whitespace.
fn process_command_lines() -> Vec<(i32, Vec<String>)> {
    #[cfg(target_os = "linux")]
    {
        let Ok(entries) = std::fs::read_dir("/proc") else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter_map(|e| {
                let pid = e.file_name().to_str()?.parse::<i32>().ok()?;
                let raw = std::fs::read(e.path().join("cmdline")).ok()?;
                let args = raw
                    .split(|b| *b == 0)
                    .filter(|a| !a.is_empty())
                    .map(|a| String::from_utf8_lossy(a).into_owned())
                    .collect();
                Some((pid, args))
            })
            .collect()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let Ok(out) = std::process::Command::new("ps")
            .args(["-axww", "-o", "pid=,command="])
            .stdin(std::process::Stdio::null())
            .output()
        else {
            return Vec::new();
        };
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|line| {
                let mut parts = line.split_whitespace();
                let pid = parts.next()?.parse::<i32>().ok()?;
                Some((pid, parts.map(str::to_string).collect()))
            })
            .collect()
    }
}

/// True when the command line is a postmaster for `data_dir`: some argument
/// is the `postgres` (or `postmaster`) program, possibly behind an
/// interpreter, and a `-D <dir>` or `-D<dir>` names the data directory.
pub(crate) fn cmdline_is_postmaster_for(args: &[&str], data_dir: &Path) -> bool {
    let same_dir = |a: &str| {
        let a = Path::new(a);
        a == data_dir
            || matches!(
                (std::fs::canonicalize(a), std::fs::canonicalize(data_dir)),
                (Ok(x), Ok(y)) if x == y
            )
    };
    let is_server = |a: &&str| {
        matches!(
            Path::new(a).file_name().and_then(|n| n.to_str()),
            Some("postgres" | "postmaster")
        )
    };
    if !args.iter().any(is_server) {
        return false;
    }
    args.iter().enumerate().any(|(i, a)| {
        if *a == "-D" {
            args.get(i + 1).is_some_and(|d| same_dir(d))
        } else {
            a.strip_prefix("-D")
                .is_some_and(|d| !d.is_empty() && same_dir(d))
        }
    })
}

/// The connection string the tool really gets (with the added options) and
/// its redacted copy for the log.
pub(crate) fn tool_source(connstr: &str) -> (String, String) {
    let full = with_tool_connection_options(connstr);
    let logged = redact_connstr(&full);
    (full, logged)
}
/// How a tool run ended when it was not stopped by the watchdog.
enum ToolResult {
    Done,
    /// Non-zero exit; the tail of stderr.
    Failed(String),
}

/// Last part of a tool's stderr that is kept for the error message.
const TOOL_STDERR_TAIL: usize = 8192;
/// How long output still in the pipe is read after the tool exited.
const TOOL_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

/// Run a long child tool (`pg_rewind`, `pg_basebackup`) to completion.
///
/// The tool runs in its own process group (`pg_basebackup` forks a WAL
/// receiver that writes into the new data directory). The whole group is
/// killed when this future is dropped. There is no total time limit, because a healthy copy of a large database takes as long as it
/// takes. Instead a watchdog kills the child when it writes nothing to
/// stdout or stderr for `stall` (both tools are started with
/// `--progress`, which prints about once a second while data moves). On a
/// stall the group is killed and waited for before this returns, and a group
/// member that outlives the tool's own exit is killed too, so nothing writes
/// to PGDATA afterwards.
async fn run_tool(mut command: Command, name: &str, stall: Duration) -> Result<ToolResult> {
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let (mut child, mut group) = crate::child_process::spawn_in_group(&mut command)?;
    let mut out = child.stdout.take().expect("stdout is piped");
    let mut err = child.stderr.take().expect("stderr is piped");
    let mut tail: Vec<u8> = Vec::new();
    let mut keep = |chunk: &[u8]| {
        tail.extend_from_slice(chunk);
        if tail.len() > TOOL_STDERR_TAIL {
            tail.drain(..tail.len() - TOOL_STDERR_TAIL);
        }
    };
    let mut obuf = [0u8; 4096];
    let mut ebuf = [0u8; 4096];
    let (mut out_open, mut err_open) = (true, true);
    let mut deadline = tokio::time::Instant::now() + stall;
    let status = loop {
        tokio::select! {
            status = child.wait() => break status?,
            n = out.read(&mut obuf), if out_open => match n {
                Ok(0) | Err(_) => out_open = false,
                Ok(_) => deadline = tokio::time::Instant::now() + stall,
            },
            n = err.read(&mut ebuf), if err_open => match n {
                Ok(0) | Err(_) => err_open = false,
                Ok(n) => {
                    keep(&ebuf[..n]);
                    deadline = tokio::time::Instant::now() + stall;
                }
            },
            _ = tokio::time::sleep_until(deadline) => {
                warn!(tool = name, ?stall, "No output from the tool; killing it");
                group.kill_and_wait().await;
                let _ = child.wait().await;
                return Err(Error::Postgres(format!(
                    "{name} made no progress for {}s and was killed",
                    stall.as_secs()
                )));
            }
        }
    };
    // A helper the tool left behind (a failed pg_basebackup's WAL receiver)
    // must not keep writing; this also closes the pipes it holds.
    group.kill_and_wait().await;
    // Output written just before the exit is still in the pipes.
    let _ = tokio::time::timeout(TOOL_DRAIN_TIMEOUT, async {
        while err_open {
            match err.read(&mut ebuf).await {
                Ok(0) | Err(_) => err_open = false,
                Ok(n) => keep(&ebuf[..n]),
            }
        }
    })
    .await;
    if status.success() {
        Ok(ToolResult::Done)
    } else {
        Ok(ToolResult::Failed(
            String::from_utf8_lossy(&tail).into_owned(),
        ))
    }
}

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

/// `Database cluster state` from `pg_controldata` output.
fn parse_controldata_state(stdout: &str) -> Option<String> {
    stdout.lines().find_map(|l| {
        l.strip_prefix("Database cluster state")
            .and_then(|rest| rest.strip_prefix(':'))
            .map(|v| v.trim().to_owned())
    })
}

/// The answer of the primary's timeline query: `<timeline as 8 hex digits>
/// <history file as hex>` (no history file: nothing after the space).
/// Timeline 1 has no history file; any other timeline must have one whose
/// last line names a lower parent.
fn parse_source_timeline_history(
    answer: &str,
) -> std::result::Result<(u64, Vec<crate::timeline_files::HistoryLine>), String> {
    let answer = answer.trim();
    let (tli, hex) = answer.split_once(' ').unwrap_or((answer, ""));
    let timeline = (tli.len() == 8)
        .then(|| u64::from_str_radix(tli, 16).ok())
        .flatten()
        .filter(|t| *t > 0)
        .ok_or_else(|| format!("unexpected answer about the primary's timeline: '{answer}'"))?;
    if timeline == 1 {
        return Ok((1, Vec::new()));
    }
    if hex.is_empty() {
        return Err(format!(
            "the primary has no history file for timeline {timeline}"
        ));
    }
    let bytes = (hex.len() % 2 == 0)
        .then(|| {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
                .collect::<Option<Vec<u8>>>()
        })
        .flatten()
        .ok_or("the primary's history file is not valid hex")?;
    let text = String::from_utf8(bytes).map_err(|_| "the primary's history file is not text")?;
    let lines = crate::timeline_files::parse_history(&text)
        .map_err(|e| format!("the primary's history file of timeline {timeline}: {e}"))?;
    match lines.last() {
        Some(last) if last.parent < timeline => Ok((timeline, lines)),
        _ => Err(format!(
            "the primary's history file of timeline {timeline} does not end below it"
        )),
    }
}

/// The shared-memory parameters PostgreSQL refuses to start a standby with
/// when they are lower than on the primary, in the order they are reported.
pub const STANDBY_MIN_PARAMETERS: [&str; 5] = [
    "max_connections",
    "max_prepared_transactions",
    "max_locks_per_transaction",
    "max_wal_senders",
    "max_worker_processes",
];
/// Start attempts inside one [`Postgresql::start`] call. PostgreSQL reports
/// one parameter per refusal, so five names need at most six attempts.
const MAX_START_ATTEMPTS: usize = 6;
/// Largest part of `pg_log.log` read after a failed start.
const START_LOG_TAIL_MAX: u64 = 64 * 1024;
/// A standby parameter that is started with a value other than the configured
/// one because PostgreSQL requires a higher one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ParameterOverride {
    pub name: String,
    /// Value in `postgresql.conf` / `postgresql.auto.conf`.
    pub configured: u64,
    /// Value the standby was started with (`running` in JSON).
    #[serde(rename = "running")]
    pub used: u64,
}
/// One refusal read from the PostgreSQL log: `name` is `local` here but the
/// primary ran with `required`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct InsufficientParameter {
    pub name: String,
    pub local: u64,
    pub required: u64,
}
/// Map a `pg_controldata` label to the parameter name it describes.
fn controldata_parameter(label: &str) -> Option<&'static str> {
    match label.trim() {
        "max_connections setting" => Some("max_connections"),
        "max_prepared_xacts setting" => Some("max_prepared_transactions"),
        "max_locks_per_xact setting" => Some("max_locks_per_transaction"),
        "max_wal_senders setting" => Some("max_wal_senders"),
        "max_worker_processes setting" => Some("max_worker_processes"),
        _ => None,
    }
}
/// The values PostgreSQL requires of a standby, from `pg_controldata` output.
pub fn parse_controldata_required_parameters(
    stdout: &str,
) -> std::collections::HashMap<&'static str, u64> {
    let mut out = std::collections::HashMap::new();
    for line in stdout.lines() {
        let Some((label, value)) = line.split_once(':') else {
            continue;
        };
        if let (Some(name), Ok(v)) = (controldata_parameter(label), value.trim().parse::<u64>()) {
            out.insert(name, v);
        }
    }
    out
}
/// True when `pg_controldata` no longer requires more than the configured
/// value for any override, so a restart now starts the standby with the
/// configured values. A parameter missing from `required` counts as not
/// replayed yet.
pub fn overrides_replayed(
    overrides: &[ParameterOverride],
    required: &std::collections::HashMap<&'static str, u64>,
) -> bool {
    overrides.iter().all(|o| {
        required
            .get(o.name.as_str())
            .is_some_and(|r| *r <= o.configured)
    })
}
/// Refusals in a piece of PostgreSQL log: lines such as
/// `DETAIL:  max_connections = 100 is a lower setting than on the primary
/// server, where its value was 120.` of a `recovery aborted because of
/// insufficient parameter settings` FATAL. Only the five known names count.
pub fn parse_insufficient_parameters(log_tail: &str) -> Vec<InsufficientParameter> {
    const MIDDLE: &str = " is a lower setting than on the primary server, where its value was ";
    if !log_tail.contains("insufficient parameter settings") {
        return Vec::new();
    }
    let mut out = Vec::new();
    for line in log_tail.lines() {
        let Some((left, right)) = line.split_once(MIDDLE) else {
            continue;
        };
        let Some((_, detail)) = left.rsplit_once("DETAIL:") else {
            continue;
        };
        let Some((name, local)) = detail.split_once('=') else {
            continue;
        };
        let name = name.trim();
        let digits: String = right.chars().take_while(char::is_ascii_digit).collect();
        let (Some(known), Ok(local), Ok(required)) = (
            STANDBY_MIN_PARAMETERS.iter().find(|n| **n == name),
            local.trim().parse::<u64>(),
            digits.parse::<u64>(),
        ) else {
            continue;
        };
        out.push(InsufficientParameter {
            name: (*known).to_string(),
            local,
            required,
        });
    }
    out
}
/// The overrides for a standby start: for each of the five parameters whose
/// required value is higher than both the configured value and the value
/// already passed, the required value. `already_passed` entries that are
/// not raised again are kept. Unknown names and equal or lower requirements
/// are ignored. Sorted in [`STANDBY_MIN_PARAMETERS`] order.
pub fn merge_overrides(
    configured: &std::collections::HashMap<&str, u64>,
    required: &std::collections::HashMap<&str, u64>,
    already_passed: &[ParameterOverride],
) -> Vec<ParameterOverride> {
    let mut out = Vec::new();
    for name in STANDBY_MIN_PARAMETERS {
        let passed = already_passed.iter().find(|o| o.name == name);
        let (Some(&conf), req) = (configured.get(name), required.get(name)) else {
            if let Some(p) = passed {
                out.push(p.clone());
            }
            continue;
        };
        let used = passed.map_or(conf, |p| p.used.max(conf));
        let used = req.map_or(used, |r| used.max(*r));
        if used > conf {
            out.push(ParameterOverride {
                name: name.to_string(),
                configured: conf,
                used,
            });
        }
    }
    out
}
/// The `&'static str` key of a known parameter name.
fn name_key(name: &str) -> &'static str {
    STANDBY_MIN_PARAMETERS
        .iter()
        .find(|n| **n == name)
        .copied()
        .unwrap_or("")
}
/// The part of the log file written after `offset`, at most
/// [`START_LOG_TAIL_MAX`] bytes. A file shorter than `offset` is read from
/// the start. Unreadable gives an empty string.
fn read_log_tail(path: &std::path::Path, offset: u64) -> String {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut f) = std::fs::File::open(path) else {
        return String::new();
    };
    let len = f.metadata().map_or(0, |m| m.len());
    let start = if len < offset { 0 } else { offset };
    let start = start.max(len.saturating_sub(START_LOG_TAIL_MAX));
    if f.seek(SeekFrom::Start(start)).is_err() {
        return String::new();
    }
    let mut buf = Vec::new();
    let _ = f.take(START_LOG_TAIL_MAX).read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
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
    /// Replay progress between samples (see [`replay_stuck`]). Shared with
    /// [`Postgresql::live_wal_probe`] handles like `last_received_wal`.
    replay_tracker: std::sync::Arc<std::sync::Mutex<ReplayTracker>>,
    /// Postmaster run (see `postmaster_run_key`) for which a restartpoint was
    /// already tried (see [`Postgresql::spawn_restartpoint_once`]).
    restartpoint_tried: std::sync::Arc<std::sync::Mutex<Option<String>>>,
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
    /// Test-only: replaces [`STOP_ACK_TIMEOUT`] so tests need not wait 5 s.
    #[cfg(test)]
    stop_ack_override: Option<Duration>,
    /// Test-only: replaces the post-answer wait of a stop (60 s / 15 s).
    #[cfg(test)]
    stop_wait_override: Option<Duration>,
    /// The last [`Postgresql::stop`] ended because the postmaster did not
    /// acknowledge the request (no `stopping`, no exit within the bound). A
    /// failed `pg_ctl` or a stop that was answered and then ran too long do
    /// not set it. Cleared at the start of every stop.
    last_stop_unacknowledged: bool,
    /// Parameters the running standby was started with at a value above its
    /// configured one. Replaced at every start.
    started_overrides: Vec<ParameterOverride>,
    /// The last start ended with PostgreSQL refusing a parameter that no
    /// retry could raise. Taken by the HA loop.
    insufficient_blocked: Option<InsufficientParameter>,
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

/// Bound of the background restartpoint request (connect and statement).
const RESTARTPOINT_TIMEOUT: Duration = Duration::from_secs(10);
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
    /// `pg_is_wal_replay_paused()`. Only used in the log message: a paused
    /// replay does not excuse a node.
    pub(crate) replay_paused: Option<bool>,
    /// `recovery_min_apply_delay` in milliseconds (0 when unset).
    pub(crate) apply_delay_ms: Option<u64>,
}

/// Shortest time replay may stay still behind received WAL before the node
/// is called stuck. The HA engine raises it to `3 x ttl`.
pub(crate) const DEFAULT_REPLAY_STUCK_AFTER: Duration = Duration::from_secs(60);

/// What `wal_status` remembers between samples to decide whether replay is
/// stuck (see [`replay_stuck`]).
#[derive(Debug, Clone)]
pub(crate) struct ReplayTracker {
    /// `pg_postmaster_start_time()` of the run the fields below belong to.
    postmaster_start: Option<String>,
    /// Replay LSN at the last sample.
    replay_lsn: u64,
    /// Monotonic time since which the replay LSN has not changed while
    /// received WAL was ahead of it.
    since: std::time::Instant,
    /// Once set it stays until the replay LSN changes, the postmaster
    /// restarts, the node leaves recovery or the apply delay is non-zero.
    latched: bool,
    /// How long replay may stay still.
    bound: Duration,
}

impl ReplayTracker {
    pub(crate) fn new() -> Self {
        Self {
            postmaster_start: None,
            replay_lsn: 0,
            since: std::time::Instant::now(),
            latched: false,
            bound: DEFAULT_REPLAY_STUCK_AFTER,
        }
    }

    fn reset(&mut self, now: std::time::Instant) {
        self.postmaster_start = None;
        self.replay_lsn = 0;
        self.since = now;
        self.latched = false;
    }
}

/// A standby is stuck when WAL it has received (or is receiving) is ahead of
/// its replay position and the replay position has not moved for `bound`.
///
/// Such a node must not publish a position, win an election or vote: if it
/// were promoted, recovery would end where replay stopped and commits the old
/// primary acknowledged beyond that point would be lost. Whether the
/// receiver is present does not matter (a receiver restarting at a bad record
/// is the same defect), and replay paused does not excuse the node. A
/// non-zero `recovery_min_apply_delay` does: replay is late on purpose and
/// promotion skips the delay. An idle standby (`receive == replay`) is never
/// stuck. The result latches until replay moves.
pub(crate) fn replay_stuck(
    sample: &ReplicaWalSample,
    tracker: &mut ReplayTracker,
    now: std::time::Instant,
    bound: Duration,
) -> bool {
    tracker.bound = bound;
    let replay = sample.replay_lsn.unwrap_or(0);
    let ahead = received_lsn(sample) > replay;
    let delayed = sample.apply_delay_ms.unwrap_or(0) > 0;
    let same_run =
        tracker.postmaster_start.is_some() && tracker.postmaster_start == sample.postmaster_start;
    if !ahead || delayed || !same_run || tracker.replay_lsn != replay {
        tracker.reset(now);
        tracker
            .postmaster_start
            .clone_from(&sample.postmaster_start);
        tracker.replay_lsn = replay;
        return false;
    }
    if !tracker.latched && now.saturating_duration_since(tracker.since) >= bound {
        tracker.latched = true;
    }
    tracker.latched
}

/// Highest WAL position this standby has received.
fn received_lsn(sample: &ReplicaWalSample) -> u64 {
    sample
        .receive_lsn
        .unwrap_or(0)
        .max(sample.receiver.map_or(0, |(flushed, _)| flushed))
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

/// Is a restarted standby's published WAL position self-contradicting?
///
/// After a restart a standby has no receiver memory, so
/// [`resolve_replica_wal`] can only publish a lower-bound timeline (the
/// checkpoint timeline), while the replay may already be past the point where
/// the newer timelines began. `latest_timeline`/`latest_begin` are the latest
/// timeline recorded in the DCS and the LSN where it began; every older
/// timeline ended at or before that LSN, so a position beyond it cannot belong
/// to a timeline below `latest_timeline`. The vote does not count such an
/// answer (it cannot tell this node from a diverged former primary).
///
/// True means a restartpoint is worth trying: a restartpoint rewrites
/// `pg_control` from the WAL already replayed, so the next sample reports the
/// real timeline. It never raises a timeline the WAL does not have.
pub(crate) fn self_contradicting_replica_wal(
    in_recovery: bool,
    timeline: Option<u64>,
    wal_position: u64,
    latest_timeline: u64,
    latest_begin: u64,
) -> bool {
    in_recovery
        && latest_begin > 0
        && timeline.is_some_and(|t| t < latest_timeline)
        && wal_position > latest_begin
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
            replay_tracker: std::sync::Arc::new(std::sync::Mutex::new(ReplayTracker::new())),
            restartpoint_tried: std::sync::Arc::new(std::sync::Mutex::new(None)),
            #[cfg(test)]
            fake_running: false,
            #[cfg(test)]
            stop_ack_override: None,
            #[cfg(test)]
            stop_wait_override: None,
            last_stop_unacknowledged: false,
            started_overrides: Vec::new(),
            insufficient_blocked: None,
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

    /// Test-only seam: shorten the stop acknowledgement bound.
    #[cfg(test)]
    pub(crate) fn set_stop_ack_timeout(&mut self, ack: Duration) {
        self.stop_ack_override = Some(ack);
    }
    /// Test-only seam: shorten the wait after the postmaster answered.
    #[cfg(test)]
    pub(crate) fn set_stop_wait_timeout(&mut self, wait: Duration) {
        self.stop_wait_override = Some(wait);
    }
    /// Test-only: the wait phase of a stop with the real bounds for `mode`.
    #[cfg(test)]
    pub(crate) async fn wait_for_stop_for_test(&mut self, mode: &str) -> Result<()> {
        self.wait_for_stop(StopLimits::for_mode(mode)).await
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

    /// Pids of the postmaster processes running for this data directory,
    /// found by their command line (`postgres -D <data_dir>`), not through
    /// `postmaster.pid`: a postmaster that is still coming up has not
    /// written its pid file yet. This process is excluded.
    pub fn postmaster_processes(&self) -> Vec<i32> {
        let own = std::process::id() as i32;
        process_command_lines()
            .into_iter()
            .filter(|(pid, args)| {
                *pid != own && {
                    let args: Vec<&str> = args.iter().map(String::as_str).collect();
                    cmdline_is_postmaster_for(&args, &self.config.data_dir)
                }
            })
            .map(|(pid, _)| pid)
            .collect()
    }

    /// Wait up to `bound` for a live `postmaster.pid`. True when it appeared.
    pub async fn wait_for_postmaster_pid_file(&self, bound: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            if self.is_running() {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Immediate shutdown (SIGQUIT) of the postmasters of this data
    /// directory that have no pid file, for up to `bound`. True when none
    /// is left.
    pub async fn quit_postmasters(&self, bound: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            let pids = self.postmaster_processes();
            if pids.is_empty() {
                return true;
            }
            for pid in pids {
                warn!(pid, "Stopping a postmaster that has no pid file (SIGQUIT)");
                // SAFETY: plain kill(2) on a pid found by command line.
                unsafe {
                    libc::kill(pid, libc::SIGQUIT);
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return self.postmaster_processes().is_empty();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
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

    /// Start PostgreSQL using pg_ctl start.
    ///
    /// A standby is started with the higher of its configured value and the
    /// value PostgreSQL requires for `max_connections`,
    /// `max_prepared_transactions`, `max_locks_per_transaction`,
    /// `max_wal_senders` and `max_worker_processes`: first from
    /// `pg_controldata`, then, when PostgreSQL refuses a start because a
    /// replayed `PARAMETER_CHANGE` record needs more, from the refusal in the
    /// log. Nothing is stored: each start works out what it needs, so the
    /// override ends with the first start that no longer needs it.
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
        self.started_overrides.clear();
        self.insufficient_blocked = None;
        let log_file = self.config.data_dir.join("pg_log.log");
        let standby = self.has_standby_signal_file();
        let mut configured = std::collections::HashMap::new();
        let mut overrides: Vec<ParameterOverride> = Vec::new();
        if standby {
            let required = self.controldata_required_parameters().await;
            if !required.is_empty() {
                configured = self.configured_parameters().await;
                overrides = merge_overrides(&configured, &required, &[]);
            }
        }
        let mut attempt = 1;
        loop {
            let log_offset = std::fs::metadata(&log_file).map_or(0, |m| m.len());
            let err = match self.start_once(&overrides).await {
                Ok(()) => {
                    self.started_overrides = overrides;
                    for o in &self.started_overrides {
                        warn!(
                            parameter = %o.name,
                            configured = o.configured,
                            used = o.used,
                            "{}: configured {}, starting with {} because the primary ran with {} and this node has not yet replayed the primary's change. Next step: restart this node after the primary was restarted with the lower value.",
                            o.name, o.configured, o.used, o.used
                        );
                    }
                    return Ok(());
                }
                Err(e) => e,
            };
            if !standby {
                return Err(err);
            }
            let refused = parse_insufficient_parameters(&read_log_tail(&log_file, log_offset));
            if refused.is_empty() {
                return Err(err);
            }
            // The refusal names the value this start used; the configured
            // value of a parameter not seen before is the value it reported.
            let mut required = std::collections::HashMap::new();
            for r in &refused {
                configured.entry(name_key(&r.name)).or_insert(r.local);
                required.insert(name_key(&r.name), r.required);
            }
            let next = merge_overrides(&configured, &required, &overrides);
            if next == overrides || attempt >= MAX_START_ATTEMPTS {
                let r = &refused[0];
                let conf = configured
                    .get(name_key(&r.name))
                    .copied()
                    .unwrap_or(r.local);
                error!(
                    parameter = %r.name,
                    configured = conf,
                    required = r.required,
                    "PostgreSQL refuses to start: {} is {} here but the primary needs {}. Next step: restart this node after the primary was restarted with the lower value and this node has replayed the change, or raise {} here",
                    r.name, conf, r.required, r.name
                );
                self.insufficient_blocked = Some(InsufficientParameter {
                    name: r.name.clone(),
                    local: conf,
                    required: r.required,
                });
                return Err(err);
            }
            overrides = next;
            attempt += 1;
        }
    }
    /// One `pg_ctl start` with `-c name=value` for every override.
    async fn start_once(&mut self, overrides: &[ParameterOverride]) -> Result<()> {
        // Build pg_ctl start command with log file in data directory
        let log_file = self.config.data_dir.join("pg_log.log");
        let log_file_str = log_file.to_string_lossy().to_string();
        let mut cmd = Command::new(self.pg_ctl());
        cmd.args([
            "start",
            "-D",
            self.data_dir_str(),
            "-l",
            &log_file_str,
            "-w",
        ]);
        if !overrides.is_empty() {
            let opts: Vec<String> = overrides
                .iter()
                .map(|o| format!("-c {}={}", o.name, o.used))
                .collect();
            cmd.arg("-o").arg(opts.join(" "));
        }
        // Own process group: when the caller's time bound drops this call,
        // pg_ctl is killed and cannot fork a postmaster afterwards.
        let output = crate::child_process::run_captured(cmd, None).await?;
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
    /// `standby.signal` or `recovery.signal` is present in the data directory.
    fn has_standby_signal_file(&self) -> bool {
        self.config.data_dir.join("standby.signal").exists()
            || self.config.data_dir.join(RECOVERY_SIGNAL).exists()
    }
    /// What PostgreSQL requires of this standby, from `pg_controldata`.
    /// Empty when it cannot be read: the start then goes ahead unchanged.
    async fn controldata_required_parameters(
        &self,
    ) -> std::collections::HashMap<&'static str, u64> {
        match Command::new(self.pg_controldata_bin())
            .args(["-D", self.data_dir_str()])
            .output()
            .await
        {
            Ok(o) if o.status.success() => {
                parse_controldata_required_parameters(&String::from_utf8_lossy(&o.stdout))
            }
            _ => std::collections::HashMap::new(),
        }
    }
    /// The configured value of each of the five parameters, read with
    /// `postgres -C` (works while PostgreSQL is stopped). Names that cannot
    /// be read are left out.
    async fn configured_parameters(&self) -> std::collections::HashMap<&'static str, u64> {
        let mut out = std::collections::HashMap::new();
        for name in STANDBY_MIN_PARAMETERS {
            let Ok(o) = Command::new(self.postgres_bin())
                .args(["-C", name, "-D", self.data_dir_str()])
                .stdin(std::process::Stdio::null())
                .output()
                .await
            else {
                continue;
            };
            if o.status.success()
                && let Ok(v) = String::from_utf8_lossy(&o.stdout).trim().parse::<u64>()
            {
                out.insert(name, v);
            }
        }
        out
    }
    /// Parameters the running standby was started with at a higher value than
    /// configured. Empty while PostgreSQL is not running.
    pub fn parameter_overrides(&self) -> &[ParameterOverride] {
        if self.state == PgState::Running {
            &self.started_overrides
        } else {
            &[]
        }
    }
    /// Whether the standby has replayed the primary's new values for every
    /// parameter it runs with an override: `None` without overrides, `Some(false)`
    /// when `pg_controldata` cannot be read.
    pub async fn overrides_replayed(&self) -> Option<bool> {
        let overrides = self.parameter_overrides();
        if overrides.is_empty() {
            return None;
        }
        let required = self.controldata_required_parameters().await;
        Some(overrides_replayed(overrides, &required))
    }
    /// The refusal that ended the last start, once: PostgreSQL needs a higher
    /// value than any start attempt could give. Not an ordinary start failure.
    pub fn take_insufficient_parameters_blocked(&mut self) -> Option<InsufficientParameter> {
        self.insufficient_blocked.take()
    }
    /// Stop PostgreSQL with the specified mode (smart, fast, immediate).
    ///
    /// Bounded: `pg_ctl stop -W` only sends the signal, then pg-ha watches
    /// `postmaster.pid` itself (see [`StopLimits`]). A postmaster that neither
    /// exits nor reports `stopping` within [`STOP_ACK_TIMEOUT`] (frozen by
    /// SIGSTOP, a hung VM) is reported as an unconfirmed stop, the same error
    /// a pg_ctl timeout gave before. The signal is already delivered by then
    /// and takes effect when the postmaster runs again. A stop that is still
    /// running is never turned into a failure earlier than before: once the
    /// postmaster answered, the wait lasts as long as `pg_ctl -w` did.
    pub async fn stop(&mut self, mode: &str) -> Result<()> {
        let limits = self.stop_limits(mode);
        self.stop_within(mode, limits).await
    }
    /// `stop` whose wait after the postmaster answered is at most `wait`
    /// (never longer than the mode's own bound). The acknowledgement bound is
    /// unchanged, so an unanswered stop is still told apart from a slow one.
    pub(crate) async fn stop_bounded(&mut self, mode: &str, wait: Duration) -> Result<()> {
        let mut limits = self.stop_limits(mode);
        limits.wait = limits.wait.min(wait);
        self.stop_within(mode, limits).await
    }
    fn stop_limits(&self, mode: &str) -> StopLimits {
        #[allow(unused_mut)]
        let mut limits = StopLimits::for_mode(mode);
        #[cfg(test)]
        if let Some(ack) = self.stop_ack_override {
            limits.ack = ack;
        }
        #[cfg(test)]
        if let Some(wait) = self.stop_wait_override {
            limits.wait = wait;
        }
        limits
    }
    async fn stop_within(&mut self, mode: &str, limits: StopLimits) -> Result<()> {
        info!(mode, "Stopping PostgreSQL");
        self.in_recovery = None;
        self.last_stop_unacknowledged = false;
        let mut cmd = Command::new(self.pg_ctl());
        cmd.args(["stop", "-D", self.data_dir_str(), "-m", mode, "-W"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true);
        let mut child = cmd.spawn()?;
        // `pg_ctl stop -W` returns at once. The deadline is on the OS clock
        // (not tokio's), so a paused test clock cannot expire it while the
        // child process really runs.
        let deadline = std::time::Instant::now() + limits.ack;
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                warn!("pg_ctl stop did not return within {:?}", limits.ack);
                let _ = child.kill().await;
                return Err(Error::Postgres(
                    "pg_ctl stop did not return in time".to_string(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        if !status.success() {
            warn!("pg_ctl stop returned non-zero (exit: {:?})", status.code());
            return Err(Error::Postgres("pg_ctl stop failed".to_string()));
        }
        self.wait_for_stop(limits).await?;
        self.state = PgState::Stopped;
        info!("PostgreSQL stopped");
        Ok(())
    }
    /// Wait until the postmaster is gone. Fails when it does not answer the
    /// stop request within `limits.ack` (no exit, no `stopping` status), or
    /// when it answered and then takes longer than `limits.wait`.
    async fn wait_for_stop(&mut self, limits: StopLimits) -> Result<()> {
        let started = tokio::time::Instant::now();
        let mut answered_at: Option<tokio::time::Instant> = None;
        loop {
            if !self.is_running() {
                return Ok(());
            }
            let now = tokio::time::Instant::now();
            if answered_at.is_none() && self.postmaster_status_is_stopping() {
                answered_at = Some(now);
            }
            match answered_at {
                Some(at) if now - at >= limits.wait => {
                    warn!(
                        "PostgreSQL did not finish stopping within {:?}",
                        limits.wait
                    );
                    return Err(Error::Postgres(
                        "pg_ctl stop failed: PostgreSQL did not finish stopping in time"
                            .to_string(),
                    ));
                }
                None if now - started >= limits.ack => {
                    warn!(
                        "postmaster did not acknowledge the stop request within {:?} (frozen?); the stop is not confirmed",
                        limits.ack
                    );
                    self.last_stop_unacknowledged = true;
                    return Err(Error::Postgres(
                        "pg_ctl stop failed: postmaster did not acknowledge the stop request"
                            .to_string(),
                    ));
                }
                _ => {}
            }
            tokio::time::sleep(STOP_POLL_INTERVAL).await;
        }
    }
    /// True when the last stop failed because the postmaster never answered
    /// (frozen): the signal was delivered but nothing says it was acted on.
    /// False for a `pg_ctl` that failed or timed out, and for a postmaster
    /// that answered and then took too long.
    pub(crate) fn last_stop_unacknowledged(&self) -> bool {
        self.last_stop_unacknowledged
    }
    /// `postmaster.pid` line 8 is `stopping` once the postmaster has acted on
    /// a shutdown request (smart, fast and immediate alike).
    fn postmaster_status_is_stopping(&self) -> bool {
        std::fs::read_to_string(self.postmaster_pid_path())
            .map(|c| c.lines().nth(7).is_some_and(|l| l.trim() == "stopping"))
            .unwrap_or(false)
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

        let output = crate::child_process::run_captured(cmd, None).await?;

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

    fn tool_stall_timeout(&self) -> Duration {
        Duration::from_secs(self.config.tool_stall_timeout)
    }
    /// Clone from another node using pg_basebackup
    pub async fn basebackup(&self, source_connstr: &str) -> Result<()> {
        let (source_connstr, logged) = tool_source(source_connstr);
        info!(source = %logged, "Running pg_basebackup");
        let source_connstr = &source_connstr;

        let mut command = Command::new(self.pg_basebackup_bin());
        command.args([
            "-D",
            self.data_dir_str(),
            "-d",
            source_connstr,
            "--checkpoint=fast",
            "--wal-method=stream",
            "--no-password",
            "--progress",
        ]);
        if let Some(pw) = self.superuser_pgpassword() {
            command.env("PGPASSWORD", pw);
        }
        match run_tool(command, "pg_basebackup", self.tool_stall_timeout()).await? {
            ToolResult::Done => {
                info!("pg_basebackup completed successfully");
                Ok(())
            }
            ToolResult::Failed(stderr) => {
                error!(%stderr, "pg_basebackup failed");
                Err(Error::Postgres(format!("pg_basebackup failed: {stderr}")))
            }
        }
    }

    /// Run pg_rewind to resync a diverged former primary
    pub async fn rewind(&self, source_connstr: &str) -> Result<()> {
        let (source_connstr, logged) = tool_source(source_connstr);
        info!(source = %logged, "Running pg_rewind");
        let source_connstr = &source_connstr;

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
        match run_tool(command, "pg_rewind", self.tool_stall_timeout()).await? {
            ToolResult::Done => {
                info!("pg_rewind completed successfully");
                Ok(())
            }
            ToolResult::Failed(stderr) => {
                error!(%stderr, "pg_rewind failed");
                Err(Error::Postgres(format!("pg_rewind failed: {stderr}")))
            }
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
        let stdout = self.controldata_output().await?;
        parse_controldata_state(&stdout).ok_or_else(|| {
            Error::Postgres("Could not find cluster state in pg_controldata output".into())
        })
    }

    /// The whole `pg_controldata` output of this data directory.
    async fn controldata_output(&self) -> Result<String> {
        let output = Command::new(self.pg_controldata_bin())
            .args(["-D", self.data_dir_str()])
            .output()
            .await?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(Error::Postgres(format!("pg_controldata failed: {stderr}")));
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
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
    /// 3. pg_controldata says `in archive recovery`: a standby that was
    ///    stopped in the middle of recovery. Crash recovery in single-user
    ///    mode ends recovery locally and writes an end-of-recovery checkpoint
    ///    on the standby's own timeline. That is safe only when `pg_rewind`
    ///    will see the divergence: the primary is on a newer timeline whose
    ///    history (read from the primary) forked off the standby's timeline at
    ///    a switchpoint below the standby's replayed WAL (pg_control's minimum
    ///    recovery point, or a higher WAL segment timeline). Then the new
    ///    checkpoint lies past the fork, `pg_rewind` rewinds to the last
    ///    common checkpoint and the checkpoint is discarded. On the SAME
    ///    timeline, or when the standby is not past the switchpoint, the
    ///    checkpoint sits where the primary has other WAL, `pg_rewind` sees
    ///    equal histories and does nothing, and the standby could never
    ///    replay past that point. Anything not proven (primary unreachable,
    ///    history missing or unusable, no minimum recovery point) is an
    ///    error, nothing touched: PostgreSQL ends recovery on a standby only
    ///    by promotion, so the caller keeps the data (hold) or re-clones it.
    /// 4. Any other unclean state (`in production`, `in crash recovery`,
    ///    `shutting down`, a former primary): `standby.signal` and
    ///    `recovery.signal` are renamed aside, `postgres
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
    pub async fn ensure_clean_shutdown_for_rewind(&self, source_connstr: &str) -> Result<()> {
        self.ensure_clean_shutdown_with_timeout(SINGLE_USER_RECOVERY_TIMEOUT, source_connstr)
            .await
    }

    async fn ensure_clean_shutdown_with_timeout(
        &self,
        timeout: Duration,
        source_connstr: &str,
    ) -> Result<()> {
        let controldata = match self.controldata_output().await {
            Ok(text) => text,
            Err(e) => {
                warn!(
                    "Could not read the cluster state from pg_controldata ({e}); leaving the clean-shutdown check to pg_rewind"
                );
                return Ok(());
            }
        };
        let Some(state) = parse_controldata_state(&controldata) else {
            warn!(
                "Could not find the cluster state in the pg_controldata output; leaving the clean-shutdown check to pg_rewind"
            );
            return Ok(());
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
        if state.trim() == "in archive recovery" {
            match self
                .fork_before_local_wal(&controldata, source_connstr)
                .await
            {
                Ok(fork) => info!(
                    "Standby in archive recovery is past the point where the primary's timeline forked off ({fork}); pg_rewind sees the divergence, so a local end-of-recovery checkpoint is safe"
                ),
                Err(why) => {
                    return Err(Error::Postgres(format!(
                        "standby in archive recovery cannot be crash-recovered locally (pg_control: '{state}'): single-user recovery would write an end-of-recovery checkpoint that the primary does not have, and it is not proven that the primary's timeline forked off before this standby's WAL ({why})"
                    )));
                }
            }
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

    /// Is the primary's timeline proven to have forked off before the end of
    /// this standby's replayed WAL? Only then does `pg_rewind` see the
    /// divergence that a local end-of-recovery checkpoint creates (it
    /// compares the target's WAL end with the switchpoint of the source's
    /// history). On the same timeline, or when the standby is not past the
    /// switchpoint, that checkpoint sits where the primary has other WAL and
    /// `pg_rewind` reports "no rewind required". Anything not proven is an
    /// `Err` naming what is missing.
    async fn fork_before_local_wal(
        &self,
        controldata: &str,
        source_connstr: &str,
    ) -> std::result::Result<crate::timeline_files::ForkedOff, String> {
        let Some((control_timeline, replay_lsn)) = parse_controldata_replay_bound(controldata)
        else {
            return Err("pg_control has no minimum recovery point".into());
        };
        let dir = self.config.data_dir.clone();
        let local =
            tokio::task::spawn_blocking(move || crate::timeline_files::local_timelines(&dir))
                .await
                .map_err(|e| e.to_string())??;
        // As in `local_fork`: the highest segment timeline is exact when the
        // control file's bound is lower.
        let replay_timeline = control_timeline.max(local.highest_segment);
        let (source_timeline, ancestors) = self.source_timeline_history(source_connstr).await?;
        crate::timeline_files::forked_off(replay_timeline, replay_lsn, source_timeline, &ancestors)
            .ok_or_else(|| {
                format!(
                    "primary on timeline {source_timeline}, this standby replayed timeline {replay_timeline} up to {}",
                    format_lsn(replay_lsn)
                )
            })
    }

    /// The timeline the primary writes on and the content of that
    /// timeline's history file, read with one `psql` call (superuser, like
    /// `pg_rewind` itself). An error when the primary cannot be asked, or its
    /// answer or history is not usable.
    async fn source_timeline_history(
        &self,
        conn_url: &str,
    ) -> std::result::Result<(u64, Vec<crate::timeline_files::HistoryLine>), String> {
        const QUERY: &str = "SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) || ' ' || \
            coalesce(encode(pg_read_binary_file('pg_wal/' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) || '.history', 0, 1048576, true), 'hex'), '')";
        let mut command = Command::new(self.psql_bin());
        command
            .args(["-X", "-tAq", "-w", "-d", conn_url, "-c", QUERY])
            .env("PGCONNECT_TIMEOUT", "5")
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true);
        if let Some(pw) = self.superuser_pgpassword() {
            command.env("PGPASSWORD", pw);
        }
        let output = tokio::time::timeout(SOURCE_PROBE_TIMEOUT, command.output())
            .await
            .map_err(|_| format!("no answer from the primary within {SOURCE_PROBE_TIMEOUT:?}"))?
            .map_err(|e| format!("could not run psql: {e}"))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(format!(
                "reading the primary's timeline failed: {}",
                stderr.lines().next().unwrap_or("").trim()
            ));
        }
        parse_source_timeline_history(&String::from_utf8_lossy(&output.stdout))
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
            .stderr(std::process::Stdio::piped());
        let (mut child, mut group) = crate::child_process::spawn_in_group(&mut command)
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
            group.kill_and_wait().await;
            let _ = child.wait().await;
        } else {
            group.kill_and_wait().await;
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
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

        client
            .simple_query("SELECT 1")
            .await
            .map_err(|e| Error::Postgres(format!("Health check query failed: {e}")))?;

        Ok(())
    }

    /// Check if PostgreSQL is in recovery (i.e., running as replica)
    pub async fn is_in_recovery(&self) -> Result<bool> {
        let connstr = self.connection_string();
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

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
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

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

    /// True while the last replica samples showed replay stuck behind
    /// received WAL (see [`replay_stuck`]). `wal_status` returns an error
    /// while this holds.
    pub fn replay_stuck(&self) -> bool {
        self.replay_tracker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .latched
    }
    /// How long replay may stay still behind received WAL before the node
    /// counts as stuck.
    pub fn set_replay_stuck_after(&self, bound: Duration) {
        self.replay_tracker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .bound = bound;
    }
    /// Get WAL position and timeline information
    pub async fn wal_status(&self) -> Result<WalStatus> {
        let connstr = self.connection_string();
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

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
                (SELECT min_recovery_end_lsn - '0/0' FROM pg_control_recovery()), \
                pg_is_wal_replay_paused(), \
                (SELECT setting::bigint FROM pg_settings \
                    WHERE name = 'recovery_min_apply_delay') \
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
                    // Appended columns: absent in older fixtures.
                    let appended = |i: usize| row.try_get(i).ok().flatten();
                    sample.replay_paused = appended(8).map(|v| v == "t");
                    sample.apply_delay_ms = appended(9).and_then(|v| v.parse().ok());
                }
            }

            let stuck_message = {
                let mut tracker = self
                    .replay_tracker
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let bound = tracker.bound;
                let stuck = replay_stuck(&sample, &mut tracker, std::time::Instant::now(), bound);
                stuck.then(|| {
                    format!(
                        "replay stuck: received WAL up to {} but replay has stayed at {} for at least {} s{}",
                        format_lsn(received_lsn(&sample)),
                        format_lsn(sample.replay_lsn.unwrap_or(0)),
                        bound.as_secs(),
                        if sample.replay_paused == Some(true) {
                            " (replay is paused)"
                        } else {
                            ""
                        }
                    )
                })
            };
            if let Some(message) = stuck_message {
                return Err(Error::Postgres(message));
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
            self.replay_tracker
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .reset(std::time::Instant::now());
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

    /// Identity of the running postmaster: its pid and start time from
    /// `postmaster.pid` (lines 1 and 3). A file read only, no PostgreSQL call.
    fn postmaster_run_key(&self) -> Option<String> {
        let content = std::fs::read_to_string(self.postmaster_pid_path()).ok()?;
        let mut lines = content.lines();
        let pid = lines.next()?.trim();
        let started = lines.nth(1)?.trim();
        (!pid.is_empty() && !started.is_empty()).then(|| format!("{pid}@{started}"))
    }

    /// Reserve the one restartpoint attempt of the current PostgreSQL start.
    /// True for the first call per start; false afterwards (also when the
    /// start cannot be identified). Decided before any I/O, so every outcome
    /// of the attempt, including a failed connection, counts as the attempt.
    fn claim_restartpoint_attempt(&self) -> bool {
        let Some(key) = self.postmaster_run_key() else {
            return false;
        };
        let mut seen = self
            .restartpoint_tried
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if seen.as_deref() == Some(key.as_str()) {
            return false;
        }
        *seen = Some(key);
        true
    }

    /// Run `CHECKPOINT` (a restartpoint while in recovery) in the background,
    /// at most once per PostgreSQL start. Never blocks and never fails the
    /// caller: the attempt is reserved before the task is spawned (later calls
    /// of the same start return at once), the connection and the statement are
    /// bounded, and the outcome is logged once.
    ///
    /// A restartpoint only runs when a checkpoint record was replayed since the
    /// previous one. If none was, PostgreSQL does nothing, `pg_control` stays
    /// as it was and the published timeline stays a lower bound (conservative,
    /// as before).
    ///
    /// Must be called from within a Tokio runtime.
    pub(crate) fn spawn_restartpoint_once(&self) {
        if !self.claim_restartpoint_attempt() {
            return;
        }
        let connstr = self.connection_string();
        tokio::spawn(async move {
            let run = async {
                let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
                    .await
                    .map_err(|e| format!("connection failed: {e}"))?;
                client
                    .simple_query("CHECKPOINT")
                    .await
                    .map_err(|e| format!("CHECKPOINT failed: {e}"))?;
                Ok::<(), String>(())
            };
            match tokio::time::timeout(RESTARTPOINT_TIMEOUT, run).await {
                Ok(Ok(())) => info!(
                    "Ran a restartpoint: this restarted standby reported a timeline older than the latest one although its WAL is past that timeline's start; the next WAL report shows the real timeline if PostgreSQL had a new checkpoint record to restart from"
                ),
                Ok(Err(e)) => warn!("Restartpoint for a restarted standby not done: {e}"),
                Err(_) => warn!(
                    "Restartpoint for a restarted standby did not finish within {}s; PostgreSQL keeps working on it, this node is not waiting",
                    RESTARTPOINT_TIMEOUT.as_secs()
                ),
            }
        });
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

    /// Open a connection to the local PostgreSQL (bounded like the other
    /// calls).
    async fn connect_local(&self) -> Result<PgClient> {
        let connstr = self.connection_string();
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;
        Ok(client)
    }

    /// First column of the first row of a simple query.
    async fn first_value(client: &PgClient, sql: &str) -> Result<Option<String>> {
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
    async fn upstream_fenced(client: &PgClient) -> Result<bool> {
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
        handle.replay_tracker = std::sync::Arc::clone(&self.replay_tracker);
        #[cfg(test)]
        handle.set_fake_running(self.fake_running);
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
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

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
    ///
    /// The whole call (connect and statement) is bounded by `limit`; a
    /// CHECKPOINT that does not finish in time is an error like any other
    /// failure (the caller goes on to the stop, which checkpoints anyway).
    pub async fn checkpoint(&self, limit: Duration) -> Result<()> {
        let connstr = self.connection_string();
        let client = connect_pg(&connstr, limit)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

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
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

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

    /// Put the `/config` `postgresql.parameters` into PostgreSQL: `ALTER
    /// SYSTEM SET` / `RESET` for each entry of `plan` (the settings land in
    /// `postgresql.auto.conf`, which wins over `postgresql.conf`), then one
    /// `pg_reload_conf()`. PostgreSQL checks each name and value itself, so a
    /// value it rejects changes nothing: it is returned as `(name, reason)`
    /// and the rest is still applied. `Err` means PostgreSQL could not be
    /// asked (connection or transport failure); nothing is known to be done
    /// then and the caller tries again.
    pub async fn apply_parameters(
        &self,
        plan: &crate::dynamic_config::PgParamPlan,
    ) -> Result<Vec<(String, String)>> {
        let connstr = self.connection_string();
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;
        let mut rejected = Vec::new();
        let statements = plan
            .set
            .iter()
            .map(|(name, value)| {
                let escaped = value.replace('\'', "''");
                (name, format!("ALTER SYSTEM SET {name} TO '{escaped}'"))
            })
            .chain(
                plan.reset
                    .iter()
                    .map(|name| (name, format!("ALTER SYSTEM RESET {name}"))),
            );
        for (name, sql) in statements {
            match client.simple_query(&sql).await {
                Ok(_) => {}
                Err(crate::pg_conn::PgCallError::Pg(e)) if e.as_db_error().is_some() => {
                    let reason = e.as_db_error().map(|db| db.message().to_owned());
                    rejected.push((name.clone(), reason.unwrap_or_default()));
                }
                Err(e) => {
                    return Err(Error::Postgres(format!(
                        "ALTER SYSTEM for {name} failed: {e}"
                    )));
                }
            }
        }
        Self::first_value(&client, "SELECT pg_reload_conf()::text").await?;
        Ok(rejected)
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
        let client = connect_pg(&connstr, PG_CALL_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Connection failed: {e}")))?;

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

    /// Refuse a deletion of PGDATA while a postmaster for it runs: the pid
    /// file names a live process that is a postgres (a stale pid file, left
    /// by a crash or a reused pid, does not block).
    pub fn check_wipe_allowed(&self) -> Result<()> {
        if self.is_running() {
            return Err(Error::Postgres(
                "refusing to remove the data directory while PostgreSQL is running (postmaster.pid is alive)"
                    .into(),
            ));
        }
        Ok(())
    }
    /// Remove the data directory contents (used when reinitializing). Refuses
    /// while a postmaster runs.
    pub fn remove_data_directory(&self) -> Result<()> {
        self.check_wipe_allowed()?;
        self.remove_data_directory_contents()
    }
    fn remove_data_directory_contents(&self) -> Result<()> {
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
    /// Delete the contents of PGDATA for a reinitialize, a rebuild, a heal of
    /// an interrupted clone or the cleanup of a failed bootstrap. The single
    /// choke point for these deletions:
    ///
    /// 1. refuse while a postmaster runs (nothing is touched);
    /// 2. write the clone-in-progress marker, so a wipe that stops half way is
    ///    itself healed on the next cycle;
    /// 3. remove this node's state files (they describe the data about to
    ///    vanish: a crash in between leaves data without state, never state
    ///    without data); when that fails PGDATA is untouched and the marker
    ///    is removed again;
    /// 4. remove the contents;
    /// 5. remove the marker (PGDATA is empty; a failure here only logs).
    ///
    /// A failed deletion keeps the marker.
    pub fn wipe_data_directory(&self, state_dir: &std::path::Path) -> Result<()> {
        self.check_wipe_allowed()?;
        crate::node_state::mark_clone_in_progress(state_dir).map_err(|e| {
            Error::Postgres(format!(
                "could not record the wipe in the state directory: {e}"
            ))
        })?;
        let untouched = |e: Error| {
            if let Err(re) = crate::node_state::clear_clone_marker(state_dir) {
                warn!("Could not remove the clone marker after a refused wipe: {re}");
            }
            e
        };
        crate::node_state::clear_state_files(state_dir).map_err(|e| {
            untouched(Error::Postgres(format!(
                "could not remove this node's state files: {e}"
            )))
        })?;
        self.check_wipe_allowed().map_err(untouched)?;
        self.remove_data_directory_contents()?;
        if let Err(e) = crate::node_state::clear_clone_marker(state_dir) {
            warn!("PGDATA is empty but the clone marker could not be removed: {e}");
        }
        Ok(())
    }
}
#[cfg(test)]
#[path = "postgresql_tests.rs"]
mod tests;
