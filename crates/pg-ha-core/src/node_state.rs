//! pg-ha's own per-node files, kept in `state_dir` and never in PGDATA.
//!
//! A file PostgreSQL defines (`standby.signal`, `postgresql.auto.conf`, ...)
//! is a database file and stays in PGDATA with PostgreSQL's ownership and
//! permissions, even when pg-ha writes it. Everything pg-ha generates that is
//! not a PostgreSQL file lives here, so it neither disturbs the database nor
//! is disturbed by it (pg_basebackup and pg_rewind copy PGDATA, not this
//! directory):
//!
//! - `pg-ha.rewind_check`: the node may hold WAL beyond a fork point and must
//!   be verified with pg_rewind before it follows a leader.
//! - `pg-ha.rewind_failed`: pg_rewind (or the start after it) failed and the
//!   node stays stopped until the operator acts.
//! - `pg-ha.accept_timeline_loss`: operator override for a forced election.
//! - `pg-ha.generation`: the history generation of the data in PGDATA (see
//!   below).
//! - `pg-ha.clone_in_progress`: PGDATA is being replaced by a pg_basebackup
//!   clone (or is being wiped for one) and is not a usable database until the
//!   marker is gone. It is written before the data is touched and removed
//!   last, after the clone's generation and standby configuration are in
//!   place. A marker found on a node that is not running means the clone or
//!   the wipe was interrupted: the node wipes PGDATA and clones again. It is
//!   deliberately not removed by [`clear_state_files`], which runs before the
//!   data is deleted: a crash in between must not lose it.
//!
//! The generation counts operator-forced elections. A forced election reuses a
//! timeline number, so only a counter can tell the two histories apart. It
//! used to travel inside PGDATA with pg_basebackup; now it is bound to the
//! database instead: the file holds the number and the system identifier of
//! the database it describes, and reads as 0 (with a warning) when the
//! identifier does not match PGDATA. After every clone or rebuild pg-ha writes
//! the clone source's generation itself, read before pg_basebackup started. A
//! pg_rewind does not change it (a node of an older generation is never
//! rewound). Replacing PGDATA by hand with an older backup of the same cluster
//! is not detected: empty the state directory first (see the operations guide).
//!
//! A marker or hold describes a database. When PGDATA holds no database
//! (`global/pg_control` is missing) it is ignored, so a leftover from a wiped
//! node cannot block the clone that replaces it.
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use tracing::warn;

/// Rewind-check marker: this node may hold WAL beyond a fork point and
/// must be verified with pg_rewind before it follows a leader.
pub(crate) const REWIND_CHECK_MARKER: &str = "pg-ha.rewind_check";
/// Rewind hold file: pg_rewind (or the start after it) failed and
/// rebuilding is disabled, so the node stays stopped until the operator acts.
pub(crate) const REWIND_HOLD_FILE: &str = "pg-ha.rewind_failed";
/// Operator override: this node may campaign although it is not on the
/// latest timeline, accepting the loss of the newer history.
pub(crate) const ACCEPT_TIMELINE_LOSS_FILE: &str = "pg-ha.accept_timeline_loss";

/// History generation of the data in PGDATA (see the module comment).
pub(crate) const GENERATION_FILE: &str = "pg-ha.generation";
/// Clone-in-progress marker (see the module comment).
pub(crate) const CLONE_IN_PROGRESS_FILE: &str = "pg-ha.clone_in_progress";
const GENERATION_TMP_FILE: &str = "pg-ha.generation.tmp";
/// Key of the system identifier line in the generation file.
const SYSTEM_IDENTIFIER_KEY: &str = "system_identifier:";

/// Create `state_dir` when missing and check that pg-ha can use it: a
/// directory owned by the user pg-ha runs as, mode 0700, writable (probed
/// with a created, synced and removed file). The error names the path and its
/// owner. Run once at startup, before anything touches PostgreSQL.
pub fn prepare_state_dir(dir: &Path) -> Result<(), String> {
    let me = unsafe { libc::geteuid() };
    std::fs::create_dir_all(dir).map_err(|e| {
        format!(
            "cannot create state_dir {} (pg-ha runs as uid {me}): {e}. Create it owned by that \
             user with mode 0700, or set state_dir to a directory it can create",
            dir.display()
        )
    })?;
    let meta = std::fs::metadata(dir)
        .map_err(|e| format!("cannot read state_dir {}: {e}", dir.display()))?;
    if !meta.is_dir() {
        return Err(format!("state_dir {} is not a directory", dir.display()));
    }
    if meta.uid() != me {
        return Err(format!(
            "state_dir {} is owned by uid {} but pg-ha runs as uid {me}: it must be owned by the \
             pg-ha user (chown it, or set state_dir to another directory)",
            dir.display(),
            meta.uid()
        ));
    }
    if meta.permissions().mode() & 0o777 != 0o700 {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).map_err(|e| {
            format!(
                "cannot set mode 0700 on state_dir {} (owner uid {}): {e}",
                dir.display(),
                meta.uid()
            )
        })?;
    }
    let probe = dir.join(".pg-ha-probe");
    let probed = (|| {
        let mut file = create_private(&probe)?;
        file.write_all(b"probe\n")?;
        file.sync_all()?;
        drop(file);
        std::fs::remove_file(&probe)
    })();
    probed.map_err(|e| {
        format!(
            "state_dir {} (owner uid {}, pg-ha runs as uid {me}) is not writable: {e}",
            dir.display(),
            meta.uid()
        )
    })
}

/// Whether PGDATA holds a database: `global/pg_control` exists as a file.
/// Only a missing file (or missing parent) means "no database"; any other
/// error (for example permission denied) counts as "has a database", so a
/// marker or hold is not ignored because of an I/O problem.
pub(crate) fn has_database(data_dir: &Path) -> bool {
    use std::io::ErrorKind;
    match std::fs::metadata(data_dir.join("global").join("pg_control")) {
        Ok(m) => m.is_file(),
        Err(e) => !matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory),
    }
}

/// System identifier of the database in `data_dir`: the first 8 bytes of
/// `global/pg_control` (`ControlFileData.system_identifier`, native byte
/// order; read with a PostgreSQL 18 `initdb` and compared with
/// `pg_controldata`). `Ok(None)` when there is no `pg_control`; an error when
/// it exists but cannot be read. Cheap enough to call every cycle, unlike
/// running `pg_controldata`.
pub(crate) fn system_identifier(data_dir: &Path) -> Result<Option<u64>, String> {
    use std::io::Read;
    let path = data_dir.join("global").join("pg_control");
    let mut file = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut bytes = [0u8; 8];
    file.read_exact(&mut bytes)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(Some(u64::from_ne_bytes(bytes)))
}

/// A regular file of this name (a directory or symlink does not count).
fn is_file(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
}

/// Create (truncate) `path` with mode 0600.
fn create_private(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
}

fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Write `content` to `state_dir/name` (mode 0600), fsync the file and the
/// directory. Overwrites.
fn write_file(state_dir: &Path, name: &str, content: &str) -> std::io::Result<()> {
    let mut file = create_private(&state_dir.join(name))?;
    file.write_all(content.as_bytes())?;
    file.sync_all()?;
    drop(file);
    fsync_dir(state_dir)
}

/// Remove `state_dir/name`; a missing file is fine.
fn remove_file(state_dir: &Path, name: &str) -> std::io::Result<()> {
    match std::fs::remove_file(state_dir.join(name)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

fn now_utc() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    crate::standby_config::format_utc(now)
}

/// Create `state_dir/pg-ha.rewind_check` (content: reason + UTC time), fsync
/// the file and the directory. Idempotent (overwrites).
pub(crate) fn create_rewind_check_marker(state_dir: &Path, reason: &str) -> std::io::Result<()> {
    write_file(
        state_dir,
        REWIND_CHECK_MARKER,
        &format!("reason: {reason}\ncreated: {}\n", now_utc()),
    )
}

/// Whether the node carries the rewind-check marker: a regular file in
/// `state_dir`, and a database in `data_dir` for it to describe.
pub(crate) fn has_rewind_check_marker(state_dir: &Path, data_dir: &Path) -> bool {
    is_file(&state_dir.join(REWIND_CHECK_MARKER)) && has_database(data_dir)
}

/// Create `state_dir/pg-ha.rewind_failed` (first line `<what> failed:
/// <cause>`, then the UTC time), fsync the file and the directory.
/// Overwrites.
pub(crate) fn write_rewind_hold(state_dir: &Path, what: &str, cause: &str) -> std::io::Result<()> {
    write_file(
        state_dir,
        REWIND_HOLD_FILE,
        &format!("{what} failed: {cause}\ncreated: {}\n", now_utc()),
    )
}

/// (what, cause) recorded in the hold file, if it is readable and has the
/// format `write_rewind_hold` writes.
pub(crate) fn read_rewind_hold(state_dir: &Path) -> Option<(String, String)> {
    let content = std::fs::read_to_string(state_dir.join(REWIND_HOLD_FILE)).ok()?;
    let (what, cause) = content.lines().next()?.split_once(" failed: ")?;
    Some((what.trim().to_string(), cause.trim().to_string()))
}

/// Whether the node is held: the hold file is a regular file in `state_dir`
/// and `data_dir` holds a database. A hold left from a wiped node is ignored.
pub(crate) fn has_rewind_hold(state_dir: &Path, data_dir: &Path) -> bool {
    is_file(&state_dir.join(REWIND_HOLD_FILE)) && has_database(data_dir)
}

/// Remove the rewind-check marker and the hold file of this node (the rewind
/// check is done, or the data they described is gone). A missing file is
/// fine.
pub(crate) fn clear_rewind_markers(state_dir: &Path) -> std::io::Result<()> {
    remove_file(state_dir, REWIND_CHECK_MARKER)?;
    remove_file(state_dir, REWIND_HOLD_FILE)
}

/// Remove every file that describes the database in PGDATA: the markers, the
/// operator override and the generation. Run before PGDATA is deleted or replaced, state
/// files first, so a crash in between leaves data without state (safe), never
/// state without data. Every file is tried; the first error is returned. The
/// clone-in-progress marker is not in the list: it must outlive the data it
/// guards, so it is written before and removed after (see
/// [`mark_clone_in_progress`]).
pub(crate) fn clear_state_files(state_dir: &Path) -> std::io::Result<()> {
    let mut first = None;
    for name in [
        REWIND_CHECK_MARKER,
        REWIND_HOLD_FILE,
        ACCEPT_TIMELINE_LOSS_FILE,
        GENERATION_FILE,
        GENERATION_TMP_FILE,
    ] {
        if let Err(e) = remove_file(state_dir, name) {
            first.get_or_insert(e);
        }
    }
    match first {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Create `state_dir/pg-ha.clone_in_progress` (content: UTC time), fsync the
/// file and the directory. Idempotent (overwrites). Written before PGDATA is
/// wiped or a pg_basebackup starts.
pub(crate) fn mark_clone_in_progress(state_dir: &Path) -> std::io::Result<()> {
    write_file(
        state_dir,
        CLONE_IN_PROGRESS_FILE,
        &format!("created: {}\n", now_utc()),
    )
}
/// Whether the clone-in-progress marker exists as a regular file.
pub(crate) fn clone_in_progress(state_dir: &Path) -> bool {
    is_file(&state_dir.join(CLONE_IN_PROGRESS_FILE))
}
/// Remove the clone-in-progress marker once PGDATA is empty or the clone is
/// complete. A missing file is fine.
pub(crate) fn clear_clone_marker(state_dir: &Path) -> std::io::Result<()> {
    remove_file(state_dir, CLONE_IN_PROGRESS_FILE)
}
/// What the state directory and PGDATA say about an interrupted clone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloneEvidence {
    /// Marker, and PGDATA has no `global/pg_control`: a half copy, certain.
    MarkerWithoutDatabase,
    /// Marker, and PGDATA has a `global/pg_control` (a crash after the copy,
    /// before the marker was removed, or a wipe that stopped half way).
    MarkerWithDatabase,
    /// No marker, no `global/pg_control`, but a `backup_label` file:
    /// pg_basebackup writes `backup_label` first and `pg_control` last, so
    /// this is a copy of an older pg-ha that stopped half way.
    BackupLabelWithoutDatabase,
    /// No marker, no `global/pg_control`, no `backup_label`: not known to be
    /// a clone (hand-damaged or foreign data). Never wiped automatically.
    Ambiguous,
    /// No marker and a database: nothing to heal.
    None,
}
/// Classify PGDATA (see [`CloneEvidence`]). Anything of the name
/// `global/pg_control` (a directory, a symlink) or a `pg_control` that cannot
/// be inspected counts as a database: only a missing file is evidence that
/// there is none.
pub(crate) fn interrupted_clone_evidence(state_dir: &Path, data_dir: &Path) -> CloneEvidence {
    let database = has_database(data_dir)
        || std::fs::symlink_metadata(data_dir.join("global").join("pg_control")).is_ok();
    if clone_in_progress(state_dir) {
        return if database {
            CloneEvidence::MarkerWithDatabase
        } else {
            CloneEvidence::MarkerWithoutDatabase
        };
    }
    if database {
        CloneEvidence::None
    } else if is_file(&data_dir.join("backup_label")) {
        CloneEvidence::BackupLabelWithoutDatabase
    } else {
        CloneEvidence::Ambiguous
    }
}
/// Whether the operator override file exists as a regular file.
pub(crate) fn has_accept_timeline_loss(state_dir: &Path) -> bool {
    is_file(&state_dir.join(ACCEPT_TIMELINE_LOSS_FILE))
}

pub(crate) fn remove_accept_timeline_loss(state_dir: &Path) -> std::io::Result<()> {
    remove_file(state_dir, ACCEPT_TIMELINE_LOSS_FILE)
}

/// The generation file's content: the number, then the identifier of the
/// database it describes.
fn generation_content(generation: u64, system_identifier: u64) -> String {
    format!("{generation}\n{SYSTEM_IDENTIFIER_KEY} {system_identifier}\n")
}

/// Parse a generation file into (generation, system identifier when bound).
fn parse_generation(content: &str) -> Option<(u64, Option<u64>)> {
    let mut lines = content.lines();
    let generation = lines.next()?.trim().parse().ok()?;
    let bound = lines
        .filter_map(|l| l.trim().strip_prefix(SYSTEM_IDENTIFIER_KEY))
        .find_map(|v| v.trim().parse().ok());
    Some((generation, bound))
}

/// Warn about `message` for `state_dir` only when it differs from the last
/// warning for that directory: the generation is read several times a cycle.
fn warn_once(state_dir: &Path, message: String) {
    static LAST: OnceLock<Mutex<HashMap<PathBuf, String>>> = OnceLock::new();
    let mut last = LAST
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if last.get(state_dir) != Some(&message) {
        warn!("{message}");
        last.insert(state_dir.to_path_buf(), message);
    }
}

/// History generation of the database in `data_dir` (see the module
/// comment). 0 when there is no generation file, when PGDATA holds no
/// database, or (with a warning) when the file belongs to another database.
/// A generation file that cannot be read or parsed, or a `pg_control` that
/// cannot be read, is an error: never assumed current.
pub(crate) fn read_generation(state_dir: &Path, data_dir: &Path) -> Result<u64, String> {
    let path = state_dir.join(GENERATION_FILE);
    let content = match std::fs::read_to_string(&path) {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let Some(actual) = system_identifier(data_dir)? else {
        return Ok(0);
    };
    let (generation, bound) =
        parse_generation(&content).ok_or_else(|| format!("{}: not a number", path.display()))?;
    if bound != Some(actual) {
        warn_once(
            state_dir,
            format!(
                "{} describes {} but the database in {} has system identifier {actual}: \
                 reading history generation 0. If this node is behind an operator override, \
                 it is held as stale: reinitialize it",
                path.display(),
                bound.map_or_else(
                    || "no database (no system identifier)".to_string(),
                    |id| format!("system identifier {id}")
                ),
                data_dir.display()
            ),
        );
        return Ok(0);
    }
    Ok(generation)
}

/// Write the generation of the database in `data_dir` durably: temp file,
/// fsync, rename, fsync the directory. Fails when PGDATA holds no database to
/// bind it to.
pub(crate) fn write_generation(
    state_dir: &Path,
    data_dir: &Path,
    generation: u64,
) -> std::io::Result<()> {
    let id = system_identifier(data_dir)
        .map_err(std::io::Error::other)?
        .ok_or_else(|| {
            std::io::Error::other(format!(
                "{} has no global/pg_control: no database to bind the generation to",
                data_dir.display()
            ))
        })?;
    let tmp = state_dir.join(GENERATION_TMP_FILE);
    let result = (|| {
        let mut file = create_private(&tmp)?;
        file.write_all(generation_content(generation, id).as_bytes())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, state_dir.join(GENERATION_FILE))?;
        fsync_dir(state_dir)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// What `adopt_legacy_files` did with one legacy file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Adopted {
    /// Copied into the state directory; the PGDATA copy is gone.
    Copied(String),
    /// The state directory already had the file (and, for the generation, a
    /// number at least as high); the PGDATA copy is gone.
    KeptExisting(String),
    /// Only a leftover temp file; deleted.
    Discarded(String),
}

/// Files older pg-ha versions kept in PGDATA, in the order they are adopted.
const LEGACY_COPIED_FILES: [&str; 3] = [
    REWIND_CHECK_MARKER,
    REWIND_HOLD_FILE,
    ACCEPT_TIMELINE_LOSS_FILE,
];

/// Move the files older pg-ha versions kept in PGDATA into `state_dir`. Run
/// once at startup, before anything reads state. Idempotent, and safe to
/// interrupt at any point:
///
/// 1. the content goes to a temp file in `state_dir`, is fsynced and renamed,
///    and `state_dir` is fsynced;
/// 2. only then the PGDATA copy is deleted and PGDATA is fsynced.
///
/// Until step 2 completes both copies exist, and the next start repeats the
/// work; there is no moment with neither. When both exist, the state
/// directory wins; for the generation the larger number wins (never lower
/// it), and a state file that describes another database does not count. The
/// generation is bound to the system identifier of PGDATA's database. A
/// PGDATA without a database has nothing to adopt and is left alone. A legacy
/// file that cannot be adopted (unparseable generation, I/O error) is an
/// error and stays where it is: pg-ha must not start with state it cannot
/// place.
pub fn adopt_legacy_files(state_dir: &Path, data_dir: &Path) -> Result<Vec<Adopted>, String> {
    let Some(id) = system_identifier(data_dir)? else {
        return Ok(Vec::new());
    };
    let mut done = Vec::new();
    for name in LEGACY_COPIED_FILES {
        let legacy = data_dir.join(name);
        if !is_file(&legacy) {
            continue;
        }
        let kept = is_file(&state_dir.join(name));
        if !kept {
            let content = std::fs::read_to_string(&legacy)
                .map_err(|e| format!("cannot read {}: {e}", legacy.display()))?;
            install(state_dir, name, &content)?;
        }
        remove_legacy(&legacy, data_dir)?;
        done.push(if kept {
            Adopted::KeptExisting(name.into())
        } else {
            Adopted::Copied(name.into())
        });
    }
    let legacy = data_dir.join(GENERATION_FILE);
    if is_file(&legacy) {
        let text = std::fs::read_to_string(&legacy)
            .map_err(|e| format!("cannot read {}: {e}", legacy.display()))?;
        let (legacy_generation, _) =
            parse_generation(&text).ok_or_else(|| format!("{}: not a number", legacy.display()))?;
        let existing = state_dir.join(GENERATION_FILE);
        let current = match std::fs::read_to_string(&existing) {
            Ok(t) => {
                let (n, bound) = parse_generation(&t)
                    .ok_or_else(|| format!("{}: not a number", existing.display()))?;
                // A file bound to another database says nothing about this one.
                (bound == Some(id)).then_some(n)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(format!("cannot read {}: {e}", existing.display())),
        };
        match current {
            Some(n) if n >= legacy_generation => {
                done.push(Adopted::KeptExisting(GENERATION_FILE.into()));
            }
            _ => {
                install(
                    state_dir,
                    GENERATION_FILE,
                    &generation_content(legacy_generation, id),
                )?;
                done.push(Adopted::Copied(GENERATION_FILE.into()));
            }
        }
        remove_legacy(&legacy, data_dir)?;
    }
    let tmp = data_dir.join(GENERATION_TMP_FILE);
    if is_file(&tmp) {
        remove_legacy(&tmp, data_dir)?;
        done.push(Adopted::Discarded(GENERATION_TMP_FILE.into()));
    }
    Ok(done)
}

/// Durably put `content` at `state_dir/name`: temp file, fsync, rename, fsync
/// the directory.
fn install(state_dir: &Path, name: &str, content: &str) -> Result<(), String> {
    let tmp = state_dir.join(format!("{name}.adopt.tmp"));
    let result = (|| {
        let mut file = create_private(&tmp)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&tmp, state_dir.join(name))?;
        fsync_dir(state_dir)
    })();
    if let Err(e) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!(
            "cannot copy {name} into state_dir {}: {e}",
            state_dir.display()
        ));
    }
    Ok(())
}

/// Delete a legacy file in PGDATA and fsync PGDATA.
fn remove_legacy(path: &Path, data_dir: &Path) -> Result<(), String> {
    std::fs::remove_file(path)
        .and_then(|()| fsync_dir(data_dir))
        .map_err(|e| format!("cannot remove the old copy {}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn temp(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("pg-ha-ns-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A data directory that holds a database.
    fn data_dir_with_database(label: &str) -> PathBuf {
        let dir = temp(label);
        std::fs::create_dir_all(dir.join("global")).unwrap();
        std::fs::write(dir.join("global").join("pg_control"), [0u8; 16]).unwrap();
        dir
    }

    #[test]
    fn the_clone_marker_is_private_and_removal_is_idempotent() {
        let state = temp("clone-marker");
        assert!(!clone_in_progress(&state));
        mark_clone_in_progress(&state).unwrap();
        mark_clone_in_progress(&state).unwrap();
        assert!(clone_in_progress(&state));
        let mode = std::fs::metadata(state.join(CLONE_IN_PROGRESS_FILE))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        clear_clone_marker(&state).unwrap();
        clear_clone_marker(&state).unwrap();
        assert!(!clone_in_progress(&state));
        let _ = std::fs::remove_dir_all(&state);
    }

    #[test]
    fn clear_state_files_leaves_the_clone_marker() {
        let state = temp("clone-marker-kept");
        mark_clone_in_progress(&state).unwrap();
        write_rewind_hold(&state, "pg_rewind", "x").unwrap();
        clear_state_files(&state).unwrap();
        assert!(clone_in_progress(&state));
        assert!(!state.join(REWIND_HOLD_FILE).exists());
        let _ = std::fs::remove_dir_all(&state);
    }

    #[test]
    fn a_directory_in_place_of_the_marker_is_not_a_marker() {
        let state = temp("clone-marker-dir");
        std::fs::create_dir(state.join(CLONE_IN_PROGRESS_FILE)).unwrap();
        assert!(!clone_in_progress(&state));
        let _ = std::fs::remove_dir_all(&state);
    }

    #[test]
    fn clone_evidence_follows_the_table() {
        let state = temp("evidence-state");
        let data = temp("evidence-data");
        let pg_control = data.join("global").join("pg_control");
        let ev = || interrupted_clone_evidence(&state, &data);
        // Empty PGDATA, no marker, no label.
        assert_eq!(ev(), CloneEvidence::Ambiguous);
        // Half copy with a label, no marker.
        std::fs::write(data.join("backup_label"), "x").unwrap();
        assert_eq!(ev(), CloneEvidence::BackupLabelWithoutDatabase);
        // A directory named backup_label is not a label.
        std::fs::remove_file(data.join("backup_label")).unwrap();
        std::fs::create_dir(data.join("backup_label")).unwrap();
        assert_eq!(ev(), CloneEvidence::Ambiguous);
        std::fs::remove_dir(data.join("backup_label")).unwrap();
        // Marker, no database.
        mark_clone_in_progress(&state).unwrap();
        assert_eq!(ev(), CloneEvidence::MarkerWithoutDatabase);
        // Marker and a database.
        std::fs::create_dir_all(data.join("global")).unwrap();
        std::fs::write(&pg_control, [0u8; 16]).unwrap();
        assert_eq!(ev(), CloneEvidence::MarkerWithDatabase);
        // pg_control that is a directory counts as a database.
        std::fs::remove_file(&pg_control).unwrap();
        std::fs::create_dir(&pg_control).unwrap();
        assert_eq!(ev(), CloneEvidence::MarkerWithDatabase);
        std::fs::remove_dir(&pg_control).unwrap();
        // pg_control that cannot be inspected counts as a database.
        std::fs::write(&pg_control, [0u8; 16]).unwrap();
        std::fs::set_permissions(data.join("global"), std::fs::Permissions::from_mode(0o000))
            .unwrap();
        let unreadable = ev();
        std::fs::set_permissions(data.join("global"), std::fs::Permissions::from_mode(0o700))
            .unwrap();
        if unsafe { libc::geteuid() } != 0 {
            assert_eq!(unreadable, CloneEvidence::MarkerWithDatabase);
        }
        // No marker and a database: nothing to heal, even with a label.
        clear_clone_marker(&state).unwrap();
        std::fs::write(data.join("backup_label"), "x").unwrap();
        assert_eq!(ev(), CloneEvidence::None);
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn prepare_creates_the_directory_with_mode_0700() {
        let base = temp("prepare-create");
        let dir = base.join("a").join("state");
        prepare_state_dir(&dir).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        assert!(!dir.join(".pg-ha-probe").exists(), "the probe is removed");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn prepare_tightens_a_directory_that_is_too_open() {
        let dir = temp("prepare-open");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        prepare_state_dir(&dir).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prepare_is_idempotent_and_keeps_existing_files() {
        let dir = temp("prepare-twice");
        prepare_state_dir(&dir).unwrap();
        create_rewind_check_marker(&dir, "x").unwrap();
        prepare_state_dir(&dir).unwrap();
        assert!(is_file(&dir.join(REWIND_CHECK_MARKER)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prepare_rejects_a_regular_file_naming_the_path() {
        let base = temp("prepare-file");
        let path = base.join("state");
        std::fs::write(&path, "").unwrap();
        let err = prepare_state_dir(&path).unwrap_err();
        assert!(err.contains(&path.display().to_string()), "{err}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn prepare_rejects_a_directory_that_cannot_be_created() {
        let base = temp("prepare-nocreate");
        let blocker = base.join("file");
        std::fs::write(&blocker, "").unwrap();
        let dir = blocker.join("state");
        let err = prepare_state_dir(&dir).unwrap_err();
        assert!(err.contains(&dir.display().to_string()), "{err}");
        assert!(err.contains("uid"), "the error names the user: {err}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn prepare_rejects_a_directory_owned_by_someone_else() {
        // /: owned by root; skipped when the tests themselves run as root.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let err = prepare_state_dir(Path::new("/")).unwrap_err();
        assert!(err.contains("state_dir /"), "{err}");
        assert!(err.contains("owned by uid 0"), "names the owner: {err}");
    }

    #[test]
    fn prepare_rejects_a_directory_it_cannot_write() {
        // Mode 0700 minus the write bit is reset by prepare itself, so make
        // the directory unwritable another way: a probe name that is a
        // directory.
        let dir = temp("prepare-probe");
        std::fs::create_dir(dir.join(".pg-ha-probe")).unwrap();
        let err = prepare_state_dir(&dir).unwrap_err();
        assert!(err.contains("not writable"), "{err}");
        assert!(err.contains(&dir.display().to_string()), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn marker_create_overwrite_has_and_mode() {
        let state = temp("marker-state");
        let data = data_dir_with_database("marker-data");
        assert!(!has_rewind_check_marker(&state, &data));
        create_rewind_check_marker(&state, "demoted after losing the leader lock").unwrap();
        let content = std::fs::read_to_string(state.join(REWIND_CHECK_MARKER)).unwrap();
        assert!(content.starts_with("reason: demoted after losing the leader lock\ncreated: "));
        assert!(
            content.contains('T') && content.trim_end().ends_with('Z'),
            "{content}"
        );
        assert!(has_rewind_check_marker(&state, &data));
        create_rewind_check_marker(&state, "second").unwrap();
        let content = std::fs::read_to_string(state.join(REWIND_CHECK_MARKER)).unwrap();
        assert!(content.starts_with("reason: second\n"), "{content}");
        let mode = std::fs::metadata(state.join(REWIND_CHECK_MARKER))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn marker_write_fails_for_a_missing_state_dir() {
        let base = temp("marker-missing");
        let state = base.join("nope");
        assert!(create_rewind_check_marker(&state, "x").is_err());
        assert!(write_rewind_hold(&state, "pg_rewind", "x").is_err());
        assert!(!state.exists(), "nothing may be created");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn a_directory_or_symlink_is_not_a_marker() {
        let state = temp("marker-dir-state");
        let data = data_dir_with_database("marker-dir-data");
        std::fs::create_dir(state.join(REWIND_CHECK_MARKER)).unwrap();
        std::fs::create_dir(state.join(REWIND_HOLD_FILE)).unwrap();
        assert!(!has_rewind_check_marker(&state, &data));
        assert!(!has_rewind_hold(&state, &data));
        assert!(write_rewind_hold(&state, "pg_rewind", "x").is_err());
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn hold_write_read_exists() {
        let state = temp("hold-state");
        let data = data_dir_with_database("hold-data");
        assert!(!has_rewind_hold(&state, &data));
        assert_eq!(read_rewind_hold(&state), None);
        write_rewind_hold(&state, "pg_rewind", "pg_rewind: error: WAL gone").unwrap();
        assert!(has_rewind_hold(&state, &data));
        assert_eq!(
            read_rewind_hold(&state),
            Some(("pg_rewind".into(), "pg_rewind: error: WAL gone".into()))
        );
        write_rewind_hold(&state, "Starting PostgreSQL after pg_rewind", "x").unwrap();
        assert_eq!(
            read_rewind_hold(&state),
            Some(("Starting PostgreSQL after pg_rewind".into(), "x".into()))
        );
        // An operator-made file counts as a hold; its cause is unknown.
        std::fs::write(state.join(REWIND_HOLD_FILE), "operator note\n").unwrap();
        assert!(has_rewind_hold(&state, &data));
        assert_eq!(read_rewind_hold(&state), None);
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn markers_are_ignored_while_pgdata_holds_no_database() {
        let state = temp("nodb-state");
        let empty = temp("nodb-data");
        create_rewind_check_marker(&state, "x").unwrap();
        write_rewind_hold(&state, "pg_rewind", "x").unwrap();
        assert!(!has_rewind_check_marker(&state, &empty));
        assert!(!has_rewind_hold(&state, &empty));
        // Positive control: the same files count once a database is there.
        let data = data_dir_with_database("nodb-data2");
        assert!(has_rewind_check_marker(&state, &data));
        assert!(has_rewind_hold(&state, &data));
        // A missing PGDATA is not a database either.
        assert!(!has_rewind_hold(&state, &empty.join("missing")));
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&empty);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn clear_rewind_markers_keeps_the_override() {
        let state = temp("clear-markers");
        create_rewind_check_marker(&state, "x").unwrap();
        write_rewind_hold(&state, "pg_rewind", "x").unwrap();
        std::fs::write(state.join(ACCEPT_TIMELINE_LOSS_FILE), "").unwrap();
        clear_rewind_markers(&state).unwrap();
        assert!(!state.join(REWIND_CHECK_MARKER).exists());
        assert!(!state.join(REWIND_HOLD_FILE).exists());
        assert!(state.join(ACCEPT_TIMELINE_LOSS_FILE).exists());
        // Nothing to remove is not an error.
        clear_rewind_markers(&state).unwrap();
        let _ = std::fs::remove_dir_all(&state);
    }

    #[test]
    fn clear_state_files_removes_markers_and_override_and_tries_all() {
        let state = temp("clear-all");
        create_rewind_check_marker(&state, "x").unwrap();
        write_rewind_hold(&state, "pg_rewind", "x").unwrap();
        std::fs::write(state.join(ACCEPT_TIMELINE_LOSS_FILE), "").unwrap();
        clear_state_files(&state).unwrap();
        for name in [
            REWIND_CHECK_MARKER,
            REWIND_HOLD_FILE,
            ACCEPT_TIMELINE_LOSS_FILE,
        ] {
            assert!(!state.join(name).exists(), "{name}");
        }
        // A failure on one file does not stop the others, and is reported.
        create_rewind_check_marker(&state, "x").unwrap();
        std::fs::create_dir(state.join(REWIND_HOLD_FILE)).unwrap();
        std::fs::create_dir(state.join(REWIND_HOLD_FILE).join("inner")).unwrap();
        std::fs::write(state.join(ACCEPT_TIMELINE_LOSS_FILE), "").unwrap();
        assert!(clear_state_files(&state).is_err());
        assert!(!state.join(REWIND_CHECK_MARKER).exists());
        assert!(!state.join(ACCEPT_TIMELINE_LOSS_FILE).exists());
        let _ = std::fs::remove_dir_all(&state);
    }

    #[test]
    fn accept_timeline_loss_file() {
        let state = temp("accept");
        assert!(!has_accept_timeline_loss(&state));
        std::fs::write(state.join(ACCEPT_TIMELINE_LOSS_FILE), "").unwrap();
        assert!(has_accept_timeline_loss(&state));
        remove_accept_timeline_loss(&state).unwrap();
        assert!(!has_accept_timeline_loss(&state));
        remove_accept_timeline_loss(&state).unwrap();
        std::fs::create_dir(state.join(ACCEPT_TIMELINE_LOSS_FILE)).unwrap();
        assert!(
            !has_accept_timeline_loss(&state),
            "a directory does not count"
        );
        let _ = std::fs::remove_dir_all(&state);
    }

    /// A data directory that holds database `id`.
    fn data_dir_of_database(label: &str, id: u64) -> PathBuf {
        let dir = temp(label);
        std::fs::create_dir_all(dir.join("global")).unwrap();
        std::fs::write(dir.join("global").join("pg_control"), id.to_ne_bytes()).unwrap();
        dir
    }

    #[test]
    fn system_identifier_is_the_first_eight_bytes_of_pg_control() {
        let empty = temp("sysid-none");
        assert_eq!(system_identifier(&empty), Ok(None));
        let data = data_dir_of_database("sysid", 7_723_143_839_771_611_154);
        assert_eq!(
            system_identifier(&data),
            Ok(Some(7_723_143_839_771_611_154))
        );
        // A truncated pg_control is an error, not "no database".
        std::fs::write(data.join("global").join("pg_control"), [1u8, 2, 3]).unwrap();
        assert!(system_identifier(&data).is_err());
        let _ = std::fs::remove_dir_all(&empty);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn generation_round_trip_with_the_identifier_and_mode() {
        let state = temp("gen-state");
        let data = data_dir_of_database("gen-data", 42);
        assert_eq!(read_generation(&state, &data), Ok(0), "no file: 0");
        write_generation(&state, &data, 3).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(3));
        let content = std::fs::read_to_string(state.join(GENERATION_FILE)).unwrap();
        assert_eq!(content, "3\nsystem_identifier: 42\n");
        assert!(!state.join(GENERATION_TMP_FILE).exists());
        let mode = std::fs::metadata(state.join(GENERATION_FILE))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        write_generation(&state, &data, 4).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(4), "overwrites");
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn generation_of_another_database_reads_as_zero() {
        let state = temp("gen-bind-state");
        let data = data_dir_of_database("gen-bind-data", 42);
        write_generation(&state, &data, 5).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(5), "positive control");
        // PGDATA replaced by another database (initdb or another cluster).
        let other = data_dir_of_database("gen-bind-other", 43);
        assert_eq!(read_generation(&state, &other), Ok(0));
        // The file is kept: the original database reads it again.
        assert_eq!(read_generation(&state, &data), Ok(5));
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
        let _ = std::fs::remove_dir_all(&other);
    }

    #[test]
    fn a_generation_file_without_an_identifier_is_not_trusted() {
        let state = temp("gen-legacy-state");
        let data = data_dir_of_database("gen-legacy-data", 42);
        std::fs::write(state.join(GENERATION_FILE), "7\n").unwrap();
        assert_eq!(read_generation(&state, &data), Ok(0));
        std::fs::write(state.join(GENERATION_FILE), "7\nsystem_identifier: 42\n").unwrap();
        assert_eq!(read_generation(&state, &data), Ok(7), "positive control");
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn generation_reads_zero_without_a_database() {
        let state = temp("gen-nodb-state");
        let data = data_dir_of_database("gen-nodb-data", 42);
        write_generation(&state, &data, 2).unwrap();
        let empty = temp("gen-nodb-empty");
        assert_eq!(read_generation(&state, &empty), Ok(0));
        // Even a damaged file does not matter for a node with no data.
        std::fs::write(state.join(GENERATION_FILE), "junk").unwrap();
        assert_eq!(read_generation(&state, &empty), Ok(0));
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
        let _ = std::fs::remove_dir_all(&empty);
    }

    #[test]
    fn an_unreadable_generation_is_an_error_when_there_is_a_database() {
        let state = temp("gen-junk-state");
        let data = data_dir_of_database("gen-junk-data", 42);
        std::fs::write(state.join(GENERATION_FILE), "junk").unwrap();
        let err = read_generation(&state, &data).unwrap_err();
        assert!(err.contains("not a number"), "{err}");
        assert!(err.contains(GENERATION_FILE), "{err}");
        // A directory of that name cannot be read either.
        std::fs::remove_file(state.join(GENERATION_FILE)).unwrap();
        std::fs::create_dir(state.join(GENERATION_FILE)).unwrap();
        assert!(read_generation(&state, &data).is_err());
        // A pg_control that cannot be read is an error too.
        std::fs::remove_dir(state.join(GENERATION_FILE)).unwrap();
        write_generation(&state, &data, 1).unwrap();
        std::fs::write(data.join("global").join("pg_control"), [0u8; 2]).unwrap();
        assert!(read_generation(&state, &data).is_err());
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn write_generation_needs_a_database_and_leaves_no_temp_file() {
        let state = temp("gen-write-state");
        let empty = temp("gen-write-empty");
        let err = write_generation(&state, &empty, 1).unwrap_err().to_string();
        assert!(err.contains("no database"), "{err}");
        assert!(!state.join(GENERATION_FILE).exists());
        // A rename that fails removes the temp file: the target is a
        // non-empty directory.
        let data = data_dir_of_database("gen-write-data", 42);
        std::fs::create_dir_all(state.join(GENERATION_FILE).join("x")).unwrap();
        assert!(write_generation(&state, &data, 1).is_err());
        assert!(!state.join(GENERATION_TMP_FILE).exists());
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&empty);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn clear_state_files_removes_the_generation_and_its_temp_file() {
        let state = temp("gen-clear-state");
        let data = data_dir_of_database("gen-clear-data", 42);
        write_generation(&state, &data, 2).unwrap();
        std::fs::write(state.join(GENERATION_TMP_FILE), "2\n").unwrap();
        assert_eq!(read_generation(&state, &data), Ok(2), "positive control");
        clear_state_files(&state).unwrap();
        assert!(!state.join(GENERATION_FILE).exists());
        assert!(!state.join(GENERATION_TMP_FILE).exists());
        assert_eq!(read_generation(&state, &data), Ok(0));
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    #[test]
    fn clear_rewind_markers_keeps_the_generation() {
        let state = temp("gen-keep-state");
        let data = data_dir_of_database("gen-keep-data", 42);
        write_generation(&state, &data, 2).unwrap();
        create_rewind_check_marker(&state, "x").unwrap();
        clear_rewind_markers(&state).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(2));
        let _ = std::fs::remove_dir_all(&state);
        let _ = std::fs::remove_dir_all(&data);
    }

    // ─── adoption of legacy files ───

    const DB: u64 = 4242;

    fn adoption_dirs(label: &str) -> (PathBuf, PathBuf) {
        (
            temp(&format!("adopt-{label}-state")),
            data_dir_of_database(&format!("adopt-{label}-data"), DB),
        )
    }

    fn cleanup(dirs: &[&PathBuf]) {
        for d in dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }

    /// The state-dir generation file for table rows: `bound` is the identifier
    /// line (None: no line).
    fn put_state_generation(state: &Path, n: u64, bound: Option<u64>) {
        let content = match bound {
            Some(id) => generation_content(n, id),
            None => format!("{n}\n"),
        };
        std::fs::write(state.join(GENERATION_FILE), content).unwrap();
    }

    #[test]
    fn adoption_generation_table() {
        // (legacy PGDATA generation, state file, expected generation after)
        // (number, identifier line) of the state file
        type StateFile = (u64, Option<u64>);
        let rows: [(Option<u64>, Option<StateFile>, u64, &str); 9] = [
            (Some(3), None, 3, "only the legacy file: copied"),
            (Some(3), Some((5, Some(DB))), 5, "state higher: state wins"),
            (
                Some(5),
                Some((3, Some(DB))),
                5,
                "legacy higher: the larger wins",
            ),
            (Some(3), Some((3, Some(DB))), 3, "equal"),
            (Some(0), Some((0, Some(DB))), 0, "zero"),
            (
                Some(3),
                Some((9, Some(DB + 1))),
                3,
                "state file of another database",
            ),
            (
                Some(3),
                Some((9, None)),
                3,
                "state file without an identifier",
            ),
            (
                None,
                Some((4, Some(DB))),
                4,
                "no legacy file: state untouched",
            ),
            (None, None, 0, "nothing at all"),
        ];
        for (i, (legacy, state_file, expected, why)) in rows.into_iter().enumerate() {
            let (state, data) = adoption_dirs(&format!("gen{i}"));
            if let Some(n) = legacy {
                std::fs::write(data.join(GENERATION_FILE), format!("{n}\n")).unwrap();
            }
            if let Some((n, bound)) = state_file {
                put_state_generation(&state, n, bound);
            }
            adopt_legacy_files(&state, &data).unwrap();
            assert_eq!(read_generation(&state, &data), Ok(expected), "{why}");
            assert!(
                !data.join(GENERATION_FILE).exists(),
                "{why}: PGDATA copy gone"
            );
            // A second run changes nothing and reports nothing.
            let before = std::fs::read(state.join(GENERATION_FILE)).ok();
            assert_eq!(adopt_legacy_files(&state, &data), Ok(Vec::new()), "{why}");
            assert_eq!(
                std::fs::read(state.join(GENERATION_FILE)).ok(),
                before,
                "{why}"
            );
            cleanup(&[&state, &data]);
        }
    }

    #[test]
    fn adoption_reports_what_it_did() {
        let (state, data) = adoption_dirs("report");
        std::fs::write(data.join(GENERATION_FILE), "2\n").unwrap();
        std::fs::write(data.join(GENERATION_TMP_FILE), "3\n").unwrap();
        std::fs::write(data.join(REWIND_HOLD_FILE), "pg_rewind failed: x\n").unwrap();
        std::fs::write(state.join(REWIND_CHECK_MARKER), "kept").unwrap();
        std::fs::write(data.join(REWIND_CHECK_MARKER), "legacy").unwrap();
        let done = adopt_legacy_files(&state, &data).unwrap();
        assert_eq!(
            done,
            vec![
                Adopted::KeptExisting(REWIND_CHECK_MARKER.into()),
                Adopted::Copied(REWIND_HOLD_FILE.into()),
                Adopted::Copied(GENERATION_FILE.into()),
                Adopted::Discarded(GENERATION_TMP_FILE.into()),
            ]
        );
        cleanup(&[&state, &data]);
    }

    #[test]
    fn adoption_moves_markers_and_the_override_with_their_content() {
        let (state, data) = adoption_dirs("copied");
        for name in LEGACY_COPIED_FILES {
            std::fs::write(data.join(name), format!("legacy {name}\n")).unwrap();
        }
        adopt_legacy_files(&state, &data).unwrap();
        for name in LEGACY_COPIED_FILES {
            assert_eq!(
                std::fs::read_to_string(state.join(name)).unwrap(),
                format!("legacy {name}\n")
            );
            assert!(!data.join(name).exists(), "{name}: PGDATA copy gone");
            let mode = std::fs::metadata(state.join(name))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600, "{name}");
        }
        // The moved files work: the node is held and marked.
        assert!(has_rewind_hold(&state, &data));
        assert!(has_rewind_check_marker(&state, &data));
        assert!(has_accept_timeline_loss(&state));
        cleanup(&[&state, &data]);
    }

    #[test]
    fn adoption_keeps_the_state_file_when_both_exist() {
        let (state, data) = adoption_dirs("both");
        for name in LEGACY_COPIED_FILES {
            std::fs::write(data.join(name), "legacy\n").unwrap();
            std::fs::write(state.join(name), "state\n").unwrap();
        }
        adopt_legacy_files(&state, &data).unwrap();
        for name in LEGACY_COPIED_FILES {
            assert_eq!(
                std::fs::read_to_string(state.join(name)).unwrap(),
                "state\n"
            );
            assert!(!data.join(name).exists(), "{name}");
        }
        cleanup(&[&state, &data]);
    }

    /// The crash points of the copy: after each, the next start finishes the
    /// job and nothing is lost.
    #[test]
    fn adoption_crash_order_table() {
        // 1. Crashed while writing the temp file: junk temp, no state file,
        //    legacy intact.
        let (state, data) = adoption_dirs("crash1");
        std::fs::write(data.join(GENERATION_FILE), "3\n").unwrap();
        std::fs::write(state.join("pg-ha.generation.adopt.tmp"), "jun").unwrap();
        adopt_legacy_files(&state, &data).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(3));
        assert!(!state.join("pg-ha.generation.adopt.tmp").exists());
        assert!(!data.join(GENERATION_FILE).exists());
        cleanup(&[&state, &data]);

        // 2. Crashed after the rename, before the legacy delete: both exist.
        let (state, data) = adoption_dirs("crash2");
        std::fs::write(data.join(GENERATION_FILE), "3\n").unwrap();
        std::fs::write(data.join(REWIND_HOLD_FILE), "pg_rewind failed: x\n").unwrap();
        adopt_legacy_files(&state, &data).unwrap();
        // Put the legacy copies back, as a crash before the delete leaves them.
        std::fs::write(data.join(GENERATION_FILE), "3\n").unwrap();
        std::fs::write(data.join(REWIND_HOLD_FILE), "pg_rewind failed: x\n").unwrap();
        adopt_legacy_files(&state, &data).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(3));
        assert!(state.join(REWIND_HOLD_FILE).is_file());
        assert!(!data.join(GENERATION_FILE).exists());
        assert!(!data.join(REWIND_HOLD_FILE).exists());
        cleanup(&[&state, &data]);

        // 3. Crashed after the delete: only the state files exist; nothing to do.
        let (state, data) = adoption_dirs("crash3");
        write_generation(&state, &data, 3).unwrap();
        assert_eq!(adopt_legacy_files(&state, &data), Ok(Vec::new()));
        assert_eq!(read_generation(&state, &data), Ok(3));
        cleanup(&[&state, &data]);

        // 4. A generation that was raised after the legacy copy was left
        //    behind is never lowered by it.
        let (state, data) = adoption_dirs("crash4");
        write_generation(&state, &data, 4).unwrap();
        std::fs::write(data.join(GENERATION_FILE), "2\n").unwrap();
        adopt_legacy_files(&state, &data).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(4));
        cleanup(&[&state, &data]);
    }

    #[test]
    fn adoption_never_deletes_the_legacy_file_before_the_copy_is_durable() {
        let (state, data) = adoption_dirs("nocopy");
        let missing = state.join("gone");
        std::fs::write(data.join(GENERATION_FILE), "3\n").unwrap();
        std::fs::write(data.join(REWIND_HOLD_FILE), "pg_rewind failed: x\n").unwrap();
        let err = adopt_legacy_files(&missing, &data).unwrap_err();
        assert!(err.contains(&missing.display().to_string()), "{err}");
        assert!(data.join(REWIND_HOLD_FILE).is_file(), "legacy hold kept");
        assert!(
            data.join(GENERATION_FILE).is_file(),
            "legacy generation kept"
        );
        assert!(!missing.exists());
        cleanup(&[&state, &data]);
    }

    #[test]
    fn adoption_fails_when_the_old_copy_cannot_be_removed_and_finishes_later() {
        if unsafe { libc::geteuid() } == 0 {
            return; // root ignores the missing write permission
        }
        let (state, data) = adoption_dirs("nounlink");
        std::fs::write(data.join(GENERATION_FILE), "3\n").unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o500)).unwrap();
        let err = adopt_legacy_files(&state, &data).unwrap_err();
        assert!(err.contains("cannot remove the old copy"), "{err}");
        // The copy was made before the delete was tried.
        assert_eq!(read_generation(&state, &data), Ok(3));
        assert!(data.join(GENERATION_FILE).is_file());
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        adopt_legacy_files(&state, &data).unwrap();
        assert!(!data.join(GENERATION_FILE).exists());
        assert_eq!(read_generation(&state, &data), Ok(3));
        cleanup(&[&state, &data]);
    }

    #[test]
    fn an_unreadable_pg_control_path_still_counts_as_a_database() {
        if unsafe { libc::geteuid() } == 0 {
            return; // root ignores the missing permission
        }
        let data = temp("hasdb-eacces");
        std::fs::create_dir_all(data.join("global")).unwrap();
        std::fs::write(data.join("global").join("pg_control"), [0u8; 8]).unwrap();
        assert!(has_database(&data));
        std::fs::set_permissions(data.join("global"), std::fs::Permissions::from_mode(0o000))
            .unwrap();
        assert!(has_database(&data), "permission error is not 'no database'");
        std::fs::set_permissions(data.join("global"), std::fs::Permissions::from_mode(0o700))
            .unwrap();
        std::fs::remove_file(data.join("global").join("pg_control")).unwrap();
        assert!(!has_database(&data));
        cleanup(&[&data]);
    }
    #[test]
    fn adoption_leaves_a_data_directory_without_a_database_alone() {
        let state = temp("adopt-nodb-state");
        let data = temp("adopt-nodb-data");
        std::fs::write(data.join(GENERATION_FILE), "3\n").unwrap();
        std::fs::write(data.join(REWIND_HOLD_FILE), "x").unwrap();
        assert_eq!(adopt_legacy_files(&state, &data), Ok(Vec::new()));
        assert!(data.join(GENERATION_FILE).is_file());
        assert!(data.join(REWIND_HOLD_FILE).is_file());
        assert!(!state.join(GENERATION_FILE).exists());
        // A data directory that does not exist is the same.
        assert_eq!(
            adopt_legacy_files(&state, &data.join("missing")),
            Ok(Vec::new())
        );
        // Positive control: with a database the same files move.
        put_pg_control_for_test(&data);
        assert!(!adopt_legacy_files(&state, &data).unwrap().is_empty());
        assert!(!data.join(GENERATION_FILE).exists());
        cleanup(&[&state, &data]);
    }

    fn put_pg_control_for_test(data: &Path) {
        std::fs::create_dir_all(data.join("global")).unwrap();
        std::fs::write(data.join("global").join("pg_control"), DB.to_ne_bytes()).unwrap();
    }

    #[test]
    fn adoption_stops_at_an_unparseable_generation_and_keeps_it() {
        let (state, data) = adoption_dirs("junk");
        std::fs::write(data.join(GENERATION_FILE), "junk").unwrap();
        let err = adopt_legacy_files(&state, &data).unwrap_err();
        assert!(
            err.contains(GENERATION_FILE) && err.contains("not a number"),
            "{err}"
        );
        assert!(data.join(GENERATION_FILE).is_file());
        assert!(!state.join(GENERATION_FILE).exists());
        // An unparseable state file is not overwritten either.
        std::fs::write(data.join(GENERATION_FILE), "3\n").unwrap();
        std::fs::write(state.join(GENERATION_FILE), "junk").unwrap();
        assert!(adopt_legacy_files(&state, &data).is_err());
        assert_eq!(
            std::fs::read_to_string(state.join(GENERATION_FILE)).unwrap(),
            "junk"
        );
        assert!(data.join(GENERATION_FILE).is_file());
        cleanup(&[&state, &data]);
    }

    #[test]
    fn adoption_makes_the_node_read_the_legacy_generation() {
        // The upgrade end to end: a node of generation 2 keeps generation 2.
        let (state, data) = adoption_dirs("upgrade");
        std::fs::write(data.join(GENERATION_FILE), "2\n").unwrap();
        assert_eq!(
            read_generation(&state, &data),
            Ok(0),
            "not read from PGDATA"
        );
        adopt_legacy_files(&state, &data).unwrap();
        assert_eq!(read_generation(&state, &data), Ok(2));
        cleanup(&[&state, &data]);
    }
}
