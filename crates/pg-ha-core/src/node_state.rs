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
//!
//! A marker or hold describes a database. When PGDATA holds no database
//! (`global/pg_control` is missing) it is ignored, so a leftover from a wiped
//! node cannot block the clone that replaces it.
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;

/// Rewind-check marker: this node may hold WAL beyond a fork point and
/// must be verified with pg_rewind before it follows a leader.
pub(crate) const REWIND_CHECK_MARKER: &str = "pg-ha.rewind_check";
/// Rewind hold file: pg_rewind (or the start after it) failed and
/// rebuilding is disabled, so the node stays stopped until the operator acts.
pub(crate) const REWIND_HOLD_FILE: &str = "pg-ha.rewind_failed";
/// Operator override: this node may campaign although it is not on the
/// latest timeline, accepting the loss of the newer history.
pub(crate) const ACCEPT_TIMELINE_LOSS_FILE: &str = "pg-ha.accept_timeline_loss";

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
pub(crate) fn has_database(data_dir: &Path) -> bool {
    std::fs::metadata(data_dir.join("global").join("pg_control")).is_ok_and(|m| m.is_file())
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

/// Remove every file that describes the database in PGDATA: the markers and
/// the operator override. Run before PGDATA is deleted or replaced, state
/// files first, so a crash in between leaves data without state (safe), never
/// state without data. Every file is tried; the first error is returned.
pub(crate) fn clear_state_files(state_dir: &Path) -> std::io::Result<()> {
    let mut first = None;
    for name in [
        REWIND_CHECK_MARKER,
        REWIND_HOLD_FILE,
        ACCEPT_TIMELINE_LOSS_FILE,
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

/// Whether the operator override file exists as a regular file.
pub(crate) fn has_accept_timeline_loss(state_dir: &Path) -> bool {
    is_file(&state_dir.join(ACCEPT_TIMELINE_LOSS_FILE))
}

pub(crate) fn remove_accept_timeline_loss(state_dir: &Path) -> std::io::Result<()> {
    remove_file(state_dir, ACCEPT_TIMELINE_LOSS_FILE)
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
}
