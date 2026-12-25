//! Test-only crash injection for the persistent Raft store.
//!
//! The storage code calls [`hit`] before and after each durable step (temp
//! file written, renamed, WAL record flushed, fsynced, ...). The call sites
//! are compiled only under `#[cfg(test)]`, so production control flow is
//! unchanged.
//!
//! A test registers a data directory with [`record`] to learn the ordered
//! list of points an operation passes, then re-runs the same operation with
//! [`crash_at`]. From the chosen hit on, every [`hit`] for that directory
//! fails, which models a process that died at that point: later steps never
//! run. The test then drops the store without running destructors and reopens
//! the directory as a restart would.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

#[derive(Default)]
struct State {
    trace: Vec<String>,
    crash_at: Option<usize>,
    crash_label: Option<String>,
    /// When set, `crash_label` only counts once this label has been hit.
    not_before: Option<String>,
    seen_not_before: bool,
    crashed: bool,
}

static REGISTRY: LazyLock<Mutex<HashMap<PathBuf, State>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn with<R>(f: impl FnOnce(&mut HashMap<PathBuf, State>) -> R) -> R {
    f(&mut REGISTRY.lock().unwrap_or_else(|e| e.into_inner()))
}

/// Start recording the points hit under `dir` (no crash).
pub(crate) fn record(dir: &Path) {
    with(|m| {
        m.insert(dir.to_path_buf(), State::default());
    });
}

/// Crash at the `n`-th (0-based) point hit under `dir`. The point itself and
/// every later point fail.
pub(crate) fn crash_at(dir: &Path, n: usize) {
    with(|m| {
        m.insert(
            dir.to_path_buf(),
            State {
                crash_at: Some(n),
                ..State::default()
            },
        );
    });
}

/// Crash at the first point hit under `dir` whose label is `label`.
pub(crate) fn crash_on(dir: &Path, label: &str) {
    with(|m| {
        m.insert(
            dir.to_path_buf(),
            State {
                crash_label: Some(label.to_string()),
                ..State::default()
            },
        );
    });
}

/// Crash at the first point labelled `label` that is hit at or after the
/// first point labelled `not_before`.
pub(crate) fn crash_on_after(dir: &Path, label: &str, not_before: &str) {
    with(|m| {
        m.insert(
            dir.to_path_buf(),
            State {
                crash_label: Some(label.to_string()),
                not_before: Some(not_before.to_string()),
                ..State::default()
            },
        );
    });
}
/// Points hit so far under `dir`, in order (including the crashing one).
pub(crate) fn trace(dir: &Path) -> Vec<String> {
    with(|m| m.get(dir).map(|s| s.trace.clone()).unwrap_or_default())
}

/// True once an armed crash point was reached.
pub(crate) fn crashed(dir: &Path) -> bool {
    with(|m| m.get(dir).is_some_and(|s| s.crashed))
}

/// Remove all injection state for `dir` (the "restarted" process runs clean).
pub(crate) fn reset(dir: &Path) {
    with(|m| {
        m.remove(dir);
    });
}

/// Called by the storage code at a persistence point.
pub(crate) fn hit(dir: &Path, label: &str) -> io::Result<()> {
    with(|m| {
        let Some(state) = m.get_mut(dir) else {
            return Ok(());
        };
        if state.crashed {
            return Err(io::Error::other(format!("injected crash (after) {label}")));
        }
        let n = state.trace.len();
        state.trace.push(label.to_string());
        if state.not_before.as_deref() == Some(label) {
            state.seen_not_before = true;
        }
        let label_armed = state.not_before.is_none() || state.seen_not_before;
        if state.crash_at == Some(n) || (label_armed && state.crash_label.as_deref() == Some(label))
        {
            state.crashed = true;
            return Err(io::Error::other(format!("injected crash at {label}")));
        }
        Ok(())
    })
}
