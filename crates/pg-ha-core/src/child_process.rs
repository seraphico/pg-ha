//! Child tools that cannot outlive the call that started them.
//!
//! Some tools fork helpers of their own (`pg_basebackup --wal-method=stream`
//! forks a WAL receiver that writes into the new data directory). Killing
//! only the pid pg-ha spawned leaves those helpers running. Every tool is
//! therefore started in its own process group, and the whole group is killed
//! and waited for when the call ends early (stall, time limit, the future is
//! dropped on shutdown), so nothing writes to PGDATA after the call returned.
//!
//! A tool that detaches on purpose (`pg_ctl start` runs the postmaster in a
//! session of its own) leaves the group; callers that care look for that
//! process separately.
use std::io;
use std::process::{Output, Stdio};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};
use tracing::warn;

/// Longest `kill_and_wait` waits for the group to disappear.
const GROUP_EXIT_TIMEOUT: Duration = Duration::from_secs(5);
/// Longest the drop guard blocks waiting for the group to disappear.
const GROUP_DROP_WAIT: Duration = Duration::from_millis(500);
const GROUP_POLL: Duration = Duration::from_millis(10);
/// How long output still in the pipes is read after the tool exited.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

/// The process group of a started tool. Dropping it kills the group, so a
/// cancelled call cannot leave a helper behind.
///
/// After the leader is reaped, its pid may in theory be reused for a new
/// group leader before the group is killed; the window is microseconds and
/// needs a process that becomes a group leader with exactly that pid.
pub(crate) struct ProcessGroup {
    pgid: i32,
    /// The group was killed and found empty; nothing is left to signal.
    gone: bool,
}

impl ProcessGroup {
    fn signal_kill(&self) {
        // SAFETY: plain kill(2) on a process group id.
        unsafe {
            libc::kill(-self.pgid, libc::SIGKILL);
        }
    }

    /// SIGKILL the whole group and wait until no member is left (a
    /// zombie does not count: it holds no file). Warns and returns when
    /// a member is still there after `GROUP_EXIT_TIMEOUT`.
    pub(crate) async fn kill_and_wait(&mut self) {
        if self.gone {
            return;
        }
        self.signal_kill();
        let deadline = tokio::time::Instant::now() + GROUP_EXIT_TIMEOUT;
        loop {
            if !group_has_live_member(self.pgid) {
                self.gone = true;
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                warn!(
                    pgid = self.pgid,
                    "A child process group is still alive after SIGKILL"
                );
                return;
            }
            tokio::time::sleep(GROUP_POLL).await;
        }
    }
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if self.gone {
            return;
        }
        self.signal_kill();
        // Drop cannot await; a short blocking wait only happens when the
        // call was cancelled while the group was still running.
        let deadline = std::time::Instant::now() + GROUP_DROP_WAIT;
        while group_has_live_member(self.pgid) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// True when some process of group `pgid` is alive and not a zombie.
#[cfg(target_os = "linux")]
fn group_has_live_member(pgid: i32) -> bool {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return unsafe { libc::kill(-pgid, 0) == 0 };
    };
    entries.flatten().any(|entry| {
        let name = entry.file_name();
        if !name.to_string_lossy().bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            return false;
        };
        // "pid (comm) state ppid pgrp ..."; comm may contain spaces and ')'.
        let Some((_, rest)) = stat.rsplit_once(')') else {
            return false;
        };
        let mut fields = rest.split_whitespace();
        let state = fields.next();
        let _ppid = fields.next();
        let group = fields.next().and_then(|g| g.parse::<i32>().ok());
        group == Some(pgid) && state != Some("Z")
    })
}

#[cfg(not(target_os = "linux"))]
fn group_has_live_member(pgid: i32) -> bool {
    // SAFETY: signal 0 only checks that the group exists.
    unsafe { libc::kill(-pgid, 0) == 0 }
}

/// Start `cmd` as the leader of a new process group. The returned guard
/// kills the group when dropped. The child is also killed when dropped.
pub(crate) fn spawn_in_group(cmd: &mut Command) -> io::Result<(Child, ProcessGroup)> {
    cmd.process_group(0).kill_on_drop(true);
    let child = cmd.spawn()?;
    let pgid = child
        .id()
        .and_then(|p| i32::try_from(p).ok())
        .ok_or_else(|| io::Error::other("the child exited before its pid was read"))?;
    Ok((child, ProcessGroup { pgid, gone: false }))
}

/// Run `cmd` to completion and capture its output (stdin is null).
///
/// With `limit` the call fails with `ErrorKind::TimedOut` after that long
/// and the group is killed. When the leader exits, the rest of its group is
/// killed and waited for before this returns, and dropping the future kills
/// the group, so no member outlives the call.
pub(crate) async fn run_captured(mut cmd: Command, limit: Option<Duration>) -> io::Result<Output> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let (mut child, mut group) = spawn_in_group(&mut cmd)?;
    let mut stdout = child.stdout.take().expect("stdout is piped");
    let mut stderr = child.stderr.take().expect("stderr is piped");
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let status = {
        let readers = async {
            let _ = tokio::join!(stdout.read_to_end(&mut out), stderr.read_to_end(&mut err));
        };
        tokio::pin!(readers);
        let mut readers_done = false;
        let deadline = limit.map(|l| tokio::time::Instant::now() + l);
        let status = loop {
            tokio::select! {
                status = child.wait() => break status?,
                () = &mut readers, if !readers_done => readers_done = true,
                () = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d).await,
                        None => std::future::pending().await,
                    }
                } => {
                    group.kill_and_wait().await;
                    let _ = child.wait().await;
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "the command did not finish in time and was killed",
                    ));
                }
            }
        };
        group.kill_and_wait().await;
        if !readers_done {
            let _ = tokio::time::timeout(DRAIN_TIMEOUT, &mut readers).await;
        }
        status
    };
    Ok(Output {
        status,
        stdout: out,
        stderr: err,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(script: &str) -> Command {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", script]);
        cmd
    }

    #[tokio::test]
    async fn captures_output_and_status() {
        let out = run_captured(sh("echo out; echo err >&2; exit 3"), None)
            .await
            .unwrap();
        assert_eq!(out.status.code(), Some(3));
        assert_eq!(String::from_utf8_lossy(&out.stdout), "out\n");
        assert_eq!(String::from_utf8_lossy(&out.stderr), "err\n");
    }

    fn alive(pid: &str) -> bool {
        std::process::Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    }

    #[tokio::test]
    async fn a_limit_kills_the_forked_children_too() {
        let dir = std::env::temp_dir().join(format!("pg-ha-child-limit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = format!(
            "(sleep 300 & echo $! > {d}/pid; wait) & wait",
            d = dir.display()
        );
        let err = run_captured(sh(&script), Some(Duration::from_millis(500)))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        let pid = std::fs::read_to_string(dir.join("pid")).unwrap();
        assert!(!alive(&pid), "the forked sleep is still running");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_member_left_behind_by_a_finished_leader_is_killed() {
        let dir = std::env::temp_dir().join(format!("pg-ha-child-left-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let script = format!(
            "sleep 300 >/dev/null 2>&1 & echo $! > {d}/pid; exit 0",
            d = dir.display()
        );
        let out = run_captured(sh(&script), None).await.unwrap();
        assert!(out.status.success());
        let pid = std::fs::read_to_string(dir.join("pid")).unwrap();
        assert!(!alive(&pid), "the leftover sleep is still running");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
