//! POST /restart on the lock holder keeps the leader lock: it is renewed
//! before the stop, between the stop and the start, and after the start, the
//! stop and the start are bounded by the lease, and a failed renewal never
//! lets PostgreSQL start as a primary.
//!
//! Real time with a 3 s lease: the fake `pg_ctl` is a child process, and a
//! paused clock would jump over the bounds while it runs (see
//! `stop_bounded_tests`).
use super::*;
use commands::restart_budgets;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

/// Lease of the fixture: `lock_ttl` 8 s minus the 5 s safety margin.
const LEASE: Duration = Duration::from_secs(3);

/// The lock holder with a 3 s lease and a restartable fake `pg_ctl`.
fn restart_holder(label: &str) -> (Ha, PathBuf, CommandSender, Arc<MockDcs>) {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.lock_ttl.store(8, SeqCst);
    let (mut ha, dir, tx) =
        shutdown_test_ha(label, dcs.clone(), Some(FakeBin::PgCtlRestartable), 1);
    ha.postgresql.set_stop_ack_timeout(Duration::from_secs(1));
    dcs.mirror_cluster(&ha.cluster);
    (ha, dir, tx, dcs)
}

fn renewals(dcs: &MockDcs) -> usize {
    dcs.leader_renewals.load(SeqCst)
}

fn pg_ctl_calls(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("pg-ha-test.pg_ctl_calls"))
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

fn touch(dir: &std::path::Path, name: &str) {
    std::fs::write(dir.join(name), "").unwrap();
}

#[test]
fn the_restart_budgets_are_half_and_three_quarters_of_the_lease() {
    let (fast, start) = restart_budgets(Duration::from_secs(15));
    assert_eq!(fast, Duration::from_millis(7_500));
    assert_eq!(start, Duration::from_millis(11_250));
    let (fast, start) = restart_budgets(Duration::from_secs(3));
    assert_eq!(fast, Duration::from_millis(1_500));
    assert_eq!(start, Duration::from_millis(2_250));
}

#[tokio::test]
async fn restart_on_the_lock_holder_renews_the_lock_before_between_and_after() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-healthy");
    touch(&dir, "pg-ha-test.fast_works");
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert_eq!(resp.message, "PostgreSQL restarted");
    assert_eq!(
        renewals(&dcs),
        3,
        "before the stop, between, after the start"
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert!(ha.is_leader());
    assert_eq!(stop_modes(&dir), ["fast"]);
    assert_eq!(pg_ctl_calls(&dir), ["start"]);
    assert!(!dir.join("standby.signal").exists());
    assert!(marker(&dir).is_none());
    assert!(dcs.timeline_writes().is_empty());
    assert_eq!(history_writes(&dcs), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The command runs inside `run_cycle_bounded`'s race against the lease. A
/// restart that takes longer than the lease it started with is not cut off
/// as long as the lock is renewed on the way.
#[tokio::test]
async fn restart_longer_than_the_original_lease_is_not_cut_by_the_lease_race() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-race");
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let (reply_tx, mut reply_rx) = mpsc::channel(1);
    tx.send((ManagementCommand::Restart, reply_tx))
        .await
        .unwrap();
    let expiry = lease::wait_for_expiry(ha.fence_deadline_tx.subscribe());
    tokio::select! {
        biased;
        () = expiry => panic!("the lease expired while the restart ran"),
        () = ha.process_commands() => {}
    }
    let resp = reply_rx.recv().await.unwrap();
    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert!(!dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_fast_stop_that_never_finishes_is_escalated_to_immediate_within_the_lease() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-escalate");
    let began = Instant::now();
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert!(began.elapsed() < LEASE, "{:?}", began.elapsed());
    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert_eq!(pg_ctl_calls(&dir), ["start"]);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert!(!ha.stop_pending);
    assert!(!dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_start_releases_the_leader_lock() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-start-fails");
    touch(&dir, "pg-ha-test.fast_works");
    touch(&dir, "pg-ha-test.start_fails");
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message.contains("leader lock was released"),
        "{}",
        resp.message
    );
    assert_eq!(lock_held_by(&dcs), None);
    assert!(!ha.is_leader());
    assert!(ha.leader_lease.is_none());
    assert!(!ha.postgresql.is_running());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_start_that_outlasts_its_bound_fences_and_releases_the_lock() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-start-hangs");
    touch(&dir, "pg-ha-test.fast_works");
    touch(&dir, "pg-ha-test.start_hangs");
    let began = Instant::now();
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    // The dropped `pg_ctl start` is an orphan (it exits on its own); the
    // fence stops the postmaster it left behind.
    assert!(
        began.elapsed() < LEASE + Duration::from_secs(1),
        "{:?}",
        began.elapsed()
    );
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(dir.join("standby.signal").exists());
    assert!(
        marker(&dir)
            .unwrap()
            .contains("restart of the leader could not start PostgreSQL in time")
    );
    assert_eq!(lock_held_by(&dcs), None);
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A fake postmaster that comes up late, on its own process group (as the
/// postmaster `pg_ctl start` forks does with `setsid`): after `delay` it
/// writes `postmaster.pid` and runs until the file is gone. SIGQUIT or SIGTERM
/// remove the file and end it, as an immediate shutdown would.
fn spawn_late_postmaster(
    dir: &std::path::Path,
    delay: &str,
    ignore_quit: bool,
) -> std::process::Child {
    use std::os::unix::process::CommandExt;
    let script = dir.join("postgres");
    let trap = if ignore_quit {
        "trap '' QUIT TERM\n"
    } else {
        "trap 'rm -f \"$d/postmaster.pid\"; exit 0' QUIT TERM\n"
    };
    std::fs::write(
        &script,
        format!(
            "d=\"$2\"\n{trap}sleep {delay} &\nwait $!\n\
             printf '%s\\n%s\\n1\\n5432\\n/tmp\\n*\\n1\\nready\\n' \"$$\" \"$d\" > \"$d/postmaster.pid\"\n\
             while [ -e \"$d/postmaster.pid\" ]; do sleep 0.1 & wait $!; done\n"
        ),
    )
    .unwrap();
    std::process::Command::new("sh")
        .arg(&script)
        .args(["-D"])
        .arg(dir)
        .process_group(0)
        .spawn()
        .unwrap()
}
/// SIGKILL and reap the fake postmaster.
fn reap_late_postmaster(mut child: std::process::Child) -> bool {
    let was_alive = child.try_wait().unwrap().is_none();
    let _ = child.kill();
    let _ = child.wait();
    was_alive
}
/// `pg_ctl start` that never gets to start the postmaster before the start
/// bound, while a postmaster for the data directory appears afterwards. The
/// lock must not be released while such a postmaster can still come up.
#[tokio::test]
async fn a_start_timeout_with_a_late_postmaster_does_not_release_the_lock_while_it_comes_up() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-late-postmaster");
    touch(&dir, "pg-ha-test.fast_works");
    touch(&dir, "pg-ha-test.start_hangs_early");
    // The start bound is 2.25 s; the pid file appears just after it.
    let postmaster = spawn_late_postmaster(&dir, "2.5", false);
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    // Let a late postmaster finish coming up.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let lock_held = lock_held_by(&dcs).as_deref() == Some("test_node");
    let pid_file = dir.join("postmaster.pid").exists();
    let alive = reap_late_postmaster(postmaster);
    assert!(
        lock_held || (!alive && !pid_file),
        "lock released (held: {lock_held}) while a postmaster is up (alive: {alive}, pid file: {pid_file}): {}",
        resp.message
    );
    let _ = std::fs::remove_dir_all(&dir);
}
/// A postmaster that never writes a pid file is stopped by signal, then the
/// lock is released.
#[tokio::test]
async fn a_postmaster_without_a_pid_file_is_stopped_before_the_lock_is_released() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-no-pid-file");
    touch(&dir, "pg-ha-test.fast_works");
    touch(&dir, "pg-ha-test.start_hangs_early");
    let postmaster = spawn_late_postmaster(&dir, "30", false);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    let alive = reap_late_postmaster(postmaster);
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(!alive, "the postmaster was not stopped");
    assert!(
        resp.message.contains("leader lock was released"),
        "{}",
        resp.message
    );
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A postmaster that cannot be stopped keeps the lock.
#[tokio::test]
async fn a_postmaster_that_cannot_be_stopped_keeps_the_leader_lock() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-unstoppable");
    touch(&dir, "pg-ha-test.fast_works");
    touch(&dir, "pg-ha-test.start_hangs_early");
    let postmaster = spawn_late_postmaster(&dir, "30", true);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    reap_late_postmaster(postmaster);
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message.contains("could not be released"),
        "{}",
        resp.message
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn a_failed_renewal_before_the_stop_does_not_restart_postgresql() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-renew-before");
    dcs.fail_leader_writes();
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message
            .contains("Restart aborted: leader lock renewal failed")
    );
    // Fenced as at any lost renewal; never restarted.
    assert!(!stop_modes(&dir).contains(&"fast".to_string()));
    assert!(pg_ctl_calls(&dir).is_empty());
    assert!(!ha.is_leader());
    assert!(dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_renewal_before_the_stop_leaves_a_paused_node_untouched() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-renew-paused");
    ha.is_paused = true;
    dcs.fail_leader_writes();
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(stop_modes(&dir).is_empty());
    assert!(pg_ctl_calls(&dir).is_empty());
    assert!(!dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_renewal_between_stop_and_start_never_starts_postgresql() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-renew-between");
    touch(&dir, "pg-ha-test.fast_works");
    dcs.fail_renewals_from(2);
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message
            .contains("PostgreSQL was stopped but not started"),
        "{}",
        resp.message
    );
    assert_eq!(stop_modes(&dir), ["fast"]);
    assert!(pg_ctl_calls(&dir).is_empty(), "no start as a primary");
    // The next cycle releases the lock instead of starting under it.
    let _ = ha.handle_postgres_not_running().await;
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_renewal_after_the_start_fences_the_node() {
    let (mut ha, dir, tx, dcs) = restart_holder("rl-renew-after");
    touch(&dir, "pg-ha-test.fast_works");
    dcs.fail_renewals_from(3);
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(dir.join("standby.signal").exists());
    assert!(marker(&dir).unwrap().contains("leader lease expired"));
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A postmaster that never answers the stop is not escalated: the holder
/// stops renewing and the lock expires (unchanged rule).
#[tokio::test]
async fn an_unanswered_restart_stop_is_not_escalated() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, tx) =
        shutdown_test_ha("rl-silent", dcs.clone(), Some(FakeBin::PgCtlStopSilent), 1);
    ha.postgresql.set_stop_ack_timeout(Duration::from_secs(1));
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert_eq!(stop_modes(&dir), ["fast"]);
    assert!(ha.fenced_unconfirmed);
    let base = renewals(&dcs);
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(renewals(&dcs), base);
    let _ = std::fs::remove_dir_all(&dir);
}
