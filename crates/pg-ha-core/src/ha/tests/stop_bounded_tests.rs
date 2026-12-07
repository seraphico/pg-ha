//! A stop of a frozen postmaster (SIGSTOP, a hung VM) is bounded, and a fence
//! that cannot confirm the stop never renews the lock in this node's name.
//!
//! Real time, short bounds: the fake `pg_ctl` is a child process, and a paused
//! clock would jump over the bounds while it runs. The fixture's
//! `postmaster.pid` has no status line, so it never answers a stop request
//! (what a frozen postmaster looks like).
use super::*;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

/// Shortened `STOP_ACK_TIMEOUT` for these tests.
const ACK: Duration = Duration::from_secs(1);
/// Generous upper bound for one or two stops with `ACK`.
const BOUND: Duration = Duration::from_secs(6);

/// The lock holder (lease taken now, lock in the DCS in its name) whose
/// postmaster never answers a stop.
fn frozen_holder(label: &str, bin: FakeBin) -> (Ha, PathBuf, Arc<MockDcs>) {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.set_cluster(leader_cluster("test_node", "node2"));
    let (mut ha, dir, _tx) = shutdown_test_ha(label, dcs.clone(), Some(bin), 1);
    ha.postgresql.set_stop_ack_timeout(ACK);
    (ha, dir, dcs)
}

fn renewals(dcs: &MockDcs) -> usize {
    dcs.leader_renewals.load(SeqCst)
}

#[tokio::test]
async fn a_postmaster_that_never_answers_makes_the_stop_fail_within_the_bound() {
    let (mut ha, dir, _dcs) = frozen_holder("sb-silent", FakeBin::PgCtlStopSilent);
    let start = Instant::now();
    let result = ha.postgresql.stop("fast").await;
    assert!(result.is_err(), "an unanswered stop is not confirmed");
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert!(pid_file_exists(&dir));
    assert_eq!(stop_modes(&dir), ["fast"], "the signal was sent");
    assert_ne!(ha.postgresql.state(), PgState::Stopped);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_pg_ctl_that_never_returns_is_given_up_within_the_bound() {
    let (mut ha, dir, _dcs) = frozen_holder("sb-send-hangs", FakeBin::PgCtlStopSendHangs);
    let start = Instant::now();
    assert!(ha.postgresql.stop("fast").await.is_err());
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A healthy stop that outlasts the acknowledgement bound is not a failure.
#[tokio::test]
async fn a_slow_stop_of_an_answering_postmaster_still_succeeds() {
    let (mut ha, dir, _dcs) = frozen_holder("sb-slow", FakeBin::PgCtlStopSlowButAnswers);
    let start = Instant::now();
    ha.postgresql.stop("fast").await.expect("healthy slow stop");
    assert!(start.elapsed() > ACK * 2, "the stop took 2.5 s");
    assert!(!pid_file_exists(&dir));
    assert_eq!(ha.postgresql.state(), PgState::Stopped);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Full-size bounds, virtual time: nothing waits longer than 5 s for an
/// answer, 60 s (15 s for immediate) once the postmaster answered.
#[tokio::test(start_paused = true)]
async fn the_wait_bounds_are_5s_unanswered_60s_answered_15s_immediate() {
    let (ha, dir, _dcs) = frozen_holder("sb-limits", FakeBin::PgCtlStopSilent);
    let pg = &ha.postgresql;
    let unanswered = tokio::time::Instant::now();
    assert!(pg.wait_for_stop_for_test("fast").await.is_err());
    assert_eq!(unanswered.elapsed(), Duration::from_secs(5));
    std::fs::write(
        dir.join("postmaster.pid"),
        format!(
            "{}\n{}\n1\n5432\n/tmp\n*\n1\nstopping\n",
            std::process::id(),
            dir.display()
        ),
    )
    .unwrap();
    for (mode, secs) in [("fast", 60), ("immediate", 15)] {
        let answered = tokio::time::Instant::now();
        assert!(pg.wait_for_stop_for_test(mode).await.is_err());
        assert_eq!(answered.elapsed(), Duration::from_secs(secs), "{mode}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Demotion after a failed lock renewal: bounded, files written first, the
/// stop stays pending and the fence is unconfirmed.
#[tokio::test]
async fn demote_with_a_frozen_postmaster_returns_within_the_bound() {
    let (mut ha, dir, dcs) = frozen_holder("sb-demote", FakeBin::PgCtlStopSilent);
    dcs.fail_leader_writes();
    let start = Instant::now();
    let result = ha.process_healthy_cluster().await;
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.starts_with("demoted self")),
        "got: {result}"
    );
    assert_demoted_files(&dir, &ha, "demoted after losing the leader lock");
    assert_eq!(stop_modes(&dir), ["immediate"]);
    assert!(ha.stop_pending);
    assert!(ha.fenced_unconfirmed);
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The lease fence: bounded; afterwards the lock is still in the DCS in this
/// node's name, but the next cycle does not renew it, stops PostgreSQL again,
/// and renews nothing until the stop is confirmed.
#[tokio::test]
async fn an_unconfirmed_lease_fence_never_renews_the_lock() {
    let (mut ha, dir, dcs) = frozen_holder("sb-fence-norenew", FakeBin::PgCtlStopSilent);
    let start = Instant::now();
    let _ = ha.fence_for_lost_lease().await;
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert_demoted_files(&dir, &ha, LEASE_EXPIRED_REASON);
    assert!(ha.stop_pending && ha.fenced_unconfirmed);
    assert_eq!(ha.leader_lease, None);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert_eq!(renewals(&dcs), 0);

    // Still inside the TTL: the DCS view names this node.
    for round in 1..=3 {
        let result = ha.process_healthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Error(ref m) if m.contains("not renewed")),
            "got: {result}"
        );
        assert_eq!(renewals(&dcs), 0, "round {round}: the lock was renewed");
        assert!(!ha.is_leader());
        assert_eq!(ha.leader_lease, None);
        assert!(ha.stop_pending && ha.fenced_unconfirmed);
        assert_eq!(
            stop_modes(&dir).len(),
            1 + round,
            "every cycle tries the stop again"
        );
    }

    // The postmaster runs again and the retry is confirmed: the flag clears.
    std::fs::write(dir.join("pg-ha-test.stop_works"), "").unwrap();
    let _ = ha.process_healthy_cluster().await;
    assert!(!pid_file_exists(&dir));
    assert!(!ha.stop_pending && !ha.fenced_unconfirmed);
    assert_eq!(renewals(&dcs), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The DCS-error demotion is a lock-loss fence too.
#[tokio::test]
async fn an_unconfirmed_dcs_error_demotion_never_renews_the_lock() {
    let (mut ha, dir, dcs) = frozen_holder("sb-dcs-error", FakeBin::PgCtlStopSilent);
    let start = Instant::now();
    let _ = ha.handle_dcs_error().await;
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert!(ha.stop_pending && ha.fenced_unconfirmed);
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(renewals(&dcs), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Shutdown and switchover renewals go through `renew_held_lock`: it refuses
/// too while a fence is unconfirmed.
#[tokio::test]
async fn renew_held_lock_refuses_while_a_fence_is_unconfirmed() {
    let (mut ha, dir, dcs) = frozen_holder("sb-renew-held", FakeBin::PgCtlStopSilent);
    assert!(ha.renew_held_lock().await, "control: renews normally");
    let _ = ha.fence_for_lost_lease().await;
    let before = renewals(&dcs);
    assert!(!ha.renew_held_lock().await);
    assert_eq!(renewals(&dcs), before);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Switchover: the demotion stop is bounded; the lock is kept and renewed
/// (not a lost-lock fence), `stop_pending` is set, standby.signal is written.
#[tokio::test]
async fn switchover_with_a_frozen_postmaster_keeps_the_lock_and_returns_in_time() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        "sb-switchover",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlStopSilent)),
    );
    ha.postgresql.set_stop_ack_timeout(ACK);
    let _ = std::fs::remove_file(dir.join(STOP_MODES));
    preset_auto_conf(&dir, "old");
    ha.is_leader = true;
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: Some(Leader {
            name: "node1".into(),
            version: 1,
        }),
        members: vec![
            member_at("node1", "host=node1 port=5432"),
            member_at("node2", "host=node2 port=5432"),
        ],
        ..Default::default()
    };
    dcs.mirror_cluster(&ha.cluster);
    let start = Instant::now();
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Switchover {
            leader: Some("node1".into()),
            candidate: Some("node2".into()),
            scheduled_at: None,
        },
    )
    .await;
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message
            .starts_with("Switchover initiated, but stopping PostgreSQL failed"),
        "{}",
        resp.message
    );
    assert!(dir.join("standby.signal").exists());
    assert!(ha.stop_pending);
    assert!(!ha.fenced_unconfirmed, "the lock is kept on purpose");
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node1"));
    // The holder keeps renewing and retrying (unchanged).
    let renewed = renewals(&dcs);
    let result = ha.process_healthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("stop is still pending")),
        "got: {result}"
    );
    assert_eq!(renewals(&dcs), renewed + 1);
    assert!(ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Graceful shutdown with a frozen postmaster: both stops are bounded, pg-ha
/// keeps running with the lock, and the HA loop keeps renewing it.
#[tokio::test]
async fn graceful_shutdown_with_a_frozen_postmaster_keeps_the_lock_and_renewing() {
    let (mut ha, dir, dcs) = frozen_holder("sb-shutdown", FakeBin::PgCtlStopSilent);
    let start = Instant::now();
    let outcome = ha.graceful_shutdown(Duration::ZERO).await;
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert_eq!(outcome, ShutdownOutcome::KeepRunning);
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(ha.stop_pending);
    assert!(!ha.fenced_unconfirmed, "no lock-loss fence happened");
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let renewed = renewals(&dcs);
    let result = ha.process_healthy_cluster().await;
    assert!(matches!(result, CycleResult::Error(_)), "got: {result}");
    assert_eq!(renewals(&dcs), renewed + 1, "the holder keeps renewing");
    assert!(ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

/// An election-side fence of a primary left over from a failed stop is
/// bounded, never campaigns, and stays pending.
#[tokio::test]
async fn election_fence_with_a_frozen_postmaster_returns_in_time_and_does_not_campaign() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "test_node",
        "sb-election",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlStopSilent)),
    );
    ha.postgresql.set_stop_ack_timeout(ACK);
    let _ = std::fs::remove_file(dir.join(STOP_MODES));
    ha.stop_pending = true;
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: None,
        members: vec![running_member("test_node", 1)],
        ..Default::default()
    };
    let start = Instant::now();
    let result = ha.process_unhealthy_cluster().await;
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs), None, "must not campaign");
    assert!(ha.stop_pending);
    assert!(dir.join("standby.signal").is_file());
    assert!(marker(&dir).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}
