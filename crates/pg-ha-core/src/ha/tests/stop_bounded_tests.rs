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
    let (mut ha, dir, _dcs) = frozen_holder("sb-limits", FakeBin::PgCtlStopSilent);
    let pg = &mut ha.postgresql;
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

/// A holder (this node, lock in its name, lease valid) whose switchover
/// demotion is about to run, with the given fake pg_ctl.
fn switchover_holder(label: &str, bin: FakeBin) -> (Ha, PathBuf, CommandSender, Arc<MockDcs>) {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        label,
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(bin)),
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
    ha.extend_leader_lease(LeaseAnchor::now());
    (ha, dir, tx, dcs)
}
async fn switchover_to_node2(ha: &mut Ha, tx: &CommandSender) -> CommandResponse {
    send_cmd(
        ha,
        tx,
        ManagementCommand::Switchover {
            leader: Some("node1".into()),
            candidate: Some("node2".into()),
            scheduled_at: None,
        },
    )
    .await
}
/// The lock times out in the DCS (nobody renewed it); `ha` reads it again.
fn expire_lock(ha: &mut Ha, dcs: &MockDcs) {
    *dcs.leader_held_by.lock().unwrap() = None;
    ha.cluster = Cluster {
        leader: None,
        ..ha.cluster.clone()
    };
    dcs.mirror_cluster(&ha.cluster);
}
/// Switchover: the demotion stop is bounded and its signal is delivered, but
/// the postmaster never answers. standby.signal is written, `stop_pending`
/// is set, and the holder stops renewing the lock (it expires on its own);
/// it keeps retrying the stop every cycle, in immediate mode.
#[tokio::test]
async fn an_unanswered_switchover_stop_stops_renewing_the_lock_and_returns_in_time() {
    let (mut ha, dir, tx, dcs) = switchover_holder("sb-switchover", FakeBin::PgCtlStopSilent);
    let start = Instant::now();
    let resp = switchover_to_node2(&mut ha, &tx).await;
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
    assert!(ha.fenced_unconfirmed, "an unanswered stop fences the lock");
    let base = renewals(&dcs);
    // No cycle renews the lock; each one stops PostgreSQL again.
    for round in 1..=3 {
        let result = ha.process_healthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Error(ref m) if m.contains("not renewed")),
            "got: {result}"
        );
        assert_eq!(renewals(&dcs), base, "round {round}: the lock was renewed");
        assert!(!ha.is_leader());
        assert_eq!(ha.leader_lease, None);
        assert!(ha.stop_pending && ha.fenced_unconfirmed);
        let modes = stop_modes(&dir);
        assert_eq!(modes.len(), 1 + round, "every cycle tries the stop again");
        assert_eq!(modes.last().map(String::as_str), Some("immediate"));
    }
    // The lock expires; this node does not take it back, and keeps stopping.
    expire_lock(&mut ha, &dcs);
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs), None, "must not campaign");
    // The postmaster runs again and the stop is confirmed: back to normal.
    std::fs::write(dir.join("pg-ha-test.stop_works"), "").unwrap();
    let _ = ha.process_unhealthy_cluster().await;
    assert!(!pid_file_exists(&dir));
    assert!(!ha.stop_pending && !ha.fenced_unconfirmed);
    let _ = std::fs::remove_dir_all(&dir);
}
/// Negative control: the postmaster answered (`stopping`) and the stop is
/// merely slow. Switchover relies on the lock being held until the old
/// primary has stopped, so the holder keeps renewing every cycle, until the
/// stop completes.
#[tokio::test]
async fn an_answered_slow_switchover_stop_keeps_renewing_until_it_completes() {
    let (mut ha, dir, tx, dcs) =
        switchover_holder("sb-answered", FakeBin::PgCtlStopAnswersNeverFinishes);
    ha.postgresql.set_stop_wait_timeout(ACK);
    let resp = switchover_to_node2(&mut ha, &tx).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(ha.stop_pending);
    assert!(!ha.postgresql.last_stop_unacknowledged());
    assert!(!ha.fenced_unconfirmed, "answered: the lock is kept");
    assert!(ha.is_leader());
    let base = renewals(&dcs);
    for round in 1..=3 {
        let result = ha.process_healthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Error(ref m) if m.contains("stop is still pending")),
            "got: {result}"
        );
        assert_eq!(renewals(&dcs), base + round, "round {round}: renewed once");
        assert!(ha.is_leader() && !ha.fenced_unconfirmed);
    }
    // The stop completes: nothing is pending any more.
    std::fs::remove_file(dir.join("postmaster.pid")).unwrap();
    let _ = ha.process_healthy_cluster().await;
    assert!(!ha.fenced_unconfirmed);
    let _ = std::fs::remove_dir_all(&dir);
}
/// Negative control: `pg_ctl` itself fails (the signal was not sent;
/// PostgreSQL may be serving). The holder keeps the lock and keeps renewing.
#[tokio::test]
async fn a_failed_pg_ctl_in_a_switchover_keeps_the_lock_and_renewing() {
    let (mut ha, dir, tx, dcs) = switchover_holder("sb-pgctl-fails", FakeBin::PgCtlStopFails);
    let resp = switchover_to_node2(&mut ha, &tx).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(ha.stop_pending);
    assert!(!ha.postgresql.last_stop_unacknowledged());
    assert!(!ha.fenced_unconfirmed);
    let base = renewals(&dcs);
    for round in 1..=2 {
        let _ = ha.process_healthy_cluster().await;
        assert_eq!(renewals(&dcs), base + round);
        assert!(ha.is_leader() && !ha.fenced_unconfirmed);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
/// Pause mode keeps renewing (W1): an unanswered stop does not fence the lock.
#[tokio::test]
async fn an_unanswered_stop_in_pause_mode_keeps_renewing() {
    let (mut ha, dir, tx, dcs) = switchover_holder("sb-paused", FakeBin::PgCtlStopSilent);
    ha.is_paused = true;
    let resp = switchover_to_node2(&mut ha, &tx).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(ha.stop_pending);
    assert!(ha.postgresql.last_stop_unacknowledged());
    assert!(!ha.fenced_unconfirmed);
    let base = renewals(&dcs);
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(renewals(&dcs), base + 1);
    assert!(ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}
/// A restart of the lock holder (lock kept, no standby.signal): its stop gets
/// no answer. The holder stops renewing at once, not one cycle later.
#[tokio::test]
async fn an_unanswered_restart_stop_stops_renewing_the_lock() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, tx) =
        shutdown_test_ha("sb-restart", dcs.clone(), Some(FakeBin::PgCtlStopSilent), 1);
    ha.postgresql.set_stop_ack_timeout(ACK);
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(ha.stop_pending);
    assert!(ha.fenced_unconfirmed);
    // The one renewal before the stop; none after the unanswered stop.
    let base = renewals(&dcs);
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(renewals(&dcs), base);
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}
/// The recording on `Postgresql`: set only by an unanswered stop, cleared by
/// the next stop of any outcome.
#[tokio::test]
async fn only_an_unanswered_stop_is_recorded_as_unacknowledged() {
    let (mut ha, dir, _dcs) = frozen_holder("sb-record", FakeBin::PgCtlStopSilent);
    assert!(!ha.postgresql.last_stop_unacknowledged());
    assert!(ha.postgresql.stop("fast").await.is_err());
    assert!(ha.postgresql.last_stop_unacknowledged());
    // Answered and stuck: not unacknowledged (and the flag is cleared).
    std::fs::write(
        dir.join("postmaster.pid"),
        format!(
            "{}\n{}\n1\n5432\n/tmp\n*\n1\nstopping\n",
            std::process::id(),
            dir.display()
        ),
    )
    .unwrap();
    ha.postgresql.set_stop_wait_timeout(ACK);
    assert!(ha.postgresql.stop("fast").await.is_err());
    assert!(!ha.postgresql.last_stop_unacknowledged());
    let _ = std::fs::remove_dir_all(&dir);
    // pg_ctl failing and pg_ctl not returning: not unacknowledged.
    for bin in [FakeBin::PgCtlStopFails, FakeBin::PgCtlStopSendHangs] {
        let (mut ha, dir, _dcs) = frozen_holder("sb-record-ctl", bin);
        assert!(ha.postgresql.stop("fast").await.is_err());
        assert!(!ha.postgresql.last_stop_unacknowledged());
        let _ = std::fs::remove_dir_all(&dir);
    }
    // A confirmed stop clears an earlier unanswered one.
    let (mut ha, dir, _dcs) = frozen_holder("sb-record-ok", FakeBin::PgCtlStopSilent);
    assert!(ha.postgresql.stop("fast").await.is_err());
    assert!(ha.postgresql.last_stop_unacknowledged());
    std::fs::write(dir.join("pg-ha-test.stop_works"), "").unwrap();
    ha.postgresql.stop("fast").await.expect("confirmed");
    assert!(!ha.postgresql.last_stop_unacknowledged());
    let _ = std::fs::remove_dir_all(&dir);
}
/// Graceful shutdown with a postmaster that never answers: both stops are
/// bounded and pg-ha keeps running, but the lock is no longer renewed: it
/// expires, so another node can take over instead of waiting for the
/// service manager's stop timeout.
#[tokio::test]
async fn an_unanswered_shutdown_stop_stops_renewing_the_lock() {
    let (mut ha, dir, dcs) = frozen_holder("sb-shutdown", FakeBin::PgCtlStopSilent);
    let start = Instant::now();
    let outcome = ha.graceful_shutdown(Duration::ZERO).await;
    assert!(start.elapsed() < BOUND, "{:?}", start.elapsed());
    assert_eq!(outcome, ShutdownOutcome::KeepRunning);
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(ha.stop_pending);
    assert!(ha.fenced_unconfirmed);
    let renewed = renewals(&dcs);
    for round in 1..=2 {
        let result = ha.process_healthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Error(ref m) if m.contains("not renewed")),
            "got: {result}"
        );
        assert_eq!(
            renewals(&dcs),
            renewed,
            "round {round}: the lock was renewed"
        );
        assert!(!ha.is_leader());
        assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::KeepRunning);
    }
    // The postmaster runs again and the stop is confirmed: the shutdown ends.
    std::fs::write(dir.join("pg-ha-test.stop_works"), "").unwrap();
    let _ = ha.process_healthy_cluster().await;
    assert!(!pid_file_exists(&dir));
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::Released);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A holder in recovery (a promotion pending, so it may not be left
/// running) takes the direct immediate stop in the shutdown; an unanswered
/// stop there also stops the renewals.
#[tokio::test]
async fn an_unanswered_shutdown_stop_of_a_recovering_holder_stops_renewing_the_lock() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "sb-shutdown-rec",
        dcs.clone(),
        Some(FakeBin::PgCtlStopSilent),
        1,
    );
    ha.postgresql.set_stop_ack_timeout(ACK);
    ha.postgresql.set_observed_in_recovery(Some(true));
    assert!(ha.stop_observed_postgres_for_shutdown().await.is_err());
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(ha.stop_pending && ha.fenced_unconfirmed);
    let base = renewals(&dcs);
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(renewals(&dcs), base);
    let _ = std::fs::remove_dir_all(&dir);
}
/// Negative controls for the shutdown: a postmaster that answered and is
/// stuck, and a `pg_ctl` that fails, keep the lock and keep renewing it.
#[tokio::test]
async fn an_answered_or_failed_shutdown_stop_keeps_the_lock_and_renewing() {
    for (label, bin) in [
        (
            "sb-shutdown-answered",
            FakeBin::PgCtlStopAnswersNeverFinishes,
        ),
        ("sb-shutdown-pgctl", FakeBin::PgCtlStopFails),
    ] {
        let (mut ha, dir, dcs) = frozen_holder(label, bin);
        ha.postgresql.set_stop_wait_timeout(ACK);
        let outcome = ha.graceful_shutdown(Duration::ZERO).await;
        assert_eq!(outcome, ShutdownOutcome::KeepRunning, "{label}");
        assert!(ha.stop_pending, "{label}");
        assert!(!ha.fenced_unconfirmed, "{label}: no fence");
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        let renewed = renewals(&dcs);
        let _ = ha.process_healthy_cluster().await;
        assert_eq!(renewals(&dcs), renewed + 1, "{label}: the holder renews");
        assert!(ha.is_leader(), "{label}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
/// A switchover that named `node2` failed on the old primary `node1` (its
/// stop is unanswered), and the lock has expired: the former leader and the
/// failover key are all that is left. `node` wakes up in that election.
async fn election_after_failed_switchover(
    node: &str,
    label: &str,
    node2_state: MemberState,
) -> (Ha, PathBuf, Arc<MockDcs>, CycleResult) {
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) = identity_test_ha(node, label, dcs.clone(), Some(true), true);
    let mut node2 = member_with_tl("node2", 500, 2);
    node2.state = node2_state;
    ha.cluster = Cluster {
        leader: None,
        timeline: rec(2),
        failover: Some(Failover {
            leader: Some("node1".into()),
            candidate: Some("node2".into()),
            scheduled_at: None,
        }),
        members: vec![
            member_with_tl("node1", 900, 2),
            node2,
            member_with_tl("node3", 500, 2),
        ],
        ..Default::default()
    };
    let result = ha.process_unhealthy_cluster().await;
    (ha, dir, dcs, result)
}
/// After the lock of the failed switchover expired, the named candidate
/// takes over when it is online, and the other standby waits for it.
#[tokio::test]
async fn after_the_lock_expires_the_online_candidate_takes_over() {
    let (ha, dir, dcs, _) =
        election_after_failed_switchover("node2", "sb-cand-online", MemberState::Running).await;
    assert!(ha.is_leader());
    assert!(lock_held_by(&dcs).is_some());
    let _ = std::fs::remove_dir_all(&dir);
    let (ha, dir, dcs, result) =
        election_after_failed_switchover("node3", "sb-cand-online-peer", MemberState::Running)
            .await;
    assert!(!ha.is_leader());
    assert_eq!(lock_held_by(&dcs), None);
    assert_eq!(
        follower_msg(&result),
        "deferring to designated candidate (node2)"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
/// When the named candidate is not online, the election is not stuck: the
/// other standby takes over (the old primary, still stopping, is excluded).
#[tokio::test]
async fn after_the_lock_expires_another_standby_takes_over_when_the_candidate_is_offline() {
    let (ha, dir, dcs, result) =
        election_after_failed_switchover("node3", "sb-cand-offline", MemberState::Stopped).await;
    assert!(ha.is_leader(), "{result}");
    assert!(lock_held_by(&dcs).is_some());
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

/// `stop_bounded` gives up after the wait it is given once the postmaster
/// answered, and that is not an unanswered stop.
#[tokio::test]
async fn stop_bounded_gives_up_after_the_answered_wait_it_is_given() {
    let (mut ha, dir, _dcs) = frozen_holder("sb-bounded", FakeBin::PgCtlStopAnswersNeverFinishes);
    let start = Instant::now();
    let result = ha.postgresql.stop_bounded("fast", ACK).await;
    assert!(result.is_err());
    assert!(
        start.elapsed() >= ACK && start.elapsed() < BOUND,
        "{:?}",
        start.elapsed()
    );
    assert!(!ha.postgresql.last_stop_unacknowledged());
    assert!(pid_file_exists(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}
