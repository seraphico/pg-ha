//! Tests grouped by theme; shared fixtures live in `tests/mod.rs`.
use super::*;
#[tokio::test]
async fn test_rejoin_unclean_target_runs_single_user_then_pg_rewind() {
    for (i, state) in ["in production", "in crash recovery"]
        .into_iter()
        .enumerate()
    {
        let (mut ha, dir, _tx) = unclean_target_ha(
            &format!("clean-shutdown-ok{i}"),
            FakeBin::UncleanTarget,
            state,
        );
        std::fs::write(dir.join("recovery.signal"), "r").unwrap();

        let result = ha.rejoin_as_replica("node1").await;

        assert_eq!(
            rewind_fake_calls(&dir),
            [
                "controldata".to_string(),
                rewind_single_user_cmd(&dir),
                "controldata".to_string(),
                "pg_rewind".to_string(),
                "controldata".to_string(),
            ],
            "{state}: state, single-user run, state again, pg_rewind, start"
        );
        assert!(rewind_called(&dir), "{state}");
        assert_eq!(
            marker(&dir),
            None,
            "{state}: marker removed after pg_rewind"
        );
        // The start after the rewind fails here (no pg_ctl): the old hold-on-start path.
        let hold =
            std::fs::read_to_string(state_of(&dir).join(REWIND_HOLD_FILE)).expect("hold file");
        assert!(
            hold.starts_with("Starting PostgreSQL after pg_rewind failed"),
            "{state}: {hold} / {result}"
        );
        assert!(dir.join("standby.signal").is_file(), "{state}");
        assert_eq!(
            std::fs::read_to_string(dir.join("recovery.signal")).unwrap(),
            "r",
            "{state}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn test_start_fail_count_with_unclean_target_rewinds_after_single_user() {
    // A former primary (`in production`): single-user crash recovery on its own timeline, then pg_rewind.
    let (mut ha, dir, _tx) = unclean_target_ha(
        "clean-shutdown-fail-count",
        FakeBin::UncleanTarget,
        "in production",
    );
    ha.start_fail_count = 3;
    let _ = ha.handle_postgres_not_running().await;
    assert_eq!(
        rewind_fake_calls(&dir),
        [
            "controldata".to_string(),
            rewind_single_user_cmd(&dir),
            "controldata".to_string(),
            "pg_rewind".to_string(),
            "controldata".to_string(),
        ]
    );
    assert!(rewind_called(&dir));
    assert!(dir.join("standby.signal").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn test_standby_in_archive_recovery_is_held_not_crash_recovered() {
    // A standby that fails to start three times must keep its WAL a prefix of the primary's:
    // no single-user crash recovery (it would write a checkpoint on the same timeline), no pg_rewind.
    for via_start_failures in [false, true] {
        let (mut ha, dir, _tx) = unclean_target_ha(
            &format!("archive-recovery-held{via_start_failures}"),
            FakeBin::UncleanTarget,
            "in archive recovery",
        );
        std::fs::write(dir.join("recovery.signal"), "r").unwrap();
        if via_start_failures {
            ha.start_fail_count = 3;
            let _ = ha.handle_postgres_not_running().await;
        } else {
            let result = ha.rejoin_as_replica("node1").await;
            assert!(
                matches!(result, CycleResult::Error(ref m) if m == HOLD_RESULT),
                "{result}"
            );
        }
        assert_eq!(rewind_fake_calls(&dir), ["controldata".to_string()]);
        assert!(!rewind_called(&dir));
        let hold =
            std::fs::read_to_string(state_of(&dir).join(REWIND_HOLD_FILE)).expect("hold file");
        assert!(
            hold.starts_with("Clean shutdown before pg_rewind failed: ")
                && hold.contains("in archive recovery"),
            "{hold}"
        );
        assert!(ha.rewind_hold && ha.rewind_hold_persisted);
        assert!(dir.join("PG_VERSION").exists(), "data directory kept");
        assert!(dir.join("standby.signal").is_file());
        assert_eq!(
            std::fs::read_to_string(dir.join("recovery.signal")).unwrap(),
            "r"
        );
        assert_eq!(ha.postgresql().state(), PgState::Unknown, "not started");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
#[tokio::test]
async fn test_standby_in_archive_recovery_is_recloned_when_enabled() {
    let (mut ha, dir, _tx) = unclean_target_ha(
        "archive-recovery-rebuild",
        FakeBin::UncleanTarget,
        "in archive recovery",
    );
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;
    let result = ha.rejoin_as_replica("node1").await;
    assert!(
        is_error_starting(&result, "Rejoin failed: clean shutdown=")
            && matches!(result, CycleResult::Error(ref m) if m.contains(", basebackup=")),
        "{result}"
    );
    assert!(!dir.join("PG_VERSION").exists(), "data directory emptied");
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    assert!(!rewind_called(&dir), "no pg_rewind");
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn test_rejoin_clean_target_skips_single_user() {
    for (i, state) in ["shut down", "shut down in recovery"]
        .into_iter()
        .enumerate()
    {
        let (mut ha, dir, _tx) = unclean_target_ha(
            &format!("clean-shutdown-clean{i}"),
            FakeBin::UncleanTarget,
            state,
        );

        let _ = ha.rejoin_as_replica("node1").await;

        assert_eq!(
            rewind_fake_calls(&dir),
            [
                "controldata".to_string(),
                "pg_rewind".to_string(),
                // The start after the rewind reads the required parameters.
                "controldata".to_string(),
            ],
            "{state}: no single-user run on a clean target"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn test_rejoin_single_user_failure_holds_like_a_rewind_failure() {
    let (mut ha, dir, _tx) = unclean_target_ha(
        "clean-shutdown-hold",
        FakeBin::UncleanTargetSingleUserFails,
        "in production",
    );

    let result = ha.rejoin_as_replica("node1").await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m == HOLD_RESULT),
        "{result}"
    );
    assert_eq!(
        rewind_fake_calls(&dir),
        ["controldata".to_string(), rewind_single_user_cmd(&dir)],
        "pg_rewind is not run after a failed clean-shutdown step"
    );
    assert!(!rewind_called(&dir));
    let hold = std::fs::read_to_string(state_of(&dir).join(REWIND_HOLD_FILE)).expect("hold file");
    assert!(
        hold.starts_with("Clean shutdown before pg_rewind failed: ")
            && hold.contains("PANIC:  could not locate a valid checkpoint record"),
        "{hold}"
    );
    assert!(ha.rewind_hold && ha.rewind_hold_persisted);
    assert!(marker(&dir).is_some(), "marker kept");
    assert!(dir.join("PG_VERSION").exists(), "data directory kept");
    assert!(dir.join("standby.signal").is_file(), "signal restored");
    assert_eq!(ha.postgresql().state(), PgState::Unknown, "not started");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rejoin_single_user_failure_rebuilds_when_enabled() {
    let (mut ha, dir, _tx) = unclean_target_ha(
        "clean-shutdown-rebuild",
        FakeBin::UncleanTargetSingleUserFails,
        "in production",
    );
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;

    let result = ha.rejoin_as_replica("node1").await;

    assert!(
        is_error_starting(&result, "Rejoin failed: clean shutdown=")
            && matches!(result, CycleResult::Error(ref m) if m.contains(", basebackup=")),
        "{result}"
    );
    assert!(!dir.join("PG_VERSION").exists(), "data directory emptied");
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_held_node_is_not_started() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-held-not-started", FakeBin::RewindOk);
    put_hold(&dir);

    let result = ha.handle_postgres_not_running().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m == HOLD_RESULT),
        "{result}"
    );
    assert_not_started(&ha);
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_hold_survives_agent_restart() {
    let (ha, dir, _tx) = rewind_test_ha("c5-hold-restart", FakeBin::RewindOk);
    put_hold(&dir);
    let config = ha.config.clone();
    drop(ha);

    // A new agent: the in-memory hold flags start out false.
    let pg = Postgresql::new(config.postgresql.clone());
    let (mut ha, _tx2) = Ha::new(config, Arc::new(MockDcs::with_leader("node1")), pg);
    ha.cluster = ready_cluster();
    assert!(!ha.rewind_hold);

    let result = ha.handle_postgres_not_running().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m == HOLD_RESULT),
        "{result}"
    );
    assert_not_started(&ha);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_deleting_hold_file_allows_one_retry() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-hold-retry", FakeBin::RewindFail);
    let _ = ha.rejoin_as_replica("node1").await;
    assert!(state_of(&dir).join(REWIND_HOLD_FILE).is_file());

    std::fs::remove_file(state_of(&dir).join(REWIND_HOLD_FILE)).unwrap();
    // (a) the operator released the hold
    assert!(!ha.refresh_rewind_hold());
    assert!(!ha.rewind_hold);
    // (b) started again as a standby
    let _ = ha.handle_postgres_not_running().await;
    assert_eq!(ha.postgresql().state(), PgState::Starting);
    // (c) one more pg_rewind, which fails and holds again
    std::fs::remove_file(dir.join("pg-ha-test.rewind_called")).unwrap();
    let result = ha.rejoin_as_replica("node1").await;
    assert!(rewind_called(&dir), "pg_rewind ran again");
    assert!(state_of(&dir).join(REWIND_HOLD_FILE).is_file(), "{result}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_hold_file_write_failure_keeps_memory_hold() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-hold-eisdir", FakeBin::RewindFail);
    std::fs::create_dir(state_of(&dir).join(REWIND_HOLD_FILE)).unwrap();

    let result = ha.rejoin_as_replica("node1").await;

    assert!(rewind_called(&dir), "a directory is not a hold file");
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("operator action required")),
        "{result}"
    );
    assert!(ha.rewind_hold && !ha.rewind_hold_persisted);
    assert!(dir.join("PG_VERSION").exists());
    std::fs::remove_dir(state_of(&dir).join(REWIND_HOLD_FILE)).unwrap();
    assert!(ha.refresh_rewind_hold(), "the in-memory hold stays");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_held_node_rebuilds_when_enabled_and_leader_ready() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-held-rebuild", FakeBin::RewindFail);
    put_hold(&dir);
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;

    let result = ha.handle_postgres_not_running().await;

    assert!(
        is_error_starting(&result, "Rejoin failed: rewind="),
        "{result}"
    );
    assert!(!dir.join("PG_VERSION").exists(), "data directory emptied");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_held_node_waits_when_enabled_and_leader_not_ready() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-held-wait", FakeBin::RewindFail);
    put_hold(&dir);
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;
    ha.cluster = unlocked(
        vec![running_member("node1", 100), running_member("node2", 50)],
        None,
    );

    let result = ha.handle_postgres_not_running().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m == "rewind hold: waiting for a leader running as a primary to rebuild from"),
        "{result}"
    );
    assert_not_started(&ha);
    assert!(!rewind_called(&dir));
    assert!(dir.join("PG_VERSION").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_hold_gate_in_rejoin_stops_running_pg() {
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-hold-gate",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    put_hold(&dir);
    ha.cluster = ready_cluster();

    let result = ha.rejoin_as_replica("node1").await;

    assert!(
        is_error_starting(&result, "rewind hold: stop failed"),
        "{result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_held_node_started_manually_is_stopped_before_election() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) =
        identity_test_ha("node2", "c5-held-election", dcs.clone(), Some(true), true);
    put_hold(&dir);
    put_marker(&dir);
    ha.cluster = unlocked(vec![running_member("node2", 100)], None);

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        is_error_starting(&result, "rewind hold: stop failed"),
        "{result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert_eq!(lock_held_by(&dcs), None);
    assert!(!ha.stop_pending, "a standby is stopped directly");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_held_node_started_manually_is_stopped_when_following() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c5-held-follow",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
    );
    put_hold(&dir);
    ha.cluster = ready_cluster();

    let result = ha.process_healthy_cluster().await;

    assert!(
        is_error_starting(&result, "rewind hold: stop failed"),
        "{result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_held_primary_started_manually_is_fenced() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) =
        identity_test_ha("node2", "c5-held-primary", dcs.clone(), Some(false), false);
    put_hold(&dir);
    ha.cluster = unlocked(vec![running_member("node2", 100)], None);

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        is_error_starting(&result, "rewind hold: stop failed"),
        "{result}"
    );
    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("held after a pg_rewind failure"), "{m}");
    assert!(ha.stop_pending);
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_held_node_already_stopped_reports_hold() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-held-stopped", FakeBin::RewindOk);
    put_hold(&dir);

    let result = ha.rejoin_as_replica("node1").await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m == HOLD_RESULT),
        "{result}"
    );
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_reinitialize_clears_hold() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-reinit-hold",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    put_hold(&dir);
    ha.rewind_hold = true;
    ha.rewind_hold_persisted = true;
    ha.is_leader = false;

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Reinitialize).await;

    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    assert!(!ha.rewind_hold);
    assert!(!ha.refresh_rewind_hold());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_restart_rejected_while_held() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-restart-held",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        None,
    );
    put_hold(&dir);

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Rejected);
    assert_eq!(
        resp.message,
        "PostgreSQL is held after a pg_rewind failure; use POST /reinitialize (see the ERROR log)"
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "not stopped"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_hold_message_is_rate_limited() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-hold-rate", FakeBin::RewindOk);
    put_hold(&dir);
    assert!(ha.refresh_rewind_hold());

    let _ = ha.report_rewind_hold().await;
    let first = ha.rewind_hold_logged_at.expect("logged");
    let _ = ha.report_rewind_hold().await;

    assert_eq!(ha.rewind_hold_logged_at, Some(first), "not logged again");
    let _ = std::fs::remove_dir_all(&dir);
}

/// CHECKPOINT never answers (a PostgreSQL that accepts the connection and
/// says nothing). It is dropped after its own bound, which never exceeds the
/// drain budget (here 1 s), and the shutdown goes on with the stop instead of
/// waiting for the 25 s lease (the stop's own recovery observation against the
/// silent server takes its usual 5 s). Real time: the fake `pg_ctl` is a child
/// process.
#[tokio::test]
async fn test_graceful_shutdown_drops_a_checkpoint_that_never_answers() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let port = silent_pg_port().await;
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "shutdown-slow-checkpoint",
        dcs.clone(),
        Some(FakeBin::PgCtlStopOk),
        port,
    );
    ha.config.shutdown.drain_timeout_secs = 1;
    assert_eq!(ha.checkpoint_limit(), std::time::Duration::from_secs(1));
    let start = std::time::Instant::now();
    let outcome = ha.graceful_shutdown(std::time::Duration::ZERO).await;
    let elapsed = start.elapsed();
    assert_eq!(outcome, ShutdownOutcome::Released);
    assert!(
        elapsed >= std::time::Duration::from_secs(1)
            && elapsed < std::time::Duration::from_secs(20),
        "{elapsed:?}"
    );
    assert!(!pid_file_exists(&dir), "stopped");
    assert_eq!(lock_held_by(&dcs), None, "lock released after the stop");
    let _ = std::fs::remove_dir_all(&dir);
}
/// The CHECKPOINT bound is the smaller of its own limit and the drain budget.
#[test]
fn test_checkpoint_limit_never_exceeds_the_drain_budget() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = shutdown_test_ha("shutdown-ckpt-limit", dcs, None, 1);
    ha.config.shutdown.drain_timeout_secs = 600;
    assert_eq!(ha.checkpoint_limit(), std::time::Duration::from_secs(30));
    ha.config.shutdown.drain_timeout_secs = 12;
    assert_eq!(ha.checkpoint_limit(), std::time::Duration::from_secs(12));
    ha.config.shutdown.drain_timeout_secs = 0;
    assert_eq!(ha.checkpoint_limit(), std::time::Duration::ZERO);
    let _ = std::fs::remove_dir_all(&dir);
}
/// Decision 1: `pg_ctl stop -m fast` hangs past the lease (2 s here):
/// fenced with `-m immediate`, lock kept. Real time: the stop is a child
/// process, and a paused clock would jump to the deadline while waiting
/// on it.
#[tokio::test]
async fn test_graceful_shutdown_fences_when_fast_stop_outlasts_the_lease() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.lock_ttl.store(3, std::sync::atomic::Ordering::SeqCst);
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "shutdown-slow-stop",
        dcs.clone(),
        Some(FakeBin::PgCtlFastStopHangs),
        1,
    );
    ha.config.watchdog.safety_margin = 1;
    ha.extend_leader_lease(LeaseAnchor::now());
    let start = std::time::Instant::now();

    let outcome = ha.graceful_shutdown(std::time::Duration::ZERO).await;

    assert_eq!(outcome, ShutdownOutcome::Fenced);
    let elapsed = start.elapsed();
    assert!(elapsed < std::time::Duration::from_secs(6), "{elapsed:?}");
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert_demoted_files(&dir, &ha, LEASE_EXPIRED_REASON);
    assert!(!pid_file_exists(&dir));
    assert!(!ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Decision 2: the fast stop fails, the immediate retry stops
/// PostgreSQL, then the lock is released.
#[tokio::test]
async fn test_graceful_shutdown_retries_immediate_after_failed_fast_stop() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "shutdown-fast-fails",
        dcs.clone(),
        Some(FakeBin::PgCtlFastStopFails),
        1,
    );

    let outcome = ha.graceful_shutdown(std::time::Duration::ZERO).await;

    assert_eq!(outcome, ShutdownOutcome::Released);
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(!pid_file_exists(&dir));
    assert!(!ha.stop_pending);
    assert_eq!(lock_held_by(&dcs), None);
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("stopped by graceful shutdown"), "{m}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Decision 3: both stops fail. The shutdown reports KeepRunning and
/// keeps the lock; the HA loop keeps renewing it and retries the stop,
/// never deletes the lock unchecked or starts PostgreSQL, and the
/// shutdown finishes once PostgreSQL is stopped by hand.
#[tokio::test]
async fn test_graceful_shutdown_keeps_running_when_both_stops_fail() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "shutdown-stop-fails",
        dcs.clone(),
        Some(FakeBin::PgCtlStopFails),
        1,
    );

    let outcome = ha.graceful_shutdown(std::time::Duration::ZERO).await;

    assert_eq!(outcome, ShutdownOutcome::KeepRunning);
    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(pid_file_exists(&dir));
    assert!(ha.postgresql().is_running());
    assert!(ha.stop_pending);
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::KeepRunning);

    // The keep-running loop: renew, then retry the stop.
    let result = ha.run_cycle_bounded().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("stop is still pending")),
        "got: {result}"
    );
    assert_eq!(stop_modes(&dir), ["fast", "immediate", "fast"]);
    assert!(ha.is_leader());
    assert!(ha.leader_lease.is_some(), "renewed");
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::KeepRunning);

    // The operator stopped PostgreSQL: the cycle neither deletes the lock
    // nor starts PostgreSQL; the shutdown then releases the lock.
    std::fs::remove_file(dir.join("postmaster.pid")).unwrap();
    let result = ha.run_cycle_bounded().await;
    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.contains("graceful shutdown")),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert_ne!(ha.postgresql().state(), PgState::Starting, "not started");
    assert!(!ha.stop_pending);
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::Released);
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Decision 3, lock holder in recovery (standby.signal, e.g. a promote
/// that failed or was cut off by the signal): both stops fail, so pg-ha
/// keeps running with the lock; the next cycle renews and stops it again
/// instead of promoting it, and nothing releases the lock.
#[tokio::test]
async fn test_graceful_shutdown_lock_holder_in_recovery_keeps_running() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "shutdown-holder-in-recovery",
        dcs.clone(),
        Some(FakeBin::PgCtlStopFails),
        1,
    );
    std::fs::write(dir.join("standby.signal"), "").unwrap();
    ha.postgresql.set_observed_in_recovery(Some(true));
    ha.postgresql.set_role(MemberRole::Replica);
    assert_eq!(ha.pg_identity(), PgIdentity::ManagedStandby);
    mark_shutting_down(&mut ha);

    assert!(ha.stop_observed_postgres_for_shutdown().await.is_err());

    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(ha.stop_pending);
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::KeepRunning);
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));

    let result = ha.run_cycle_bounded().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("stop is still pending")),
        "got: {result}"
    );
    assert_eq!(stop_modes(&dir), ["fast", "immediate", "fast"]);
    assert_eq!(ha.promote_pending, None, "no promote");
    assert!(ha.is_leader());
    assert!(ha.leader_lease.is_some(), "renewed");
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::KeepRunning);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Decision 3, recovery pg-ha did not create (no standby.signal, e.g.
/// recovery.signal) without the lock: it ends in a promotion of its own,
/// so a failed stop keeps pg-ha running. The next cycle only stops it
/// again (no follow, no election, no standby.signal written); once it is
/// stopped the shutdown finishes without touching the other node's lock.
#[tokio::test]
async fn test_graceful_shutdown_unmanaged_recovery_keeps_running() {
    let dcs = Arc::new(MockDcs::with_leader("node2"));
    dcs.set_cluster(leader_cluster("node2", "test_node"));
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "shutdown-unmanaged-recovery",
        dcs.clone(),
        Some(true),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlStopFails)),
        1,
    );
    let _ = std::fs::remove_file(dir.join(STOP_MODES));
    ha.cluster = leader_cluster("node2", "test_node");
    assert_eq!(ha.pg_identity(), PgIdentity::UnmanagedRecovery);
    mark_shutting_down(&mut ha);

    assert!(ha.stop_observed_postgres_for_shutdown().await.is_err());

    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(ha.stop_pending);
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::KeepRunning);

    let result = ha.run_cycle_bounded().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("stop is still pending")),
        "got: {result}"
    );
    assert_eq!(stop_modes(&dir), ["fast", "immediate", "immediate"]);
    assert!(!ha.is_leader());
    assert_eq!(ha.promote_pending, None, "no promote");
    assert!(!dir.join("standby.signal").exists(), "recovery untouched");
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::KeepRunning);

    std::fs::remove_file(dir.join("postmaster.pid")).unwrap();
    let result = ha.run_cycle_bounded().await;
    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.contains("graceful shutdown")),
        "got: {result}"
    );
    assert_eq!(ha.continue_shutdown().await, ShutdownOutcome::Released);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node2"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Only a standby pg-ha configured that does not hold the lock may be
/// left running: nothing promotes it once pg-ha exits.
#[tokio::test]
async fn test_graceful_shutdown_leaves_non_holder_managed_standby() {
    let dcs = Arc::new(MockDcs::with_leader("node2"));
    dcs.set_cluster(leader_cluster("node2", "test_node"));
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "shutdown-managed-standby",
        dcs.clone(),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopFails)),
        1,
    );
    let _ = std::fs::remove_file(dir.join(STOP_MODES));
    ha.cluster = leader_cluster("node2", "test_node");
    mark_shutting_down(&mut ha);

    assert!(ha.stop_observed_postgres_for_shutdown().await.is_err());

    assert_eq!(stop_modes(&dir), ["fast", "immediate"]);
    assert!(!ha.stop_pending);
    assert_eq!(
        ha.continue_shutdown().await,
        ShutdownOutcome::StandbyLeftRunning
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node2"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Decision 4 (W1): in pause mode a failed renewal during the drain does
/// not fence; the drain goes on (every renewal fails) and the shutdown
/// stops PostgreSQL normally.
#[tokio::test(start_paused = true)]
async fn test_shutdown_drain_in_pause_mode_does_not_fence_on_renewal_failure() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "shutdown-drain-paused",
        dcs.clone(),
        Some(FakeBin::PgCtlStopOk),
        1,
    );
    ha.is_paused = true;
    dcs.fail_leader_writes();
    let start = tokio::time::Instant::now();

    let outcome = ha
        .graceful_shutdown(std::time::Duration::from_secs(25))
        .await;

    assert!(start.elapsed() >= std::time::Duration::from_secs(25));
    assert_eq!(outcome, ShutdownOutcome::Released);
    assert!(!pid_file_exists(&dir));
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("stopped by graceful shutdown"), "{m}");
    assert!(!m.contains(LEASE_EXPIRED_REASON), "{m}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// `/primary` turns 503 at the signal: the first snapshot is published
/// before anything is stopped, and every snapshot says shutting_down.
#[tokio::test]
async fn test_graceful_shutdown_publishes_shutting_down_first() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = shutdown_test_ha(
        "shutdown-publish",
        dcs.clone(),
        Some(FakeBin::PgCtlStopOk),
        1,
    );
    let published: Arc<Mutex<Vec<ApiSnapshot>>> = Arc::default();
    let rec = published.clone();
    ha.set_state_publisher(Arc::new(move |snapshot| {
        rec.lock().unwrap().push(snapshot);
        Box::pin(async {})
    }));

    let outcome = ha.graceful_shutdown(std::time::Duration::ZERO).await;

    assert_eq!(outcome, ShutdownOutcome::Released);
    let published = published.lock().unwrap().clone();
    let first = published.first().expect("published at the signal");
    assert!(
        first.shutting_down && first.pg_running && first.is_leader,
        "{first:?}"
    );
    assert!(published.iter().all(|s| s.shutting_down), "{published:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Management commands are rejected once the shutdown began, including
/// one queued during the drain; none of them stops or starts PostgreSQL.
#[tokio::test]
async fn test_commands_rejected_during_graceful_shutdown() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, tx) = shutdown_test_ha(
        "shutdown-commands",
        dcs.clone(),
        Some(FakeBin::PgCtlStopFails),
        1,
    );
    let (queued_tx, mut queued_rx) = mpsc::channel(1);
    tx.send((ManagementCommand::Restart, queued_tx))
        .await
        .unwrap();

    let outcome = ha.graceful_shutdown(std::time::Duration::ZERO).await;

    assert_eq!(outcome, ShutdownOutcome::KeepRunning);
    let queued = queued_rx.recv().await.expect("queued command answered");
    assert_eq!(queued.status, CommandStatus::Rejected, "{}", queued.message);
    assert!(queued.message.contains("Graceful shutdown in progress"));
    let modes = stop_modes(&dir);

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Rejected, "{}", resp.message);
    assert!(resp.message.contains("Graceful shutdown in progress"));
    assert_eq!(stop_modes(&dir), modes, "no stop by the command");
    assert_ne!(ha.postgresql().state(), PgState::Starting);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Lease already expired at the signal and the fence's immediate stop
/// fails (no pg_ctl): KeepRunning, the lock is not touched.
#[tokio::test(start_paused = true)]
async fn test_graceful_shutdown_with_expired_lease_and_failed_fence_keeps_running() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("shutdown-expired-stuck", dcs.clone());
    tokio::time::sleep(std::time::Duration::from_secs(25)).await;

    let outcome = ha.graceful_shutdown(std::time::Duration::ZERO).await;

    assert_eq!(outcome, ShutdownOutcome::KeepRunning);
    assert_lease_fenced(&dir, &ha);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_graceful_shutdown_order() {
    let shutdown_rs = include_str!("../shutdown.rs");
    let main_path = body(shutdown_rs, "pub async fn graceful_shutdown");
    let steps = [
        "begin_shutdown(",
        "shutdown_fence_if_lease_expired(",
        "drain_renewing_leader_lock(",
        "stop_postgres_within_lease(",
        "finish_shutdown(",
    ];
    for pair in steps.windows(2) {
        assert_before(main_path, pair[0], pair[1], "graceful_shutdown");
    }
    let race = body(shutdown_rs, "async fn stop_postgres_within_lease");
    assert_before(race, "biased;", "checkpoint_and_stop()", "lease race");
    assert_before(
        race,
        "checkpoint_and_stop()",
        "fence_for_lost_lease(",
        "lease race",
    );
    let finish = body(shutdown_rs, "async fn finish_shutdown");
    assert_before(
        finish,
        "is_running()",
        "release_leader_lock_if_stopped(",
        "release only after the stop",
    );
    let fenced = body(shutdown_rs, "async fn outcome_after_fence");
    assert!(
        !fenced.contains("release_leader_lock_if_stopped("),
        "a fenced shutdown never releases the lock"
    );
}

#[test]
fn body_stops_at_any_method_visibility() {
    let src = "impl X {\n    fn a() {\n        one();\n    }\n    pub async fn b() {\n        self.postgresql.stop(\"fast\");\n    }\n}\n";
    let a = body(src, "fn a");
    assert!(a.contains("one()"));
    assert!(!a.contains(DIRECT_STOP), "{a}");
    for vis in ["pub ", "pub(super) ", "pub(crate) ", ""] {
        for asyncness in ["async ", ""] {
            let src = format!("    fn a() {{}}\n    {vis}{asyncness}fn b() {{ x{DIRECT_STOP} }}\n");
            assert!(
                !body(&src, "fn a").contains(DIRECT_STOP),
                "{vis}{asyncness}"
            );
        }
    }
}

#[test]
fn test_demotion_paths_write_config_before_stop() {
    let mod_rs = include_str!("../mod.rs");
    let follow_rs = include_str!("../follow.rs");
    let election_rs = include_str!("../election.rs");
    let commands_rs = include_str!("../commands.rs");
    let helpers_rs = include_str!("../helpers.rs");

    // Paths that write through prepare_demotion, then stop.
    let demote = body(mod_rs, "async fn demote");
    let dcs_error = body(mod_rs, "async fn handle_dcs_error");
    let fence = section(follow_rs, "FollowerAction::Fence =>", &["FollowerAction::"]);
    let switchover = body(commands_rs, "async fn handle_switchover_command");
    let fence_primary = body(helpers_rs, "async fn fence_primary");
    for (what, text) in [
        ("demote", demote),
        ("handle_dcs_error", dcs_error),
        ("follower Fence", fence),
        ("switchover", switchover),
        ("fence_primary", fence_primary),
    ] {
        assert_before(
            text,
            "prepare_demotion(",
            "stop_after_demotion_write(",
            what,
        );
        if what == "switchover" {
            assert_before(
                text,
                "stop_after_demotion_write(",
                "release_leader_lock_if_stopped(",
                "switchover releases the lock only after PostgreSQL has stopped",
            );
        }
        assert!(!text.contains(DIRECT_STOP), "{what}: direct stop");
    }

    // UnmanagedRecovery lock holder: stop (with or without demotion write)
    // before releasing the lock; never delete_leader while PG may run.
    let relinquish = body(mod_rs, "async fn relinquish_unmanaged_recovery");
    assert_before(
        relinquish,
        "stop_after_demotion_write(",
        "release_leader_lock_if_stopped(",
        "relinquish (no recovery.signal) stops before release",
    );
    assert_before(
        relinquish,
        "stop_preserving_recovery_intent(",
        "release_leader_lock_if_stopped(",
        "relinquish (recovery.signal) stops before release",
    );
    assert!(
        !relinquish.contains("delete_leader("),
        "relinquish must release only through release_leader_lock_if_stopped"
    );
    assert!(!relinquish.contains(DIRECT_STOP), "relinquish: direct stop");

    // Paths that stop through fence_primary.
    let election_fence = section(
        election_rs,
        "ElectionStance::Fence =>",
        &["ElectionStance::"],
    );
    assert!(election_fence.contains("fence_primary("));
    assert!(!election_fence.contains(DIRECT_STOP), "election Fence");

    // D6 / A20: an ineligible primary is fenced, not stopped directly.
    let ineligible_stop = section(
        election_rs,
        "if identity == PgIdentity::Primary {",
        &["// ─── Stale primary detection"],
    );
    assert!(
        ineligible_stop.contains("fence_primary("),
        "ineligible primary"
    );
    assert!(
        !ineligible_stop.contains(DIRECT_STOP),
        "ineligible primary: direct stop"
    );

    let shutdown = body(helpers_rs, "async fn stop_observed_postgres_for_shutdown");
    assert_before(shutdown, "fence_primary(", DIRECT_STOP, "shutdown");

    let rejoin = body(follow_rs, "async fn rejoin_as_replica");
    assert_before(rejoin, "fence_primary(", DIRECT_STOP, "rejoin");
    // Step 0b (source not ready): a primary is fenced before any stop.
    let not_ready = section(follow_rs, "// Step 0b:", &["// Step 1: Stop PostgreSQL"]);
    assert!(not_ready.contains("fence_primary("), "rejoin step 0b");
    assert!(
        !not_ready.contains(DIRECT_STOP),
        "rejoin step 0b: direct stop"
    );

    // A22: a stale primary is fenced, not stopped directly or rewound.
    let stale = section(
        election_rs,
        "// ─── Stale primary detection ───",
        &["// ─── Normal election logic ───"],
    );
    assert!(stale.contains("fence_primary("), "stale primary");
    assert!(!stale.contains(DIRECT_STOP), "stale primary: direct stop");
    assert!(
        !stale.contains("rejoin_as_replica("),
        "stale primary: rewind"
    );

    // D5: a held primary is fenced; only a standby is stopped directly.
    let held = body(helpers_rs, "async fn stop_held_postgres");
    assert_before(held, "fence_primary(", DIRECT_STOP, "stop_held_postgres");

    let reinit = body(commands_rs, "async fn handle_reinitialize_command");
    assert_before(reinit, "fence_primary(", DIRECT_STOP, "reinitialize");

    // POST /restart without the lock (D1, A15): standby start prepared,
    // then stopped through stop_after_demotion_write.
    let restart = body(commands_rs, "async fn handle_restart_command");
    assert_before(
        restart,
        "prepare_standby_start(",
        "stop_after_demotion_write(",
        "restart",
    );
}

#[test]
fn test_start_paths_write_standby_config_before_start() {
    const START: &str = ".postgresql.start(";
    let mod_rs = include_str!("../mod.rs");
    let follow_rs = include_str!("../follow.rs");
    let commands_rs = include_str!("../commands.rs");

    // D1: the HA loop's start.
    let not_running = body(mod_rs, "async fn handle_postgres_not_running");
    assert_eq!(not_running.matches(START).count(), 1);
    assert_before(not_running, "prepare_standby_start(", START, "start rule");

    // Rejoin and its rebuild fallback: each start follows a write that
    // returns on failure.
    for name in ["async fn rejoin_as_replica", "async fn rebuild_from_leader"] {
        let text = body(follow_rs, name);
        assert_eq!(text.matches(START).count(), 1, "{name}");
        for start in text.match_indices(START).map(|(i, _)| i) {
            let before = &text[..start];
            let write = before
                .rfind("self.write_standby_config(")
                .expect("rejoin: a write before every start");
            assert!(
                before[write..].contains("Rejoin: not starting PostgreSQL"),
                "{name}: a failed write must return before the start"
            );
        }
    }

    // POST /restart: the start comes after the prepared stop.
    let restart = body(commands_rs, "async fn handle_restart_command");
    assert_before(restart, "prepare_standby_start(", START, "restart");
}

#[test]
fn test_stop_call_sites_are_audited() {
    // Direct stops left in production code (plan section 2.2b):
    // follow.rs: rejoin of a non-primary, reconfigure_replica (2);
    // commands.rs: POST /reinitialize of a non-primary (POST /restart while
    // holding the lock stops through `stop_bounded`: fast, then immediate,
    // both bounded by the lease);
    // helpers.rs: stop_after_demotion_write, shutdown of a standby (fast,
    // then immediate), stop_held_postgres of a non-primary.
    let files = [
        ("mod.rs", include_str!("../mod.rs"), 0),
        ("follow.rs", include_str!("../follow.rs"), 3),
        ("election.rs", include_str!("../election.rs"), 0),
        ("commands.rs", include_str!("../commands.rs"), 1),
        ("helpers.rs", include_str!("../helpers.rs"), 4),
        ("lineage.rs", include_str!("../lineage.rs"), 0),
        ("identity.rs", include_str!("../identity.rs"), 0),
        ("shutdown.rs", include_str!("../shutdown.rs"), 0),
    ];
    for (name, src, expected) in files {
        assert_eq!(
            production(src).matches(DIRECT_STOP).count(),
            expected,
            "{name}: a new direct PostgreSQL stop: use fence_primary / \
                 stop_after_demotion_write, or add it to the audited table in plan \
                 section 2.2b with a reason"
        );
    }
}
