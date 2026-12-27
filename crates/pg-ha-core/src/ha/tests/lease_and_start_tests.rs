//! Tests grouped by theme; shared fixtures live in `tests/mod.rs`.
use super::*;
#[tokio::test]
async fn test_reconfigure_replica_keeps_auto_conf_lines() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c1-reconfigure",
        Arc::new(MockDcs::with_leader("node3")),
        Some(true),
        true,
    );
    preset_auto_conf(&dir, "node1");
    ha.applied_sync_standby_names = applied_sync();

    // No pg_ctl: the restart after the rewrite fails and is only logged.
    ha.reconfigure_replica("host=node3 port=5432").await;

    let content = auto_conf(&dir);
    assert!(content.contains(SYNC_LINE), "{content}");
    assert_eq!(ha.read_current_upstream().as_deref(), Some("node3"));
    assert!(dir.join("standby.signal").exists());
    assert_eq!(ha.applied_sync_standby_names, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_with_candidate_keeps_auto_conf_lines() {
    let (mut ha, dir, tx, dcs) = switchover_test_ha("c1-so-cand", "old");

    dcs.mirror_cluster(&ha.cluster);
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

    // No pg_ctl: the stop fails and is reported. The lock is kept.
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message
            .starts_with("Switchover initiated, but stopping PostgreSQL failed"),
        "{}",
        resp.message
    );
    assert!(dir.join("standby.signal").exists());
    assert!(auto_conf(&dir).contains(SYNC_LINE));
    assert_eq!(ha.read_current_upstream().as_deref(), Some("node2"));
    assert_eq!(ha.applied_sync_standby_names, None);
    assert!(
        ha.is_leader(),
        "a failed stop must not drop the leader lock"
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node1"));
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_without_candidate_removes_conninfo() {
    let (mut ha, dir, tx, dcs) = switchover_test_ha("c1-so-nocand", "old");

    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Switchover {
            leader: Some("node1".into()),
            candidate: None,
            scheduled_at: None,
        },
    )
    .await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message
            .starts_with("Switchover initiated, but stopping PostgreSQL failed"),
        "{}",
        resp.message
    );
    assert!(dir.join("standby.signal").exists());
    assert!(auto_conf(&dir).contains(SYNC_LINE));
    assert_eq!(ha.read_current_upstream(), None, "D3: no guessed upstream");
    assert!(!state_of(&dir).join("pg-ha.rewind_check").exists());
    assert_eq!(ha.applied_sync_standby_names, None);
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node1"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_demote_on_lock_loss_writes_signal_marker_and_removes_conninfo() {
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c2-demote",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
    );
    preset_auto_conf(&dir, "old");
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;

    // update_leader → Ok(false) → demote()
    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.starts_with("demoted self")),
        "got: {result}"
    );
    assert_demoted_files(&dir, &ha, "demoted after losing the leader lock");
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(ha.stop_pending, "no pg_ctl: the stop failed");
    assert!(!ha.is_leader());
    assert_eq!(ha.postgresql().role(), &MemberRole::Replica);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_demote_on_dcs_error_during_renewal_writes_signal() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.fail_leader_writes();
    let (mut ha, dir) = identity_test_ha("test_node", "c2-demote-err", dcs, Some(false), false);
    preset_auto_conf(&dir, "old");
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;

    // update_leader → Err → demote()
    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.starts_with("demoted self")),
        "got: {result}"
    );
    assert_demoted_files(&dir, &ha, "demoted after losing the leader lock");
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

/// H1 on demotion: the REST API state shows a non-primary before
/// PostgreSQL is stopped and before the post-stop `touch_member` is
/// awaited (on a minority Raft leader that write waits retry_timeout).
#[tokio::test]
async fn test_demotion_publishes_non_primary_before_stop_and_touch_member() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.fail_leader_writes();
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "test_node",
        "h1-demote-publish",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;
    ha.postgresql.set_role(MemberRole::Primary);
    // (snapshot, touch_member calls so far) at every publish
    let published: Arc<Mutex<Vec<(ApiSnapshot, usize)>>> = Arc::default();
    let (rec, counter) = (published.clone(), dcs.clone());
    ha.set_state_publisher(Arc::new(move |snapshot| {
        let touched = counter
            .touch_count
            .load(std::sync::atomic::Ordering::SeqCst);
        rec.lock().unwrap().push((snapshot, touched));
        Box::pin(async {})
    }));

    // update_leader -> Err -> demote(): stop, then touch_member
    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.starts_with("demoted self")),
        "got: {result}"
    );
    assert!(!ha.stop_pending, "fake pg_ctl stop succeeded");
    assert_eq!(dcs.touch_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    let published = published.lock().unwrap().clone();
    let non_primary = |s: &ApiSnapshot| {
        !s.is_leader && s.role != MemberRole::Primary && s.pg_in_recovery.is_none()
    };
    // Before the stop: PostgreSQL still running, nothing touched yet.
    let (first, touched) = published.first().expect("published before the stop");
    assert!(non_primary(first), "{first:?}");
    assert!(first.pg_running, "published before the stop: {first:?}");
    assert_eq!(*touched, 0);
    // After the stop, still before touch_member.
    assert!(
        published
            .iter()
            .any(|(s, t)| non_primary(s) && !s.pg_running && *t == 0),
        "{published:?}"
    );
    assert!(
        published.iter().all(|(s, _)| non_primary(s)),
        "{published:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The anchor is read before update_leader (a slow renewal does not move
/// it), and the lease uses dcs.ttl(), not the dynamic ttl.
#[tokio::test(start_paused = true)]
async fn test_lease_anchor_is_taken_before_renewal_and_uses_dcs_ttl() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.lock_ttl.store(20, std::sync::atomic::Ordering::SeqCst);
    *dcs.leader_write_delay.lock().unwrap() = std::time::Duration::from_secs(3);
    let (mut ha, dir) = lease_test_ha("r19-anchor", dcs);
    ha.config.ttl = 60;
    ha.leader_lease = None;
    let start = tokio::time::Instant::now();

    let _ = ha.process_healthy_cluster().await;

    let lease = ha.leader_lease.expect("renewal returned Ok(true)");
    let wall = std::time::SystemTime::now();
    // anchor (start) + 20 - 5; not start + 3 + 15, not start + 60 - 5.
    let deadline = start + std::time::Duration::from_secs(15);
    assert!(!lease.expired_at(deadline - std::time::Duration::from_millis(1), wall));
    assert!(lease.expired_at(deadline, wall));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failed_renewal_does_not_extend_the_lease() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.fail_leader_writes();
    let (mut ha, dir) = lease_test_ha("r19-renew-err", dcs);

    let _ = ha.process_healthy_cluster().await;

    assert_eq!(ha.leader_lease, None);
    let _ = std::fs::remove_dir_all(&dir);
}

/// R19: renewal never returns. At the lease deadline the cycle is
/// dropped and PostgreSQL fenced (signal + marker, immediate stop).
#[tokio::test(start_paused = true)]
async fn test_bounded_cycle_fences_at_lease_deadline_when_renewal_hangs() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.hang_leader_writes(true);
    let (mut ha, dir) = lease_test_ha("r19-bounded", dcs.clone());
    let start = tokio::time::Instant::now();

    let result = ha.run_cycle_bounded().await;

    let elapsed = start.elapsed();
    // ttl 30 - safety_margin 5.
    assert!(
        elapsed >= std::time::Duration::from_secs(25)
            && elapsed <= std::time::Duration::from_secs(26),
        "{elapsed:?}"
    );
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("leader lease expired")),
        "got: {result}"
    );
    assert_lease_fenced(&dir, &ha);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn test_bounded_cycle_with_expired_lease_fences_before_the_cycle() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("r19-expired-start", dcs.clone());
    tokio::time::sleep(std::time::Duration::from_secs(25)).await;

    let result = ha.run_cycle_bounded().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("leader lease expired")),
        "got: {result}"
    );
    assert_lease_fenced(&dir, &ha);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A renewal that answers Ok(true) after the deadline is dropped with the
/// cycle; the fenced node does not become a primary again.
#[tokio::test(start_paused = true)]
async fn test_late_renewal_after_lease_fence_does_not_resurrect_primary() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    *dcs.leader_write_delay.lock().unwrap() = std::time::Duration::from_secs(40);
    let (mut ha, dir) = lease_test_ha("r19-late", dcs.clone());

    let result = ha.run_cycle_bounded().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("leader lease expired")),
        "got: {result}"
    );
    // Past the time the dropped renewal would have answered Ok(true).
    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
    assert_lease_fenced(&dir, &ha);

    // The immediate stop took effect; the lock is still ours in DCS (the
    // write committed late). Next cycle: no primary, the lock is released.
    std::fs::remove_file(dir.join("postmaster.pid")).unwrap();
    *dcs.leader_write_delay.lock().unwrap() = std::time::Duration::ZERO;
    let result = ha.run_cycle_bounded().await;

    assert!(!matches!(result, CycleResult::Leader(_)), "got: {result}");
    assert!(!ha.is_leader());
    assert_eq!(ha.leader_lease, None);
    assert_eq!(lock_held_by(&dcs), None);
    assert_ne!(ha.postgresql().role(), &MemberRole::Primary);
    assert!(dir.join("standby.signal").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

/// W1: no lease fence in pause mode, even when renewal hangs.
#[tokio::test(start_paused = true)]
async fn test_bounded_cycle_does_not_fence_in_pause_mode() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.hang_leader_writes(true);
    let (mut ha, dir) = lease_test_ha("r19-paused", dcs.clone());
    let mut cluster = leader_cluster("test_node", "node2");
    cluster.config = Some(crate::cluster::ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".to_string(), serde_json::json!(true))]),
    });
    dcs.set_cluster(cluster);

    let r = tokio::time::timeout(std::time::Duration::from_secs(120), ha.run_cycle_bounded()).await;

    assert!(r.is_err(), "the cycle must not be cut off in pause mode");
    assert!(ha.is_paused());
    assert!(!dir.join("standby.signal").exists());
    assert!(marker(&dir).is_none());
    assert!(!ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn test_promote_skipped_when_lease_expired() {
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
    // The renewal answers Ok(true) after the lease from its anchor ended.
    *dcs.leader_write_delay.lock().unwrap() = std::time::Duration::from_secs(26);
    let (mut ha, dir) = identity_test_ha("test_node", "r19-promote", dcs.clone(), Some(true), true);
    preset_auto_conf(&dir, "old");
    put_history(&dir, 2);
    ha.cluster = self_led(Some(2), Some(2));

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.contains("leader lease expired before pg_ctl promote")),
        "got: {result}"
    );
    assert_lease_fenced(&dir, &ha);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn test_hold_not_reported_when_lease_expired() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    *dcs.leader_write_delay.lock().unwrap() = std::time::Duration::from_secs(26);
    let (mut ha, dir) = lease_test_ha("r19-hold", dcs);

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.contains("leader lease expired before reporting the leader role")),
        "got: {result}"
    );
    assert_lease_fenced(&dir, &ha);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Decision 8: lease already expired when the shutdown signal arrives.
/// Fenced at once; the caller skips drain, CHECKPOINT and lock release,
/// so the lock (maybe another node's by now) is not touched.
#[tokio::test(start_paused = true)]
async fn test_shutdown_with_expired_lease_fences_and_skips_release() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("r19-shutdown-expired", dcs.clone());
    tokio::time::sleep(std::time::Duration::from_secs(25)).await;

    assert!(ha.shutdown_fence_if_lease_expired().await);

    assert_eq!(
        lock_held_by(&dcs).as_deref(),
        Some("test_node"),
        "lock not touched"
    );
    assert_lease_fenced(&dir, &ha);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Valid lease, not the lock holder, or pause mode: the normal shutdown
/// sequence runs and nothing is written or stopped here.
#[tokio::test(start_paused = true)]
async fn test_shutdown_without_expired_lease_keeps_normal_sequence() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("r19-shutdown-valid", dcs.clone());
    assert!(!ha.shutdown_fence_if_lease_expired().await, "valid lease");

    tokio::time::sleep(std::time::Duration::from_secs(25)).await;
    ha.is_paused = true;
    assert!(!ha.shutdown_fence_if_lease_expired().await, "paused (W1)");

    ha.is_paused = false;
    ha.is_leader = false;
    assert!(!ha.shutdown_fence_if_lease_expired().await, "not leader");

    assert!(!dir.join("standby.signal").exists());
    assert!(marker(&dir).is_none());
    assert!(!ha.stop_pending);
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_demote_write_failure_still_stops() {
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c2-demote-write-fail",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
    );
    // A directory named standby.signal cannot be opened for writing.
    std::fs::create_dir(dir.join("standby.signal")).unwrap();
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.contains("standby configuration could not be written")),
        "got: {result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_handle_dcs_error_writes_signal_and_marker() {
    let (ha, dir, msg) = dcs_error_demotion("c2-dcs-error").await;
    assert!(msg.contains("demoted to prevent split-brain"), "{msg}");
    assert!(!msg.contains("could not be written"), "{msg}");
    assert_demoted_files(&dir, &ha, "demoted because the DCS is unreachable");
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_fence_writes_signal_with_leader_conninfo() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c2-fence",
        Arc::new(MockDcs::with_leader("node1")),
        None,
        false,
    );
    ha.cluster = cluster_led_by("node1", None, "node2");

    let result = ha.process_healthy_cluster().await;

    let fenced = match &result {
        CycleResult::Follower(m) => m.starts_with("stopped PostgreSQL"),
        CycleResult::Error(m) => m.starts_with("Fence stop failed"),
        _ => false,
    };
    assert!(fenced, "got: {result}");
    assert!(dir.join("standby.signal").is_file());
    assert_eq!(ha.read_current_upstream().as_deref(), Some("node1"));
    assert_eq!(marker(&dir), None, "A6: the fence writes no marker");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_fence_with_hostless_leader_conn_url_removes_conninfo() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c2-fence-hostless",
        Arc::new(MockDcs::with_leader("node1")),
        None,
        false,
    );
    preset_auto_conf(&dir, "old");
    ha.cluster = cluster_led_by("node1", Some(""), "node2");

    let _ = ha.process_healthy_cluster().await;

    assert!(dir.join("standby.signal").is_file());
    assert_eq!(ha.read_current_upstream(), None, "never guess an upstream");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_fence_write_failure_still_stops() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c2-fence-write-fail",
        Arc::new(MockDcs::with_leader("node1")),
        None,
        false,
    );
    ha.cluster = cluster_led_by("node1", None, "node2");
    // standby.signal can be written, the auto.conf temp file cannot.
    std::fs::create_dir(dir.join("postgresql.auto.conf.pg-ha.tmp")).unwrap();
    ha.postgresql.set_observed_in_recovery(None);

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None);
    assert!(ha.stop_pending);
    assert!(dir.join("standby.signal").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_fence_retried_after_stop_failure_even_with_signal() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c2-fence-retry",
        Arc::new(MockDcs::with_leader("node1")),
        None,
        false,
    );
    ha.cluster = cluster_led_by("node1", None, "node2");

    let first = ha.process_healthy_cluster().await;
    assert!(
        matches!(first, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {first}"
    );
    assert!(dir.join("standby.signal").is_file());
    assert!(ha.stop_pending);

    // standby.signal now exists, but it was written on a server that may
    // be writable: fence again instead of waiting.
    ha.postgresql.set_observed_in_recovery(None);
    let second = ha.process_healthy_cluster().await;
    assert!(
        matches!(second, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {second}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_demote_stop_failure_then_unobserved_is_fenced() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c2-demote-fence",
        dcs.clone(),
        Some(false),
        false,
    );
    ha.cluster = leader_cluster("test_node", "node2");

    let _ = ha.process_healthy_cluster().await;
    assert!(ha.stop_pending, "no pg_ctl: the demotion stop failed");

    // Another node holds the lock; PostgreSQL is unobserved.
    ha.cluster = leader_cluster("node1", "test_node");
    ha.postgresql.set_observed_in_recovery(None);
    let result = ha.process_healthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );

    // No leader at all: fenced at the election entry, no campaign.
    *dcs.leader_held_by.lock().unwrap() = None;
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: None,
        members: vec![running_member("test_node", 1)],
        ..Default::default()
    };
    ha.postgresql.set_observed_in_recovery(None);
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_primary_with_pending_stop_is_fenced_not_campaigned() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c2-primary-pending",
        dcs.clone(),
        Some(false),
        false,
    );
    ha.stop_pending = true;
    // Only member: it would be the healthiest node.
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: None,
        members: vec![running_member("test_node", 1)],
        ..Default::default()
    };

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert_eq!(lock_held_by(&dcs), None, "must not campaign");
    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(
        m.contains("stopped again after a failed demotion stop"),
        "{m}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_stop_pending_cleared_when_pg_not_running() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c2-pending-cleared",
        Arc::new(MockDcs::with_leader("node1")),
        None,
        true,
    );
    std::fs::write(dir.join("PG_VERSION"), "16").unwrap();
    std::fs::remove_file(dir.join("postmaster.pid")).unwrap();
    ha.stop_pending = true;

    let _ = ha.run_cycle().await;

    assert!(!ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_dcs_error_as_follower_retries_pending_stop() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c2-dcs-follower-retry",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
    );
    ha.stop_pending = true;

    let result = ha.handle_dcs_error().await;

    assert_eq!(format!("{result}"), "Error: DCS unreachable");
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop retried");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_write_failure_still_stops() {
    let (mut ha, dir, tx, dcs) = switchover_test_ha("c2-so-write-fail", "old");
    std::fs::create_dir(dir.join("standby.signal")).unwrap();

    dcs.mirror_cluster(&ha.cluster);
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

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message.contains("stopping PostgreSQL failed")
            && resp
                .message
                .contains("writing standby configuration also failed"),
        "{}",
        resp.message
    );
    assert!(
        ha.is_leader(),
        "a failed stop must not drop the leader lock"
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node1"));
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_stop_failure_sets_stop_pending() {
    let (mut ha, dir, tx, dcs) = switchover_test_ha("c2-so-stop-fail", "old");

    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Switchover {
            leader: None,
            candidate: None,
            scheduled_at: None,
        },
    )
    .await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message.contains("stopping PostgreSQL failed")
            && !resp.message.contains("also failed"),
        "{}",
        resp.message
    );
    assert!(ha.stop_pending);
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node1"));
    assert!(dir.join("standby.signal").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_lock_holder_with_pending_stop_retries_without_releasing() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "so-pending-retry",
        dcs.clone(),
        Some(false),
        true,
    );
    ha.is_leader = true;
    ha.stop_pending = true;
    ha.cluster = cluster_led_by("test_node", None, "node2");

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("stop is still pending")),
        "got: {result}"
    );
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_shutdown_drain_renews_without_releasing_the_lock() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "shutdown-drain-renew",
        dcs.clone(),
        Some(false),
        false,
    );
    ha.is_leader = true;
    ha.cluster = cluster_led_by("test_node", None, "node2");
    ha.extend_leader_lease(LeaseAnchor::now());

    let fenced = ha
        .drain_renewing_leader_lock(std::time::Duration::ZERO)
        .await;

    assert!(!fenced);
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_shutdown_drain_fence_keeps_the_lock_when_renewal_fails() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.fail_leader_writes();
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "shutdown-drain-fence",
        dcs.clone(),
        Some(false),
        false,
    );
    ha.is_leader = true;
    ha.cluster = cluster_led_by("test_node", None, "node2");
    ha.extend_leader_lease(LeaseAnchor::now());

    let fenced = ha
        .drain_renewing_leader_lock(std::time::Duration::ZERO)
        .await;

    assert!(fenced);
    assert!(!ha.is_leader(), "the fence clears leadership");
    assert_eq!(
        lock_held_by(&dcs).as_deref(),
        Some("test_node"),
        "a failed renewal must not delete the lock"
    );
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rejoin_of_running_primary_writes_signal_and_marker_before_stop() {
    // The source answers as a primary (psql stub), so the rejoin gets
    // past the readiness check to the fenced stop.
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c2-rejoin-fence",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    ha.cluster = cluster_led_by("node1", None, "node2");

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Rejoin stop failed")),
        "got: {result}"
    );
    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("stopped for pg_rewind"), "{m}");
    assert_eq!(ha.read_current_upstream().as_deref(), Some("node1"));
    assert!(ha.stop_pending);
    assert_eq!(ha.postgresql().observed_in_recovery(), None);

    // Unobserved next cycle: fenced again, not "waiting".
    ha.postgresql.set_observed_in_recovery(None);
    let result = ha.process_healthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_reinitialize_of_running_primary_keeps_data_when_stop_fails() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c2-reinit-primary",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
        None,
    );
    std::fs::write(dir.join("PG_VERSION"), "16").unwrap();
    ha.is_leader = false;

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Reinitialize).await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message
            .starts_with("Reinitialize: stopping PostgreSQL failed"),
        "{}",
        resp.message
    );
    assert!(dir.join("PG_VERSION").exists(), "data directory kept");
    assert!(dir.join("standby.signal").is_file());
    assert!(marker(&dir).is_some());
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_reinitialize_of_standby_still_removes_data() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c2-reinit-standby",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    std::fs::write(dir.join("PG_VERSION"), "16").unwrap();

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Reinitialize).await;

    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert_eq!(resp.message, "Node reinitialized, will clone on next cycle");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_reinitialize_of_standby_keeps_data_when_stop_fails() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c2-reinit-standby-stopfail",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopFails)),
    );
    std::fs::write(dir.join("PG_VERSION"), "16").unwrap();
    put_marker(&dir);
    put_hold(&dir);
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Reinitialize).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message
            .starts_with("Reinitialize: stopping PostgreSQL failed"),
        "{}",
        resp.message
    );
    assert!(dir.join("PG_VERSION").is_file(), "data directory kept");
    assert!(dir.join("postmaster.pid").is_file());
    assert!(dir.join("global").join("pg_control").is_file());
    assert!(
        state_of(&dir).join(REWIND_CHECK_MARKER).is_file()
            && state_of(&dir).join(REWIND_HOLD_FILE).is_file(),
        "the state files of the node are kept"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}
#[tokio::test]
async fn reinitialize_of_a_stopped_replica_still_removes_data() {
    // No pid file and no usable bin_dir: nothing to stop, the wipe goes on.
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c2-reinit-stopped",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        None,
    );
    std::fs::remove_file(dir.join("postmaster.pid")).unwrap();
    std::fs::write(dir.join("PG_VERSION"), "16").unwrap();
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Reinitialize).await;
    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}
#[tokio::test]
async fn test_shutdown_fences_running_primary() {
    let (mut ha, dir) = identity_test_ha(
        "node1",
        "c2-shutdown-primary",
        Arc::new(MockDcs::new()),
        Some(false),
        false,
    );
    preset_auto_conf(&dir, "old");

    // observe_recovery() cannot reach port 1: Unknown{signal:false}.
    assert!(ha.stop_postgres_for_shutdown().await.is_err());

    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("stopped by graceful shutdown"), "{m}");
    assert_eq!(ha.read_current_upstream(), None);
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_shutdown_of_stopped_postgres_is_noop() {
    let (mut ha, dir) = identity_test_ha(
        "node1",
        "c2-shutdown-stopped",
        Arc::new(MockDcs::new()),
        Some(false),
        false,
    );
    std::fs::remove_file(dir.join("postmaster.pid")).unwrap();

    assert!(ha.stop_postgres_for_shutdown().await.is_ok());

    assert!(!dir.join("standby.signal").exists());
    assert_eq!(marker(&dir), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_without_lock_writes_standby_config_with_leader_conninfo() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-leader",
        Arc::new(MockDcs::with_leader("node1")),
        None,
    );
    ha.cluster = cluster_led_by("node1", None, "node3");

    let result = ha.handle_postgres_not_running().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.starts_with("Failed to start PostgreSQL") && m.ends_with("(attempt 1)")),
        "got: {result}"
    );
    assert!(dir.join("standby.signal").is_file());
    assert_eq!(ha.read_current_upstream().as_deref(), Some("node1"));
    assert_start_attempted(&ha, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_after_releasing_lock_is_standby() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) =
        stopped_pg_test_ha("test_node", "c3-start-released", dcs.clone(), None);
    ha.cluster = cluster_led_by("test_node", None, "node2");
    ha.is_leader = true;

    let _ = ha.handle_postgres_not_running().await;

    assert_eq!(lock_held_by(&dcs), None, "lock released");
    assert!(!ha.is_leader());
    assert!(dir.join("standby.signal").is_file());
    // The leader in this cycle's view is this node: signal only.
    assert!(!auto_conf(&dir).contains("primary_conninfo"));
    assert_start_attempted(&ha, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_stopped_lock_holder_does_not_start_when_delete_fails() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    dcs.fail_delete_leader();
    let (mut ha, dir, _tx) = stopped_pg_test_ha("node1", "lock-delete-fail", dcs.clone(), None);
    ha.is_leader = true;
    ha.cluster = leader_cluster("node1", "node2");

    let result = ha.handle_postgres_not_running().await;

    assert!(
        is_error_starting(
            &result,
            "not starting PostgreSQL: leader lock release failed"
        ),
        "{result}"
    );
    assert_not_started(&ha);
    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("node1"));
    assert!(!dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_with_unknown_leader_keeps_existing_conninfo() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-no-leader",
        Arc::new(MockDcs::new()),
        None,
    );
    preset_auto_conf(&dir, "old");

    let _ = ha.handle_postgres_not_running().await;

    assert!(dir.join("standby.signal").is_file());
    assert_eq!(ha.read_current_upstream().as_deref(), Some("old"), "A8");
    assert!(auto_conf(&dir).contains(SYNC_LINE));
    assert_start_attempted(&ha, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_refused_when_standby_config_cannot_be_written() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-refused",
        Arc::new(MockDcs::with_leader("node1")),
        None,
    );
    ha.cluster = cluster_led_by("node1", None, "node3");
    std::fs::create_dir(dir.join("standby.signal")).unwrap();

    let result = ha.handle_postgres_not_running().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("not starting PostgreSQL")),
        "got: {result}"
    );
    assert_not_started(&ha);
    // Retried next cycle, still refused.
    let result = ha.handle_postgres_not_running().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("not starting PostgreSQL")),
        "got: {result}"
    );
    assert_not_started(&ha);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_marks_rewind_check_when_controldata_unreadable() {
    // bin_dir None (no_bin_dir()): there is no pg_controldata.
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-cd-unreadable",
        Arc::new(MockDcs::new()),
        None,
    );

    let _ = ha.handle_postgres_not_running().await;

    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("pg_controldata could not be read"), "{m}");
    assert!(dir.join("standby.signal").is_file());
    assert_start_attempted(&ha, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_marks_rewind_check_when_last_ran_as_primary() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-cd-production",
        Arc::new(MockDcs::new()),
        Some(fake_pg_bin(FakeBin::ControldataInProduction)),
    );

    let _ = ha.handle_postgres_not_running().await;

    let m = marker(&dir).expect("rewind-check marker");
    assert!(
        m.contains("pg_controldata reports 'in production' (last ran as a primary)"),
        "{m}"
    );
    assert!(dir.join("standby.signal").is_file());
    assert_start_attempted(&ha, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_without_marker_when_last_ran_as_standby() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-cd-standby",
        Arc::new(MockDcs::new()),
        Some(fake_pg_bin(FakeBin::ControldataShutDownInRecovery)),
    );

    let _ = ha.handle_postgres_not_running().await;

    assert_eq!(marker(&dir), None);
    assert!(dir.join("standby.signal").is_file());
    assert_start_attempted(&ha, 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_marks_standby_forked_off_the_newest_timeline() {
    let m = start_fork_case("start-fork-diverged", "0/8038750", &[SEG8_TL1, HIST2])
        .await
        .expect("rewind-check marker");
    assert!(
            m.contains(
                "standby forked off the newest timeline: replayed timeline 1 up to 0/8038750 but timeline 2 left timeline 1 at 0/8037260"
            ),
            "{m}"
        );
}

#[tokio::test]
async fn test_start_no_marker_when_not_past_the_switchpoint() {
    assert_eq!(
        start_fork_case("start-fork-at-s", "0/8037260", &[SEG8_TL1, HIST2]).await,
        None
    );
    assert_eq!(
        start_fork_case("start-fork-behind", "0/7000120", &[SEG8_TL1, HIST2]).await,
        None
    );
}

#[tokio::test]
async fn test_start_no_marker_without_a_newer_history() {
    assert_eq!(
        start_fork_case("start-fork-no-hist", "0/8038750", &[SEG8_TL1]).await,
        None
    );
}

#[tokio::test]
async fn test_start_no_marker_for_an_unrelated_timeline() {
    // Timeline 4's history lists only timeline 3; this node is on 1.
    let unrelated = ("00000004.history", "3\t0/10\tx\n");
    assert_eq!(
        start_fork_case("start-fork-unrelated", "0/8038750", &[SEG8_TL1, unrelated]).await,
        None
    );
}

#[tokio::test]
async fn test_start_refused_when_marker_cannot_be_written() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-marker-refused",
        Arc::new(MockDcs::new()),
        Some(fake_pg_bin(FakeBin::ControldataInProduction)),
    );
    std::fs::create_dir(state_of(&dir).join(REWIND_CHECK_MARKER)).unwrap();

    let result = ha.handle_postgres_not_running().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("not starting PostgreSQL")),
        "got: {result}"
    );
    assert_not_started(&ha);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_paused_node_is_not_started() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c3-start-paused",
        Arc::new(MockDcs::with_leader("node1")),
        None,
    );
    ha.cluster = cluster_led_by("node1", None, "node3");
    ha.is_paused = true;

    let result = ha.handle_postgres_not_running().await;

    assert!(
        matches!(result, CycleResult::Follower(ref m) if m == "postgres is not running (paused)"),
        "got: {result}"
    );
    assert!(!dir.join("standby.signal").exists());
    assert_eq!(marker(&dir), None);
    assert_not_started(&ha);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_follow_configures_upstream_when_none() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c3-follow-none",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
    );
    let _ = std::fs::remove_file(dir.join("postgresql.auto.conf"));
    ha.cluster = cluster_led_by("node1", None, "node3");

    let _ = ha.process_healthy_cluster().await;

    assert_eq!(ha.read_current_upstream().as_deref(), Some("node1"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_follow_keeps_matching_upstream() {
    let (mut ha, dir) = identity_test_ha(
        "node2",
        "c3-follow-match",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
    );
    preset_auto_conf(&dir, "node1");
    let before = std::fs::read(dir.join("postgresql.auto.conf")).unwrap();
    ha.cluster = cluster_led_by("node1", None, "node3");

    let _ = ha.process_healthy_cluster().await;

    let after = std::fs::read(dir.join("postgresql.auto.conf")).unwrap();
    assert_eq!(before, after, "not rewritten");
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "not restarted"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_restart_command_on_replica_refused_when_config_cannot_be_written() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c3-restart-refused",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        false,
        None,
    );
    ha.is_leader = false;
    std::fs::create_dir(dir.join("standby.signal")).unwrap();

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(
        resp.message.starts_with("Not restarting PostgreSQL"),
        "{}",
        resp.message
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "stop not called"
    );
    assert!(!ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_restart_command_on_replica_writes_signal_before_stop() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c3-restart-replica",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        false,
        None,
    );
    ha.is_leader = false;

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(resp.message.starts_with("Stop failed"), "{}", resp.message);
    assert!(dir.join("standby.signal").is_file());
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(ha.stop_pending, "M4: a failed stop keeps it fenced");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_restart_command_on_unlocked_primary_is_fenced_after_stop_failure() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c3-restart-primary",
        Arc::new(MockDcs::new()),
        Some(false),
        false,
        None,
    );
    ha.is_leader = false;

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(resp.message.starts_with("Stop failed"), "{}", resp.message);
    assert!(ha.stop_pending);
    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("pg_controldata could not be read"), "{m}");

    // Next cycle: unobserved, no leader → fenced, not campaigned.
    ha.postgresql.set_observed_in_recovery(None);
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Fence stop failed")),
        "got: {result}"
    );
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_restart_command_on_leader_does_not_write_signal() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        "c3-restart-leader",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
        None,
    );
    ha.is_leader = true;
    ha.cluster = leader_cluster("node1", "node2");
    let published = Arc::new(Mutex::new(Vec::new()));
    let rec = published.clone();
    ha.set_state_publisher(Arc::new(move |snapshot| {
        rec.lock().unwrap().push(snapshot);
        Box::pin(async {})
    }));

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(resp.message.starts_with("Stop failed"), "{}", resp.message);
    assert!(resp.message.contains("keeps fencing"), "{}", resp.message);
    assert!(!dir.join("standby.signal").exists());
    assert_eq!(marker(&dir), None);
    assert!(ha.stop_pending, "failed leader restart must keep fencing");
    let snaps = published.lock().unwrap();
    assert!(
        snaps
            .iter()
            .any(|s| !s.is_leader && s.pg_in_recovery.is_none()),
        "must publish not-primary before/after the stop attempt: {snaps:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_restart_command_with_stale_is_leader_prepares_standby_start() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "c3-restart-stale-leader",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
        None,
    );
    // Last cycle's flag says leader, but the lock is node1's in this view.
    ha.is_leader = true;
    ha.cluster = leader_cluster("node1", "node2");

    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(resp.message.starts_with("Stop failed"), "{}", resp.message);
    assert!(dir.join("standby.signal").is_file());
    assert!(marker(&dir).is_some());
    assert!(ha.stop_pending, "the not-holding branch was taken");
    let _ = std::fs::remove_dir_all(&dir);
}
// ─────────── Hung PostgreSQL: bounded calls and the unobserved lock holder ───────────
/// `touch_member` (which reads the WAL position) and `primary_timeline_id`
/// were unbounded: against a server that accepts and never answers they
/// blocked the HA loop. Now they return within the call bound.
#[tokio::test(start_paused = true)]
async fn test_touch_member_and_timeline_read_return_when_postgres_never_answers() {
    let port = silent_pg_port().await;
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "hung-touch",
        dcs,
        Some(false),
        false,
        None,
        port,
    );
    let start = tokio::time::Instant::now();
    assert!(
        ha.touch_member().await.is_ok(),
        "the heartbeat is still published"
    );
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(5));
    assert_eq!(
        ha.wal_sample.lock().unwrap().as_ref().map(|s| s.position),
        None
    );
    let start = tokio::time::Instant::now();
    assert!(ha.primary_timeline_id().await.is_err());
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(5));
    let _ = std::fs::remove_dir_all(&dir);
}
fn renewals(dcs: &MockDcs) -> usize {
    dcs.leader_renewals
        .load(std::sync::atomic::Ordering::SeqCst)
}
/// The lock holder's PostgreSQL never answers (an accepted connection and
/// silence). The holder does not renew the lock at all, so the lease runs out
/// after the last renewal and the existing lease fence runs at the lease
/// deadline (ttl 30 - safety_margin 5), the moment the unbounded calls used to
/// produce. Fails if the holder renews while it cannot observe PostgreSQL.
#[tokio::test(start_paused = true)]
async fn test_holder_with_hung_postgres_does_not_renew_and_fences_at_the_lease_deadline() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.set_cluster(leader_cluster("test_node", "node2"));
    let port = silent_pg_port().await;
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "hung-holder",
        dcs.clone(),
        Some(false),
        false,
        None,
        port,
    );
    preset_auto_conf(&dir, "old");
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;
    ha.extend_leader_lease(LeaseAnchor::now());
    let start = tokio::time::Instant::now();
    let result = ha.run_cycle_bounded().await;
    let elapsed = start.elapsed();
    assert_eq!(renewals(&dcs), 0, "the lock was renewed without PostgreSQL");
    assert!(
        elapsed >= std::time::Duration::from_secs(25)
            && elapsed <= std::time::Duration::from_secs(26),
        "{elapsed:?}"
    );
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("leader lease expired")),
        "got: {result}"
    );
    assert_lease_fenced(&dir, &ha);
    assert_eq!(
        lock_held_by(&dcs).as_deref(),
        Some("test_node"),
        "the lock is left to expire"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
/// A lock holder with no lease (this process has not renewed yet, e.g. right
/// after a restart while its lock is still in the DCS) and a PostgreSQL that
/// does not answer: there is no expiry to wait for, so it fences at once
/// instead of waiting forever, and never renews.
#[tokio::test(start_paused = true)]
async fn test_holder_without_a_lease_and_hung_postgres_fences_instead_of_waiting() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.set_cluster(leader_cluster("test_node", "node2"));
    let port = silent_pg_port().await;
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "hung-holder-no-lease",
        dcs.clone(),
        Some(false),
        false,
        None,
        port,
    );
    preset_auto_conf(&dir, "old");
    ha.cluster = leader_cluster("test_node", "node2");
    assert_eq!(ha.leader_lease, None);
    let result = tokio::time::timeout(std::time::Duration::from_secs(120), ha.run_cycle_bounded())
        .await
        .expect("the cycle must not wait without end");
    assert_eq!(renewals(&dcs), 0);
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("leader lease expired")),
        "got: {result}"
    );
    assert_lease_fenced(&dir, &ha);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A glitch shorter than the lease: the holder skips the renewals while
/// PostgreSQL does not answer, is not fenced, and renews as soon as an
/// observation succeeds. Real time (the stand-in server is a real socket):
/// ttl 4, safety_margin 1 gives a 3 s lease, the glitch lasts about 1.5 s.
#[tokio::test]
async fn test_short_unobserved_glitch_skips_renewal_without_fencing() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.set_cluster(leader_cluster("test_node", "node2"));
    dcs.lock_ttl.store(4, std::sync::atomic::Ordering::SeqCst);
    let (port, answering) = flaky_pg_port().await;
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "glitch-holder",
        dcs.clone(),
        Some(false),
        false,
        None,
        port,
    );
    ha.config.watchdog.safety_margin = 1;
    preset_auto_conf(&dir, "old");
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;
    ha.extend_leader_lease(LeaseAnchor::now());
    let recover = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        answering.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    let start = std::time::Instant::now();
    let result = ha.run_cycle_bounded().await;
    let elapsed = start.elapsed();
    let _ = recover.await;
    assert!(
        elapsed >= std::time::Duration::from_millis(1400),
        "renewed before PostgreSQL answered: {elapsed:?}"
    );
    assert!(
        !matches!(result, CycleResult::Error(ref m) if m.contains("leader lease expired")),
        "fenced: {result}"
    );
    assert!(
        renewals(&dcs) >= 1,
        "the renewal resumed after the glitch: {result}"
    );
    assert!(ha.is_leader());
    assert!(!dir.join("standby.signal").exists(), "not fenced");
    assert!(marker(&dir).is_none());
    assert_eq!(ha.postgresql.observed_in_recovery(), Some(false));
    let _ = std::fs::remove_dir_all(&dir);
}
/// A node without the lock is not held back (it follows or campaigns as
/// before), and pause mode keeps renewing (W1: no lease fence under pause,
/// so waiting for an answer would hold the lock without end).
#[tokio::test(start_paused = true)]
async fn test_unobserved_postgres_does_not_hold_back_a_follower_or_a_paused_holder() {
    let port = silent_pg_port().await;
    // No lock: only the holder's branch waits.
    let dcs = Arc::new(MockDcs::with_leader("node2"));
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "unobserved-follower",
        dcs.clone(),
        None,
        true,
        None,
        port,
    );
    ha.cluster = leader_cluster("node2", "test_node");
    let start = tokio::time::Instant::now();
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        ha.process_healthy_cluster(),
    )
    .await;
    assert!(r.is_ok(), "the follower waited");
    assert!(start.elapsed() < std::time::Duration::from_secs(20));
    assert_eq!(renewals(&dcs), 0);
    let _ = std::fs::remove_dir_all(&dir);
    // Holder under pause: renews at once.
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "unobserved-paused",
        dcs.clone(),
        None,
        false,
        None,
        port,
    );
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_paused = true;
    assert!(!ha.holder_pg_unobserved());
    let r = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        ha.process_healthy_cluster(),
    )
    .await;
    assert!(r.is_ok(), "the paused holder waited");
    assert_eq!(renewals(&dcs), 1);
    assert!(!dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}
/// A holder whose PostgreSQL stop failed (graceful shutdown or switchover)
/// keeps the lock on purpose, so no other node promotes while that PostgreSQL
/// may still be writable. It keeps renewing even when PostgreSQL does not
/// answer, and is not fenced. Fails if the unobserved rule also applies here.
#[tokio::test(start_paused = true)]
async fn test_holder_with_a_failed_stop_keeps_renewing_when_postgres_does_not_answer() {
    let port = silent_pg_port().await;
    for (label, shutting_down, stop_pending) in [
        ("failed-stop-pending", false, true),
        ("failed-stop-shutdown", true, true),
        ("shutdown-unobserved", true, false),
    ] {
        let dcs = Arc::new(MockDcs::with_leader("test_node"));
        let (mut ha, dir, _tx) =
            identity_test_ha_on_port("test_node", label, dcs.clone(), None, false, None, port);
        ha.cluster = leader_cluster("test_node", "node2");
        ha.is_leader = true;
        ha.extend_leader_lease(LeaseAnchor::now());
        ha.shutting_down = shutting_down;
        ha.stop_pending = stop_pending;
        assert!(!ha.holder_pg_unobserved(), "{label}");
        let r = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            ha.process_healthy_cluster(),
        )
        .await;
        assert!(r.is_ok(), "{label}: the holder waited instead of renewing");
        assert_eq!(renewals(&dcs), 1, "{label}");
        assert!(!dir.join("standby.signal").exists(), "{label}: fenced");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
