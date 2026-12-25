//! Tests grouped by theme; shared fixtures live in `tests/mod.rs`.
use super::*;
#[tokio::test]
async fn test_marked_standby_behind_cluster_timeline_stands_aside() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-marked-behind",
        dcs.clone(),
        Some(true),
        true,
    );
    write_marker(&dir);
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 1)], Some(3));

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        follower_msg(&result).contains("is not shown to be the latest timeline 3"),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs), None);
    assert!(dcs.timeline_writes().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_standby_stands_aside_without_stopping() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-marked-no-stop",
        dcs.clone(),
        Some(true),
        true,
    );
    write_marker(&dir);
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 2)], Some(3));

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        follower_msg(&result).contains("is not shown to be the latest timeline 3"),
        "got: {result}"
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "not stopped"
    );
    assert!(!ha.stop_pending);
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_standby_at_cluster_timeline_takes_part() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) =
        identity_test_ha("test_node", "c4-marked-at", dcs.clone(), Some(true), true);
    write_marker(&dir);
    put_history(&dir, 3);
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 3)], Some(3));
    ha.cluster.timeline = dcs.timeline_value();

    let result = ha.process_unhealthy_cluster().await;

    // Won the lock (a marker does not matter on the latest timeline) and
    // recorded a pending promote on base 3 before promote; no pg_ctl.
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Promote failed")),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let writes = dcs.timeline_writes();
    assert_eq!(writes.len(), 1);
    let p = writes[0].pending.as_ref().expect("pending promote");
    assert_eq!((p.node.as_str(), p.base_timeline), ("test_node", 3));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_unmarked_standby_behind_timeline_stands_aside() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-unmarked-behind",
        dcs.clone(),
        Some(true),
        true,
    );
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 1)], Some(3));

    let result = ha.process_unhealthy_cluster().await;

    // I3: no marker, but behind: promoting would reuse timeline 2 and drop
    // the newer history.
    assert!(
        follower_msg(&result).contains("timeline 1 is not shown to be the latest timeline 3"),
        "got: {result}"
    );
    assert!(!ha.is_leader());
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_standby_without_key_compares_member_timelines() {
    // Without a record the latest is inferred only when every node
    // reported; then the highest history decides.
    for (own, nodes, takes_part) in [(1, Some(2), false), (2, Some(2), true), (2, None, false)] {
        let dcs = Arc::new(MockDcs::new());
        let label = format!("c4-marked-nokey-{own}");
        let (mut ha, dir) = identity_test_ha("test_node", &label, dcs.clone(), Some(true), true);
        write_marker(&dir);
        // node2 has less WAL, so only the timeline gate decides.
        ha.cluster = unlocked(
            vec![
                member_with_tl("test_node", 100, own),
                member_with_tl("node2", 50, 2),
            ],
            None,
        );
        ha.cluster.dcs_nodes = nodes;

        let result = ha.process_unhealthy_cluster().await;

        assert_eq!(ha.is_leader(), takes_part, "own {own}: {result}");
        if !takes_part {
            let expected = if nodes.is_some() {
                "timeline 1 is not shown to be the latest timeline 2"
            } else {
                "the latest timeline is unknown"
            };
            assert!(follower_msg(&result).contains(expected), "got: {result}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn test_marked_standby_with_unknown_own_timeline_stands_aside() {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-marked-unknown",
        dcs.clone(),
        Some(true),
        true,
    );
    write_marker(&dir);
    ha.cluster = unlocked(
        vec![Member {
            timeline: None,
            lineage: None,
            ..running_member("test_node", 100)
        }],
        Some(1),
    );

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        follower_msg(&result).contains("no timeline evidence published"),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_primary_behind_is_stopped_not_left_writable() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-marked-primary",
        dcs.clone(),
        Some(false),
        false,
    );
    write_marker(&dir);
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 2)], Some(3));

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.starts_with("stop failed for an ineligible primary")),
        "got: {result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(dir.join("standby.signal").is_file(), "signal before stop");
    let m = marker(&dir).unwrap();
    assert!(m.contains("not eligible for the election"), "{m}");
    assert!(ha.stop_pending);
    assert_eq!(lock_held_by(&dcs), None);

    // Next cycle: unobserved with a pending stop → fenced again, not Wait.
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
async fn test_marked_primary_stop_success_stands_aside() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "test_node",
        "c4-marked-primary-stopped",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    write_marker(&dir);
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 2)], Some(3));

    let result = ha.process_unhealthy_cluster().await;

    let msg = follower_msg(&result);
    assert!(
        msg.contains("is not shown to be the latest timeline 3"),
        "{msg}"
    );
    assert!(msg.ends_with("; stopped PostgreSQL"), "{msg}");
    assert!(!ha.postgresql().is_running());
    assert!(!ha.stop_pending);
    assert!(dir.join("standby.signal").is_file());
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_promote_records_pending_before_promote() {
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
    let (mut ha, dir) =
        identity_test_ha("test_node", "c4-promote-tl", dcs.clone(), Some(true), true);
    put_history(&dir, 2);
    ha.cluster = self_led(Some(2), Some(2));
    ha.cluster.timeline = dcs.timeline_value();

    let result = ha.process_healthy_cluster().await;

    // Pending written before promote; a failed promote leaves it (it
    // keeps other nodes out) and the confirmed timeline stays 2.
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Promote failed")),
        "got: {result}"
    );
    let stored = dcs.timeline_value();
    let r = stored.record().expect("record");
    assert_eq!(r.id(), test_record(2).id());
    let p = r.pending.as_ref().expect("pending");
    assert_eq!(
        (p.node.as_str(), p.base_timeline, p.base_begin),
        ("test_node", 2, tl_begin(2))
    );
    assert_eq!(p.postmaster_start, Some(fake_run()));
    assert_eq!(ha.promote_pending.as_ref(), Some(p));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_promote_retry_reuses_the_pending_entry() {
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-promote-retry",
        dcs.clone(),
        Some(true),
        true,
    );
    put_history(&dir, 2);
    ha.cluster = self_led(Some(2), Some(2));
    ha.cluster.timeline = dcs.timeline_value();

    let _ = ha.process_healthy_cluster().await;
    ha.cluster.timeline = dcs.timeline_value();
    ha.postgresql.set_observed_in_recovery(Some(true));
    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Promote failed")),
        "got: {result}"
    );
    assert_eq!(dcs.timeline_writes().len(), 1, "written once per lock term");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_promote_not_attempted_when_timeline_write_fails() {
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
    dcs.fail_timeline_writes();
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-promote-tl-fail",
        dcs.clone(),
        Some(true),
        true,
    );
    put_history(&dir, 2);
    ha.cluster = self_led(Some(2), Some(2));
    ha.cluster.timeline = dcs.timeline_value();

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.starts_with("not promoting: could not record the pending promote")),
        "got: {result}"
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "promote not called"
    );
    assert_eq!(dcs.timeline_value(), rec(2));
    assert_eq!(ha.promote_pending, None);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A stored `/config` that fails to parse, on a node with NO valid
/// baseline (restart / new node): before PR4 this read as async and the
/// leader cleared `synchronous_standby_names`. Now nothing is touched.
#[tokio::test]
async fn test_invalid_config_without_baseline_leaves_sync_replication_alone() {
    let (mut ha, dir, dcs, pg) = leader_on_fake_pg("cfg-fresh-leader").await;
    store_config(&dcs, OLD_BOOL_CONFIG);
    ha.process_dynamic_config().await;
    assert!(ha.dynamic_config_state.sync_config_unresolved());
    let reason = ha
        .dynamic_config_state
        .invalid
        .as_ref()
        .unwrap()
        .reason
        .clone();
    assert!(
        reason.contains("synchronous_mode: invalid value true"),
        "{reason}"
    );
    assert!(
        reason.contains(r#"expected one of "async", "sync", "quorum" (lowercase)"#),
        "{reason}"
    );
    assert!(!ha.dynamic_config_state.has_baseline);
    ha.enforce_synchronous_replication().await;
    assert!(pg.queries().is_empty(), "no query: {:?}", pg.queries());
    assert!(pg_ctl_calls(&dir).is_empty());
    assert!(dcs.sync_writes.lock().unwrap().is_empty());
    assert_eq!(ha.applied_sync_standby_names, None);
    // The control: the same leader with a VALID async config does clear it.
    store_config(&dcs, r#"{"synchronous_mode": "async"}"#);
    ha.process_dynamic_config().await;
    assert!(!ha.dynamic_config_state.sync_config_unresolved());
    ha.enforce_synchronous_replication().await;
    assert!(
        pg.queries()
            .iter()
            .any(|q| q.contains("synchronous_standby_names TO ''")),
        "{:?}",
        pg.queries()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A running node keeps its last valid configuration when the stored
/// document turns invalid (a hand edit).
#[tokio::test]
async fn test_invalid_config_keeps_the_last_valid_configuration() {
    for good in [SynchronousMode::Sync, SynchronousMode::Quorum] {
        let (mut ha, dir, dcs, pg) = leader_on_fake_pg("cfg-baseline").await;
        store_config(
            &dcs,
            &format!(r#"{{"synchronous_mode": "{good}", "ttl": 40}}"#),
        );
        ha.process_dynamic_config().await;
        assert_eq!(ha.dynamic_config_state.last_config.sync_mode(), good);
        store_config(&dcs, r#"{"synchronous_mode": "Sync", "ttl": 50}"#);
        ha.process_dynamic_config().await;
        assert_eq!(ha.dynamic_config_state.last_config.sync_mode(), good);
        assert_eq!(
            ha.dynamic_config_state.last_config.ttl,
            Some(40),
            "not applied"
        );
        assert!(ha.dynamic_config_state.invalid.is_some());
        assert!(!ha.dynamic_config_state.sync_config_unresolved());
        assert_eq!(ha.effective_sync_mode(), good);
        if good == SynchronousMode::Sync {
            ha.enforce_synchronous_replication().await;
            let q = pg.queries();
            assert!(
                q.iter().all(|q| !q.contains("TO ''")),
                "synchronous_standby_names must not be cleared: {q:?}"
            );
            assert!(q.iter().any(|q| q.contains("FIRST 1")), "{q:?}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// With no baseline a leaderless node does not campaign and is not
/// "healthiest"; once the document is valid it behaves as before.
#[tokio::test]
async fn test_invalid_config_without_baseline_blocks_the_election() {
    let build = |label: &str| {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = identity_test_ha("test_node", label, dcs.clone(), Some(true), true);
        ha.cluster = Cluster {
            timeline: rec(1),
            leader: None,
            members: vec![running_member("test_node", 1000)],
            ..Default::default()
        };
        (ha, dir, dcs)
    };
    // Control: valid async config, the lone standby takes the lock.
    let (mut ha, dir, dcs) = build("cfg-elect-valid");
    store_config(&dcs, r#"{"synchronous_mode": "async"}"#);
    ha.process_dynamic_config().await;
    assert!(ha.is_healthiest_node());
    let _ = ha.process_unhealthy_cluster().await;
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
    // Invalid, no baseline.
    let (mut ha, dir, dcs) = build("cfg-elect-invalid");
    store_config(&dcs, OLD_BOOL_CONFIG);
    ha.process_dynamic_config().await;
    assert!(!ha.is_healthiest_node());
    assert!(!ha.has_switchover_successor());
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.contains("invalid /config")),
        "{result}"
    );
    assert_eq!(lock_held_by(&dcs), None, "no lock acquisition");
    // Fixing the document recovers the node.
    store_config(&dcs, r#"{"synchronous_mode": "quorum"}"#);
    ha.process_dynamic_config().await;
    assert!(!ha.dynamic_config_state.sync_config_unresolved());
    assert!(ha.dynamic_config_state.invalid.is_none());
    assert_eq!(ha.effective_sync_mode(), SynchronousMode::Quorum);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_invalid_config_without_baseline_rejects_failover_candidates() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        "cfg-candidate",
        dcs.clone(),
        Some(false),
        false,
        None,
    );
    ha.is_leader = true;
    ha.cluster = leader_cluster("node1", "node2");
    dcs.mirror_cluster(&ha.cluster);
    store_config(&dcs, OLD_BOOL_CONFIG);
    ha.process_dynamic_config().await;
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Failover {
            candidate: Some("node2".into()),
        },
    )
    .await;
    assert_eq!(resp.status, CommandStatus::Rejected, "{}", resp.message);
    assert!(
        resp.message.contains("stored /config is invalid"),
        "{}",
        resp.message
    );
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A transient `get_config_value` error on the first cycle (no baseline)
/// used to read the defaults, i.e. async: the leader cleared
/// `synchronous_standby_names`. Now it is the same safe state as an
/// invalid document without a baseline, with one rate-limited ERROR.
#[tokio::test]
async fn test_config_read_error_without_baseline_makes_no_sync_decision() {
    let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(ErrorCounter(errors.clone()));
    let (mut ha, dir, dcs, pg) = leader_on_fake_pg("cfg-readerr-leader").await;
    store_config(&dcs, r#"{"synchronous_mode": "sync"}"#);
    fail_config_reads(&dcs, true);
    for _ in 0..3 {
        ha.process_dynamic_config().await;
        assert!(ha.dynamic_config_state.sync_config_unresolved());
        assert!(!ha.dynamic_config_state.has_baseline);
        ha.enforce_synchronous_replication().await;
    }
    assert!(
        pg.queries().is_empty(),
        "no ALTER SYSTEM: {:?}",
        pg.queries()
    );
    assert!(pg_ctl_calls(&dir).is_empty(), "no reload");
    assert!(dcs.sync_writes.lock().unwrap().is_empty(), "no /sync write");
    assert_eq!(ha.applied_sync_standby_names, None);
    assert_eq!(
        errors.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "one ERROR for three failed cycles (rate limited)"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The election side of the same state: no campaign, not healthiest, no
/// candidate accepted, no lock attempt.
#[tokio::test]
async fn test_config_read_error_without_baseline_blocks_the_election() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "cfg-readerr-elect",
        dcs.clone(),
        Some(true),
        true,
    );
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: None,
        members: vec![running_member("test_node", 1000)],
        ..Default::default()
    };
    fail_config_reads(&dcs, true);
    ha.process_dynamic_config().await;
    assert!(!ha.is_healthiest_node());
    assert!(!ha.has_switchover_successor());
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.contains("invalid /config")),
        "{result}"
    );
    assert_eq!(lock_held_by(&dcs), None, "no lock attempt");
    // (g) The next successful read restores the normal path.
    fail_config_reads(&dcs, false);
    ha.process_dynamic_config().await;
    assert!(!ha.dynamic_config_state.sync_config_unresolved());
    assert!(ha.dynamic_config_state.has_baseline);
    assert!(ha.is_healthiest_node());
    let _ = ha.process_unhealthy_cluster().await;
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// (g) A leader that could not read `/config` resumes enforcing the stored
/// mode as soon as a read works, and logs "valid again" state cleanly.
#[tokio::test]
async fn test_config_read_recovery_restores_sync_enforcement() {
    let (mut ha, dir, dcs, pg) = leader_on_fake_pg("cfg-readerr-recover").await;
    store_config(&dcs, r#"{"synchronous_mode": "sync"}"#);
    fail_config_reads(&dcs, true);
    ha.process_dynamic_config().await;
    ha.enforce_synchronous_replication().await;
    assert!(pg.queries().is_empty());
    fail_config_reads(&dcs, false);
    ha.process_dynamic_config().await;
    assert!(!ha.dynamic_config_state.sync_config_unresolved());
    assert_eq!(ha.effective_sync_mode(), SynchronousMode::Sync);
    ha.enforce_synchronous_replication().await;
    let q = pg.queries();
    assert!(q.iter().any(|q| q.contains("FIRST 1")), "{q:?}");
    assert!(q.iter().all(|q| !q.contains("TO ''")), "{q:?}");
    // A new failure after the baseline is rate limited from scratch only
    // while there is no baseline: with one, nothing becomes unresolved.
    fail_config_reads(&dcs, true);
    ha.process_dynamic_config().await;
    assert!(!ha.dynamic_config_state.sync_config_unresolved());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A failed read WITH a valid baseline keeps the baseline: the last valid
/// mode stays in force and the leader keeps enforcing it (no ERROR, the
/// per-cycle warning is unchanged).
#[tokio::test]
async fn test_config_read_error_with_baseline_keeps_the_baseline() {
    for good in [SynchronousMode::Sync, SynchronousMode::Quorum] {
        let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let _guard = tracing::subscriber::set_default(ErrorCounter(errors.clone()));
        let (mut ha, dir, dcs, pg) = leader_on_fake_pg("cfg-readerr-baseline").await;
        store_config(&dcs, &format!(r#"{{"synchronous_mode": "{good}"}}"#));
        ha.process_dynamic_config().await;
        assert_eq!(ha.effective_sync_mode(), good);
        fail_config_reads(&dcs, true);
        // The stored document changes too, but cannot be read.
        store_config(&dcs, r#"{"synchronous_mode": "async"}"#);
        for _ in 0..3 {
            ha.process_dynamic_config().await;
            assert!(ha.dynamic_config_state.has_baseline);
            assert!(!ha.dynamic_config_state.sync_config_unresolved());
            assert_eq!(ha.effective_sync_mode(), good, "baseline kept");
        }
        assert_eq!(errors.load(std::sync::atomic::Ordering::SeqCst), 0);
        if good == SynchronousMode::Sync {
            ha.enforce_synchronous_replication().await;
            let q = pg.queries();
            assert!(q.iter().all(|q| !q.contains("TO ''")), "{q:?}");
            assert!(q.iter().any(|q| q.contains("FIRST 1")), "{q:?}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// No `/config` key at all is a legitimate async baseline.
#[tokio::test]
async fn test_absent_config_is_an_async_baseline() {
    let (mut ha, dir, _dcs, pg) = leader_on_fake_pg("cfg-absent").await;
    ha.process_dynamic_config().await;
    assert!(ha.dynamic_config_state.has_baseline);
    assert!(!ha.dynamic_config_state.sync_config_unresolved());
    assert_eq!(ha.effective_sync_mode(), SynchronousMode::Async);
    ha.enforce_synchronous_replication().await;
    assert!(pg.queries().iter().any(|q| q.contains("TO ''")));
    let _ = std::fs::remove_dir_all(&dir);
}

/// PATCH-style runtime switching through the real setting reaches every
/// executor transition: async -> sync -> quorum -> sync -> async.
#[tokio::test]
async fn test_switching_the_setting_at_runtime_reaches_the_executor_transitions() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = identity_test_ha("test_node", "sw-runtime", dcs, Some(false), false);
    ha.is_leader = true;
    let mut cluster = leader_cluster("test_node", "node2");
    // A Priority /sync of this leader.
    let prio = SyncState {
        leader: "test_node".into(),
        sync_standby: Some("node2".into()),
        quorum: 1,
        kind: Default::default(),
    };
    let quorum = SyncState {
        kind: crate::cluster::SyncKind::Quorum,
        ..prio.clone()
    };
    let set = |ha: &mut Ha, m: SynchronousMode| {
        ha.dynamic_config_state.apply_new_config(GlobalConfig {
            synchronous_mode: Some(m),
            ..Default::default()
        });
    };
    // (setting, /sync as stored, executor drives?)
    let steps: [(SynchronousMode, Option<SyncState>, bool); 6] = [
        (SynchronousMode::Async, None, false),
        (SynchronousMode::Sync, Some(prio.clone()), false),
        // T8: the setting says quorum over a Priority /sync.
        (SynchronousMode::Quorum, Some(prio.clone()), true),
        // quorum in force.
        (SynchronousMode::Quorum, Some(quorum.clone()), true),
        // T9: back to sync while /sync is still Quorum: the executor takes it back.
        (SynchronousMode::Sync, Some(quorum.clone()), true),
        // T7: async while /sync is still Quorum.
        (SynchronousMode::Async, Some(quorum), true),
    ];
    for (mode, sync, drives) in steps {
        set(&mut ha, mode);
        cluster.sync_state = sync;
        ha.cluster = cluster.clone();
        assert_eq!(ha.effective_sync_mode(), mode);
        assert_eq!(
            ha.quorum_executor_applies(),
            drives,
            "{mode} {:?}",
            ha.cluster.sync_state
        );
    }
    // Once the Priority /sync is back, async and sync do not touch it.
    for mode in [SynchronousMode::Sync, SynchronousMode::Async] {
        set(&mut ha, mode);
        ha.cluster.sync_state = Some(prio.clone());
        assert!(!ha.quorum_executor_applies());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// BEHAVIOURAL GOLDEN (Priority and Off), part 1: the observable calls of
/// the promote path up to `pg_ctl promote` with no PostgreSQL server
/// behind the port (`observe_recovery` fails). Part 2,
/// `test_priority_promote_path_golden_past_promote`, answers the queries
/// with a fake server and follows the path to the end. The
/// pre-promote write must add NOTHING here: one pending record in
/// `/timeline`, exactly one `pg_ctl` call (`promote`), no `/sync` write,
/// no `ALTER SYSTEM`, the lock kept.
#[tokio::test]
async fn test_priority_promote_path_golden_sequence() {
    let priority_sync = SyncState {
        leader: "old_leader".into(),
        sync_standby: Some("node2,node3".into()),
        quorum: 1,
        kind: Default::default(),
    };
    let cases = [
        ("golden-off", None, None),
        ("golden-off-false", Some(SynchronousMode::Async), None),
        ("golden-priority-nosync", Some(SynchronousMode::Sync), None),
        (
            "golden-priority",
            Some(SynchronousMode::Sync),
            Some(priority_sync),
        ),
    ];
    for (label, mode, sync) in cases {
        let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
        let (mut ha, dir) = promoting_ha(label, dcs.clone(), mode, sync);
        let result = ha.process_healthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Error(ref m)
                    if m.starts_with("promote reported success but PostgreSQL is")),
            "{label}: got {result}"
        );
        assert_eq!(
            pg_ctl_calls(&dir),
            vec![format!("promote -D {} -w", dir.display())],
            "{label}: exactly one pg_ctl call, the promote"
        );
        let writes = dcs.timeline_writes();
        assert_eq!(writes.len(), 1, "{label}: one pending record");
        assert!(
            writes[0].pending.is_some(),
            "{label}: the record is a pending promote"
        );
        assert!(
            dcs.sync_writes.lock().unwrap().is_empty(),
            "{label}: no /sync write on the promote path"
        );
        assert_eq!(
            lock_held_by(&dcs).as_deref(),
            Some("test_node"),
            "{label}: the lock is kept"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
/// BEHAVIOURAL GOLDEN (Priority and Off), part 2 (the PR3c open item):
/// the whole promote path past `pg_ctl promote` against a fake PostgreSQL
/// that speaks the simple query protocol: `observe_recovery`,
/// `confirm_promote` (the `/timeline` record), `touch_member` and
/// `enforce_synchronous_replication`, with the exact SQL in order, the
/// `pg_ctl` calls and the `/sync` writes.
#[tokio::test]
async fn test_priority_promote_path_golden_past_promote() {
    let recovery = "SELECT pg_is_in_recovery()";
    let timeline = "SELECT pg_walfile_name(pg_current_wal_lsn())";
    let wal_status = "SELECT pg_current_wal_lsn() - '0/0', pg_walfile_name(pg_current_wal_lsn())";
    let repl = "SELECT application_name, flush_lsn - '0/0' FROM pg_stat_replication";
    let flush = "SELECT pg_current_wal_flush_lsn() - '0/0'";
    let node2 = || running_member("node2", 100);
    let priority_sync = || SyncState {
        leader: "old_leader".into(),
        sync_standby: Some("node2,node3".into()),
        quorum: 1,
        kind: Default::default(),
    };
    // (label, mode, /sync, node2 is a member)
    let cases = [
        ("gp-off", None, None, false),
        ("gp-async", Some(SynchronousMode::Async), None, true),
        ("gp-sync-nosync", Some(SynchronousMode::Sync), None, true),
        (
            "gp-sync-priority",
            Some(SynchronousMode::Sync),
            Some(priority_sync()),
            true,
        ),
    ];
    for (label, mode, sync, with_node2) in cases {
        let pg = fresh_primary_pg(&[("node2", "8192")]).await;
        let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
        let (mut ha, dir) = promoting_ha_with(
            label,
            dcs.clone(),
            mode,
            sync,
            FakeBin::PgCtlPromotes,
            pg.port,
        );
        if with_node2 {
            ha.cluster.members.push(node2());
        }
        let result = ha.process_healthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Leader(ref m) if m.starts_with("promoted to primary")),
            "{label}: got {result}"
        );
        // Promoted and observed: Primary, out of recovery.
        assert_eq!(
            ha.postgresql().observed_in_recovery(),
            Some(false),
            "{label}"
        );
        assert_eq!(ha.postgresql().role(), &MemberRole::Primary, "{label}");
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"), "{label}");
        // `/timeline`: the pending record, then the confirmed one on timeline 3.
        let writes = dcs.timeline_writes();
        assert_eq!(writes.len(), 2, "{label}: pending, then confirmed");
        assert!(writes[0].pending.is_some(), "{label}");
        assert_eq!(
            (
                writes[1].timeline,
                writes[1].begin,
                writes[1].pending.is_none()
            ),
            (3, 0x3000, true),
            "{label}"
        );
        assert_eq!(writes[1].primary, "test_node", "{label}");
        // `touch_member` wrote this node's member record.
        assert_eq!(
            dcs.touch_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "{label}: touch_member"
        );
        let sql = pg.queries();
        let calls = pg_ctl_calls(&dir);
        let promote = format!("promote -D {} -w", dir.display());
        let reload = format!("reload -D {}", dir.display());
        let sync_writes = dcs.sync_writes.lock().unwrap().clone();
        match mode {
            // Async: nothing synchronous; the empty value is installed once.
            None | Some(SynchronousMode::Async) => {
                assert_eq!(
                    sql,
                    vec![
                        recovery,
                        timeline,
                        recovery,
                        wal_status,
                        "ALTER SYSTEM SET synchronous_standby_names TO ''"
                    ],
                    "{label}"
                );
                assert_eq!(calls, vec![promote, reload], "{label}");
                assert!(sync_writes.is_empty(), "{label}: no /sync write");
            }
            // Sync: FIRST 1 (...) installed, then /sync grown (D10: the
            // Priority wire form, `quorum` = N, no `kind` key).
            Some(SynchronousMode::Sync) => {
                assert_eq!(
                    sql,
                    vec![
                        recovery,
                        timeline,
                        recovery,
                        wal_status,
                        repl,
                        flush,
                        "ALTER SYSTEM SET synchronous_standby_names TO 'FIRST 1 (\"node2\")'"
                    ],
                    "{label}"
                );
                assert!(!sql.iter().any(|q| q.contains("ANY")), "{label}");
                assert_eq!(calls, vec![promote, reload], "{label}");
                assert_eq!(sync_writes.len(), 1, "{label}: one /sync write");
                let v: serde_json::Value = serde_json::from_str(&sync_writes[0]).unwrap();
                assert_eq!(v["leader"], "test_node", "{label}");
                assert_eq!(v["sync_standby"], "node2", "{label}");
                assert_eq!(v["quorum"], 1, "{label}: D10, quorum = N");
                assert!(
                    v.get("kind").is_none(),
                    "{label}: no kind on the Priority form"
                );
            }
            Some(SynchronousMode::Quorum) => unreachable!(),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `quorum` with a Priority or absent `/sync`: the promote path installs
/// nothing before `pg_ctl promote` (no pre-promote write), and the
/// executor's first cycle after it only reloads.
#[tokio::test]
async fn test_quorum_promote_path_with_a_non_quorum_sync_first_cycle() {
    let priority_sync = SyncState {
        leader: "old_leader".into(),
        sync_standby: Some("node2,node3".into()),
        quorum: 1,
        kind: Default::default(),
    };
    for (label, sync) in [("gq-none", None), ("gq-priority", Some(priority_sync))] {
        let pg = fresh_primary_pg(&[("node2", "8192")]).await;
        let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
        let (mut ha, dir) = promoting_ha_with(
            label,
            dcs.clone(),
            Some(SynchronousMode::Quorum),
            sync,
            FakeBin::PgCtlPromotes,
            pg.port,
        );
        ha.cluster.members.push(running_member("node2", 100));
        let result = ha.process_healthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Leader(ref m) if m.starts_with("promoted to primary")),
            "{label}: got {result}"
        );
        let sql = pg.queries();
        assert_eq!(
            sql,
            vec![
                "SELECT pg_is_in_recovery()",
                "SELECT pg_walfile_name(pg_current_wal_lsn())",
                "SELECT pg_is_in_recovery()",
                "SELECT pg_current_wal_lsn() - '0/0', pg_walfile_name(pg_current_wal_lsn())",
            ],
            "{label}: no ALTER SYSTEM and no replication query on the first cycle"
        );
        assert_eq!(
            pg_ctl_calls(&dir),
            vec![
                format!("promote -D {} -w", dir.display()),
                format!("reload -D {}", dir.display())
            ],
            "{label}"
        );
        assert!(dcs.sync_writes.lock().unwrap().is_empty(), "{label}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Decision 3: when the pre-promote write fails, do NOT promote, give the
/// lock back like the watchdog-arm failure, and record no pending promote.
/// Here the failure is the PostgreSQL connection (port 1).
#[tokio::test]
async fn test_pre_promote_failure_does_not_promote_and_releases_the_lock() {
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
    let sync = SyncState {
        leader: "old_leader".into(),
        sync_standby: Some("test_node,node2,node3".into()),
        quorum: 1,
        kind: crate::cluster::SyncKind::Quorum,
    };
    let (mut ha, dir) = promoting_ha(
        "pre-promote-fail",
        dcs.clone(),
        Some(SynchronousMode::Quorum),
        Some(sync),
    );
    ha.is_leader = true;
    let result = ha.process_healthy_cluster().await;
    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.starts_with("not promoting: pre-promote write failed")),
        "got: {result}"
    );
    assert!(pg_ctl_calls(&dir).is_empty(), "pg_ctl promote not called");
    assert!(dcs.timeline_writes().is_empty(), "no pending written");
    assert_eq!(ha.promote_pending, None);
    assert_eq!(lock_held_by(&dcs), None, "the lock is given back");
    assert!(!ha.is_leader());
    assert_eq!(ha.postgresql().observed_in_recovery(), Some(true));
    let _ = std::fs::remove_dir_all(&dir);
}
/// The one new call sits right after `arm_watchdog` and before
/// `record_pending_promote`, and its failure gives the lock back.
#[test]
fn test_pre_promote_call_order_in_promote_and_confirm() {
    let promote = body(include_str!("../mod.rs"), "async fn promote_and_confirm");
    assert_before(
        promote,
        "self.arm_watchdog()",
        "self.pre_promote_sync()",
        "arm_watchdog first",
    );
    assert_before(
        promote,
        "self.pre_promote_sync()",
        "self.record_pending_promote()",
        "no pending promote before the pre-promote write",
    );
    assert_before(
        promote,
        "self.pre_promote_sync()",
        "self.postgresql.promote()",
        "the write precedes pg_ctl promote",
    );
    assert_eq!(promote.matches("pre_promote_sync()").count(), 1);
    let on_err = section(
        promote,
        "self.pre_promote_sync()",
        &["self.record_pending_promote()"],
    );
    assert!(on_err.contains("self.release_lock_as_standby().await"));
    assert!(on_err.contains("return CycleResult::Error"));
}
#[tokio::test]
async fn test_promote_not_attempted_when_the_record_changed() {
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
    let (mut ha, dir) =
        identity_test_ha("test_node", "c4-promote-cas", dcs.clone(), Some(true), true);
    put_history(&dir, 2);
    ha.cluster = self_led(Some(2), Some(2));
    // The cycle's view has an older version than the store.
    ha.cluster.timeline = ClusterTimeline::Record {
        record: test_record(2),
        version: 0,
    };

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("/timeline changed")),
        "got: {result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), Some(true));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_promote_not_attempted_without_timeline_evidence() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-promote-no-tl",
        dcs.clone(),
        Some(true),
        true,
    );
    ha.cluster = self_led(None, None);

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.starts_with("not promoting: the latest timeline is unknown")),
        "got: {result}"
    );
    assert!(dcs.timeline_writes().is_empty());
    assert_eq!(ha.postgresql().observed_in_recovery(), Some(true));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_promote_refused_when_local_history_is_not_the_latest() {
    // I1: this node's newest history is 2 but the record says 3; PG would
    // name the new timeline 3 again.
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(3));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "c4-promote-behind",
        dcs.clone(),
        Some(true),
        true,
    );
    put_history(&dir, 2);
    ha.cluster = self_led(Some(3), Some(3));
    ha.cluster.timeline = dcs.timeline_value();

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.contains("promoting would reuse a timeline number")),
        "got: {result}"
    );
    assert!(dcs.timeline_writes().is_empty());
    assert_eq!(ha.postgresql().observed_in_recovery(), Some(true));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_hold_does_not_fail_when_primary_timeline_unreadable() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) =
        identity_test_ha("test_node", "c4-hold-tl", dcs.clone(), Some(false), false);
    ha.cluster = self_led(Some(1), None);

    let result = ha.process_healthy_cluster().await;

    assert!(matches!(result, CycleResult::Leader(_)), "got: {result}");
    assert!(dcs.timeline_writes().is_empty(), "port 1: no timeline read");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_get_cluster_exposes_timeline() {
    let dcs = Arc::new(MockDcs::with_leader("node1").with_timeline(5));
    let (mut ha, dir) = identity_test_ha("node2", "c4-get-cluster-tl", dcs, Some(true), true);

    let _ = ha.run_cycle().await;

    assert_eq!(ha.cluster().timeline, rec(5));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_promote_pending_cleared_when_lock_lost() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir) = identity_test_ha("test_node", "c4-target-cleared", dcs, Some(true), true);
    ha.promote_pending = Some(some_pending());

    let _ = ha.run_cycle().await;

    assert_eq!(ha.promote_pending, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_promote_pending_kept_while_holding_the_lock() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) =
        identity_test_ha("test_node", "c4-target-kept", dcs.clone(), Some(true), true);
    ha.promote_pending = Some(some_pending());
    // Through the bounded entry point, under pause: an unobserved lock holder
    // would otherwise wait for an answer before renewing; paused it renews
    // and reaches the Wait decision.
    dcs.set_cluster(paused_leader_cluster("test_node", "node2"));

    let _ = tokio::time::timeout(std::time::Duration::from_secs(30), ha.run_cycle_bounded())
        .await
        .expect("the cycle ended");

    // The cycle observes again (port 1: unobserved → Wait), pending kept.
    assert_eq!(ha.promote_pending, Some(some_pending()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_acquisition_notes_pending_history_without_a_dcs_write() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node3", "h-acquire", dcs.clone(), Some(true), true);
    ha.cluster = Cluster {
        leader: None,
        timeline: rec(3),
        failover: Some(Failover {
            leader: Some("node1".into()),
            candidate: Some("node3".into()),
            scheduled_at: None,
        }),
        members: vec![
            member_with_tl("node1", 9000, 3),
            member_with_tl("node3", 1000, 3),
        ],
        ..Default::default()
    };
    let _ = ha.process_unhealthy_cluster().await;
    assert!(ha.is_leader());
    let pending = ha.pending_history.as_ref().expect("pending entry");
    assert_eq!(
        pending.event_type,
        crate::history::HistoryEventType::Switchover
    );
    assert_eq!(pending.old_leader.as_deref(), Some("node1"));
    assert_eq!(pending.prev_timeline, Some(3));
    assert_eq!(
        history_writes(&dcs),
        0,
        "the promote path never writes /history"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_classify_acquisition() {
    use crate::history::HistoryEventType as E;
    let tl = ClusterTimeline::Record {
        record: TimelineRecord {
            primary: "node1".into(),
            ..test_record(3)
        },
        version: 1,
    };
    let switchover = Failover {
        leader: Some("node1".into()),
        candidate: Some("node2".into()),
        scheduled_at: None,
    };
    let (t, old, _) =
        history_log::classify_acquisition(Some(&switchover), &ClusterTimeline::Absent);
    assert_eq!((t, old.as_deref()), (E::Switchover, Some("node1")));
    let manual = Failover {
        leader: None,
        candidate: Some("node2".into()),
        scheduled_at: None,
    };
    let (t, old, _) = history_log::classify_acquisition(Some(&manual), &tl);
    assert_eq!((t, old.as_deref()), (E::Failover, Some("node1")));
    let (t, old, _) = history_log::classify_acquisition(None, &tl);
    assert_eq!((t, old.as_deref()), (E::Failover, Some("node1")));
    let (t, old, _) = history_log::classify_acquisition(None, &ClusterTimeline::Absent);
    assert_eq!((t, old), (E::Failover, None));
}

#[tokio::test]
async fn test_hold_appends_pending_history_once() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = identity_test_ha("test_node", "h-append", dcs.clone(), Some(false), false);
    ha.cluster = self_led(Some(1), None);
    ha.pending_history = Some(pending_failover());
    let result = ha.process_healthy_cluster().await;
    assert!(matches!(result, CycleResult::Leader(_)), "got: {result}");
    let stored = stored_history(&dcs);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].new_leader.as_deref(), Some("test_node"));
    assert_eq!(stored[0].old_leader.as_deref(), Some("node1"));
    assert_eq!(stored[0].timestamp, 1_700_000_000);
    assert!(ha.pending_history.is_none());
    // Nothing pending: later Hold cycles do not write.
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(history_writes(&dcs), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_history_append_retries_on_version_conflict() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.history
        .conflicts
        .store(2, std::sync::atomic::Ordering::SeqCst);
    let (mut ha, dir) = identity_test_ha("test_node", "h-cas", dcs.clone(), Some(false), false);
    ha.cluster = self_led(Some(1), None);
    ha.pending_history = Some(pending_failover());
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(history_writes(&dcs), 3, "two conflicts, then success");
    assert_eq!(stored_history(&dcs).len(), 1);
    assert!(ha.pending_history.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_history_append_gives_up_after_bounded_conflicts_and_keeps_pending() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    dcs.history
        .conflicts
        .store(100, std::sync::atomic::Ordering::SeqCst);
    let (mut ha, dir) =
        identity_test_ha("test_node", "h-cas-bound", dcs.clone(), Some(false), false);
    ha.cluster = self_led(Some(1), None);
    ha.pending_history = Some(pending_failover());
    let result = ha.process_healthy_cluster().await;
    assert!(matches!(result, CycleResult::Leader(_)), "got: {result}");
    assert_eq!(history_writes(&dcs), 3);
    assert!(ha.pending_history.is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failed_history_write_keeps_pending_and_never_alters_the_cycle() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = identity_test_ha("test_node", "h-fail", dcs.clone(), Some(false), false);
    ha.cluster = self_led(Some(1), None);

    // Baseline: the cycle without anything pending.
    let baseline = ha.process_healthy_cluster().await.to_string();

    dcs.history
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    ha.pending_history = Some(pending_failover());
    let result = ha.process_healthy_cluster().await;
    assert_eq!(result.to_string(), baseline, "same cycle result");
    assert!(ha.is_leader(), "no demotion");
    assert!(ha.pending_history.is_some(), "kept for the next cycle");
    assert!(stored_history(&dcs).is_empty());

    // The DCS recovers: the next Hold cycle writes the same entry.
    dcs.history
        .fail
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let result = ha.process_healthy_cluster().await;
    assert_eq!(result.to_string(), baseline);
    assert_eq!(stored_history(&dcs).len(), 1);
    assert!(ha.pending_history.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_history_append_does_not_duplicate_an_entry_that_landed_late() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = identity_test_ha("test_node", "h-dup", dcs.clone(), Some(false), false);
    ha.cluster = self_led(Some(1), None);
    ha.pending_history = Some(pending_failover());
    let _ = ha.process_healthy_cluster().await;
    // A write we gave up on committed anyway; the entry is pending again.
    ha.pending_history = Some(pending_failover());
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(stored_history(&dcs).len(), 1);
    assert!(ha.pending_history.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_pending_history_dropped_when_lock_lost() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir) = identity_test_ha("test_node", "h-drop", dcs.clone(), Some(true), true);
    ha.pending_history = Some(pending_failover());
    let _ = ha.run_cycle().await;
    assert!(ha.pending_history.is_none());
    assert_eq!(history_writes(&dcs), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_older_generation_node_is_stopped_and_never_campaigns() {
    // 2A: an override moved the cluster to generation 1; this node's
    // data (no pg-ha.generation file = 0) must be cloned again.
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "test_node",
        "d6-old-generation",
        dcs.clone(),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 3)], None);
    ha.cluster.timeline = generation_record(3, 1);

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        is_error_starting(&result, "data of an older history generation"),
        "{result}"
    );
    assert!(!ha.postgresql().is_running(), "stopped");
    assert_eq!(lock_held_by(&dcs), None);
    let logged = ha.timeline_problem_logged.clone().unwrap_or_default();
    assert!(logged.contains("POST /reinitialize"), "{logged}");

    // The same check guards following and starting.
    crate::node_state::write_generation(&state_of(&dir), &dir, 1).unwrap();
    assert!(
        ha.enforce_generation().await.is_none(),
        "current generation"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_restart_refused_for_older_generation_data() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "test_node",
        "d6-old-generation-restart",
        dcs.clone(),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    ha.cluster = leader_cluster("node1", "test_node");
    ha.cluster.timeline = generation_record(1, 1);

    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Restart).await;

    assert_eq!(resp.status, CommandStatus::Rejected);
    assert!(
        resp.message.contains("older history generation"),
        "{}",
        resp.message
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_override_pending_keeps_old_generation_nodes_stopped() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "test_node",
        "d6-override-in-progress",
        dcs.clone(),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    let pending = crate::cluster::PendingPromote {
        node: "node9".into(),
        base_timeline: 1,
        base_begin: 0,
        generation: 1,
        postmaster_start: Some("run".into()),
    };
    ha.cluster = unlocked(vec![member_with_tl("test_node", 100, 3)], None);
    ha.cluster.timeline = ClusterTimeline::Record {
        record: TimelineRecord {
            pending: Some(pending),
            ..test_record(3)
        },
        version: 1,
    };

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        is_error_starting(&result, "data of an older history generation"),
        "{result}"
    );
    assert!(!ha.postgresql().is_running());
    let logged = ha.timeline_problem_logged.clone().unwrap_or_default();
    assert!(logged.contains("operator override is moving"), "{logged}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_override_is_ignored_while_another_node_may_campaign() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha(
        "test_node",
        "d6-override-ignored",
        dcs.clone(),
        Some(true),
        true,
    );
    std::fs::write(
        state_of(&dir).join(crate::node_state::ACCEPT_TIMELINE_LOSS_FILE),
        "",
    )
    .unwrap();
    ha.cluster = unlocked(
        vec![
            member_with_tl("test_node", 900, 1),
            member_with_tl("node2", 100, 3),
        ],
        Some(3),
    );

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        follower_msg(&result).contains("timeline 1 is not shown to be the latest timeline 3"),
        "{result}"
    );
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_override_campaigns_and_records_a_new_generation_pending() {
    // Nobody is on the latest timeline 3 (its holders are gone): the
    // operator's file lets this behind node take over in generation 1.
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("test_node", "d6-override", dcs.clone(), Some(true), true);
    std::fs::write(
        state_of(&dir).join(crate::node_state::ACCEPT_TIMELINE_LOSS_FILE),
        "",
    )
    .unwrap();
    ha.cluster = unlocked(vec![member_with_tl("test_node", 900, 1)], Some(3));
    ha.cluster.timeline = dcs.timeline_value();

    let result = ha.process_unhealthy_cluster().await;

    // Lock taken, pending written, then no pg_ctl in the test.
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.starts_with("Promote failed")),
        "{result}"
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let stored = dcs.timeline_value();
    let r = stored.record().unwrap();
    assert_eq!(
        (r.timeline, r.generation),
        (3, 0),
        "confirmed part unchanged"
    );
    let p = r.pending.as_ref().unwrap();
    assert_eq!((p.base_timeline, p.generation), (1, 1));
    assert!(
        state_of(&dir)
            .join(crate::node_state::ACCEPT_TIMELINE_LOSS_FILE)
            .exists(),
        "kept until the override is recorded"
    );
    assert_eq!(
        crate::node_state::read_generation(&state_of(&dir), &dir),
        Ok(0)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_legacy_key_elects_on_the_highest_history_once_every_node_reported() {
    // The 2026-10-26 docker cluster: legacy key 17, real histories 14/13.
    let dcs = Arc::new(MockDcs::new());
    *dcs.timeline.lock().unwrap() = ClusterTimeline::Legacy {
        value: 17,
        version: 7,
    };
    let (mut ha, dir) = identity_test_ha("test_node", "d6-legacy", dcs.clone(), Some(true), true);
    write_marker(&dir);
    put_history(&dir, 14);
    ha.cluster = unlocked(
        vec![
            member_with_tl("test_node", 100, 14),
            member_with_tl("node2", 900, 13),
        ],
        None,
    );
    ha.cluster.timeline = dcs.timeline_value();
    ha.cluster.dcs_nodes = Some(2);

    let _ = ha.process_unhealthy_cluster().await;

    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let stored = dcs.timeline_value();
    let r = stored.record().expect("legacy value replaced by a record");
    assert_eq!(r.id(), test_record(14).id());
    assert_eq!(r.pending.as_ref().map(|p| p.base_timeline), Some(14));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_touch_member_publishes_lineage() {
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir) = identity_test_ha(
        "test_node",
        "d6-touch-lineage",
        dcs.clone(),
        Some(true),
        true,
    );
    put_history(&dir, 3);
    crate::node_state::write_generation(&state_of(&dir), &dir, 2).unwrap();

    ha.touch_member().await.unwrap();

    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    let lineage: crate::cluster::Lineage = serde_json::from_value(data["lineage"].clone()).unwrap();
    assert_eq!(
        lineage.history,
        Some(crate::cluster::HistoryEvidence {
            timeline: 3,
            begin: tl_begin(3),
            wal: true
        })
    );
    assert_eq!(lineage.generation, 2);
    assert_eq!(lineage.postmaster_start, Some(fake_run()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_required_unusable_watchdog_does_not_campaign_and_says_so() {
    // Healthiest node on the latest timeline, but it could not stay
    // primary: before the fix it won, promoted, then fenced, in a loop.
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir) = identity_test_ha("test_node", "w2-required", dcs.clone(), Some(true), true);
    require_missing_watchdog(&mut ha);
    ha.cluster = unlocked(
        vec![
            member_with_tl("test_node", 900, 1),
            member_with_tl("node2", 100, 1),
        ],
        Some(1),
    );

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        follower_msg(&result).contains("watchdog is required but cannot be used"),
        "{result}"
    );
    assert_eq!(lock_held_by(&dcs), None);
    assert!(!ha.is_healthiest_node());
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    assert_eq!(data["watchdog_failed"], serde_json::json!(true));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_peer_with_failed_watchdog_is_not_deferred_to() {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir) = identity_test_ha("node2", "w2-peer", dcs, Some(true), true);
    let failed = Member {
        watchdog_failed: true,
        node_id: None,
        ..member_with_tl("node1", 900, 1)
    };
    ha.cluster = unlocked(
        vec![failed.clone(), member_with_tl("node2", 100, 1)],
        Some(1),
    );
    assert!(ha.is_healthiest_node(), "node1 will not campaign");
    assert!(ha.member_eligibility(&failed).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_lock_holder_without_required_watchdog_releases_before_promote() {
    // Holds the lock as a standby (e.g. the device vanished after the
    // election): no pending promote, no pg_ctl promote, lock given back.
    let dcs = Arc::new(MockDcs::with_leader("test_node").with_timeline(2));
    let (mut ha, dir) = identity_test_ha("test_node", "w2-promote", dcs.clone(), Some(true), true);
    put_history(&dir, 2);
    require_missing_watchdog(&mut ha);
    ha.cluster = self_led(Some(2), Some(2));
    ha.cluster.timeline = dcs.timeline_value();
    ha.is_leader = true;

    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Error(ref m)
                if m.starts_with("not promoting: the watchdog is required")),
        "{result}"
    );
    assert!(dcs.timeline_writes().is_empty(), "no pending written");
    assert_eq!(ha.postgresql().observed_in_recovery(), Some(true));
    assert_eq!(lock_held_by(&dcs), None);
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_rejects_a_candidate_with_a_failed_watchdog() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) =
        identity_test_ha_with_cmd("node1", "w2-cand", dcs.clone(), Some(false), false, None);
    ha.is_leader = true;
    let mut cluster = leader_cluster("node1", "node2");
    cluster.members[1].watchdog_failed = true;
    ha.cluster = cluster;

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

    assert_eq!(resp.status, CommandStatus::Rejected);
    assert!(
        resp.message.contains("required watchdog"),
        "{}",
        resp.message
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// W2: the watchdog is disarmed in exactly two places, both only once
/// PostgreSQL cannot write, and never on Drop (a panicking HA engine
/// must leave it armed).
#[test]
fn test_watchdog_disarm_call_sites_are_audited() {
    let files = [
        ("mod.rs", include_str!("../mod.rs")),
        ("helpers.rs", include_str!("../helpers.rs")),
        ("election.rs", include_str!("../election.rs")),
        ("follow.rs", include_str!("../follow.rs")),
        ("commands.rs", include_str!("../commands.rs")),
        ("shutdown.rs", include_str!("../shutdown.rs")),
    ];
    let total: usize = files
        .iter()
        .map(|(_, src)| production(src).matches("watchdog.disarm()").count())
        .sum();
    assert_eq!(
        total, 2,
        "reconcile_watchdog (Disarm) and watchdog_after_shutdown (standby left running)"
    );
    let wd = production(include_str!("../../watchdog.rs"));
    assert!(!wd.contains("impl Drop for Watchdog"), "no disarm on Drop");
}

#[tokio::test]
async fn test_demotion_stop_success_publishes_member_state() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "test_node",
        "c4-demote-touch",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;
    *dcs.last_member_data.lock().unwrap() = None;

    // update_leader → Ok(false) → demote(); the fake pg_ctl stop succeeds.
    let result = ha.process_healthy_cluster().await;

    assert!(
        matches!(result, CycleResult::Follower(ref m) if m.starts_with("demoted self")),
        "got: {result}"
    );
    assert!(!ha.stop_pending);
    assert!(!ha.postgresql().is_running());
    let data = dcs
        .last_member_data
        .lock()
        .unwrap()
        .clone()
        .expect("published");
    assert_eq!(data["state"], "stopped");
    assert_eq!(data["rewind_check"], true);
    assert!(dir.join("standby.signal").is_file());
    assert!(marker(&dir).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_touch_member_publishes_rewind_check() {
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir) = identity_test_ha("node1", "c4-touch-marker", dcs.clone(), Some(true), true);

    ha.touch_member().await.unwrap();
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    assert_eq!(data["rewind_check"], false);

    write_marker(&dir);
    ha.touch_member().await.unwrap();
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    assert_eq!(data["rewind_check"], true);

    // What other nodes read back.
    let member: Member = serde_json::from_value(data).unwrap();
    assert!(member.rewind_check);
    let _ = std::fs::remove_dir_all(&dir);
}
