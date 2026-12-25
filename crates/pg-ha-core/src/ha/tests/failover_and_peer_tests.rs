//! Tests grouped by theme; shared fixtures live in `tests/mod.rs`.
use super::*;
#[tokio::test]
async fn test_touch_member_publishes_tags_reproduction() {
    let member = published_member(
        "node2",
        "tags-repro",
        Tags {
            nofailover: true,
            failover_priority: 0,
            nosync: true,
            ..Tags::default()
        },
    )
    .await;
    assert!(member.is_nofailover(), "nofailover lost: {:?}", member.tags);
    assert_eq!(member.failover_priority(), 0, "tags: {:?}", member.tags);
    assert!(member.is_nosync(), "nosync lost: {:?}", member.tags);
}

#[tokio::test]
async fn test_touch_member_publishes_every_tag() {
    let member = published_member("node2", "tags-all", all_non_default_tags()).await;
    assert!(member.is_nofailover());
    assert_eq!(member.failover_priority(), 0);
    assert!(member.is_nosync());
    assert_eq!(member.sync_priority(), 7);
    assert!(member.is_noloadbalance());
    assert_eq!(member.tags["noclone"], serde_json::json!(true));
    assert_eq!(member.tags["nostream"], serde_json::json!(true));
    assert_eq!(member.tags["clonefrom"], serde_json::json!(true));
    assert_eq!(member.tags["replicatefrom"], serde_json::json!("node9"));
}

#[tokio::test]
async fn test_touch_member_default_tags_keep_defaults() {
    let member = published_member("node2", "tags-default", Tags::default()).await;
    assert!(!member.is_nofailover());
    assert_eq!(member.failover_priority(), 1);
    assert!(!member.is_nosync());
    assert_eq!(member.sync_priority(), 0);
    assert!(!member.is_noloadbalance());
}

#[tokio::test]
async fn test_touch_member_does_not_publish_version() {
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir) = identity_test_ha("node1", "tags-no-version", dcs.clone(), Some(true), true);
    ha.touch_member().await.unwrap();
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    assert!(data.get("version").is_none(), "{data}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_member_record_without_tags_key_parses_with_defaults() {
    let old = r#"{"name":"n","conn_url":"","api_url":"","state":"running","role":"replica"}"#;
    let member: Member = serde_json::from_str(old).unwrap();
    assert!(member.tags.is_empty());
    assert!(!member.is_nofailover());
    assert_eq!(member.failover_priority(), 1);
    assert!(!member.is_nosync());
}

// Consumer round trips: each peer below carries the tags of a record that
// touch_member published, not a hand-written literal.

#[tokio::test]
async fn test_election_does_not_defer_to_published_nofailover_peer() {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir) = identity_test_ha("node2", "rt-nofailover", dcs, Some(true), true);
    let peer = published_peer(
        "node1",
        "rt-nofailover-peer",
        Tags {
            nofailover: true,
            ..Tags::default()
        },
        900,
    )
    .await;
    ha.cluster = unlocked(vec![peer, member_with_tl("node2", 100, 1)], Some(1));
    assert!(ha.is_healthiest_node(), "node1 will never campaign");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_election_does_not_defer_to_published_priority_zero_peer() {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir) = identity_test_ha("node2", "rt-prio0", dcs, Some(true), true);
    let peer = published_peer(
        "node1",
        "rt-prio0-peer",
        Tags {
            failover_priority: 0,
            ..Tags::default()
        },
        900,
    )
    .await;
    ha.cluster = unlocked(vec![peer, member_with_tl("node2", 100, 1)], Some(1));
    assert!(ha.is_healthiest_node(), "node1 will never campaign");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_election_wal_tie_goes_to_published_higher_failover_priority() {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    // node1 sorts before node2, so only the published priority can make
    // node2 win the tie.
    let (mut ha, dir) = identity_test_ha("node1", "rt-prio-tie", dcs, Some(true), true);
    let peer = published_peer(
        "node2",
        "rt-prio-tie-peer",
        Tags {
            failover_priority: 5,
            ..Tags::default()
        },
        100,
    )
    .await;
    ha.cluster = unlocked(vec![member_with_tl("node1", 100, 1), peer], Some(1));
    assert!(!ha.is_healthiest_node(), "node2 has the higher priority");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_designated_nofailover_candidate_is_not_honoured_by_peers() {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir) = identity_test_ha("node2", "rt-honour", dcs.clone(), Some(true), true);
    let candidate = published_peer(
        "node1",
        "rt-honour-peer",
        Tags {
            nofailover: true,
            ..Tags::default()
        },
        900,
    )
    .await;
    ha.cluster = Cluster {
        failover: Some(Failover {
            leader: None,
            candidate: Some("node1".into()),
            scheduled_at: None,
        }),
        ..unlocked(vec![candidate, member_with_tl("node2", 100, 1)], Some(1))
    };

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        !follower_msg_or_empty(&result).contains("deferring to designated candidate"),
        "{result}"
    );
    assert!(ha.is_leader(), "{result}");
    assert!(lock_held_by(&dcs).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_nofailover_node_designated_as_candidate_does_not_promote() {
    assert_self_candidate_does_not_promote(
        Tags {
            nofailover: true,
            ..Tags::default()
        },
        "self-cand-nofailover",
    )
    .await;
}

#[tokio::test]
async fn test_priority_zero_node_designated_as_candidate_does_not_promote() {
    assert_self_candidate_does_not_promote(
        Tags {
            failover_priority: 0,
            ..Tags::default()
        },
        "self-cand-prio0",
    )
    .await;
}

#[tokio::test]
async fn test_default_tags_node_designated_as_candidate_promotes() {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir) =
        identity_test_ha("node1", "self-cand-default", dcs.clone(), Some(true), true);
    ha.cluster = Cluster {
        failover: Some(Failover {
            leader: Some("node2".into()),
            candidate: Some("node1".into()),
            scheduled_at: None,
        }),
        ..unlocked(
            vec![
                member_with_tl("node1", 100, 1),
                member_with_tl("node2", 800, 1),
            ],
            Some(1),
        )
    };
    let result = ha.process_unhealthy_cluster().await;
    assert!(ha.is_leader(), "{result}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failover_rejects_published_nofailover_candidate() {
    let (mut ha, dir, tx, dcs) = candidate_validation_ha(
        "rt-fo-nofailover",
        Tags {
            nofailover: true,
            ..Tags::default()
        },
    )
    .await;
    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Failover {
            candidate: Some("node2".into()),
        },
    )
    .await;
    assert_eq!(resp.status, CommandStatus::Rejected, "{}", resp.message);
    assert!(resp.message.contains("nofailover"), "{}", resp.message);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_rejects_published_nofailover_candidate() {
    let (mut ha, dir, tx, dcs) = candidate_validation_ha(
        "rt-so-nofailover",
        Tags {
            nofailover: true,
            ..Tags::default()
        },
    )
    .await;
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
    assert_eq!(resp.status, CommandStatus::Rejected, "{}", resp.message);
    assert!(resp.message.contains("nofailover"), "{}", resp.message);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    assert!(ha.is_leader(), "a rejected switchover must not demote");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failover_rejects_published_priority_zero_candidate() {
    let (mut ha, dir, tx, dcs) = candidate_validation_ha(
        "rt-fo-prio0",
        Tags {
            failover_priority: 0,
            ..Tags::default()
        },
    )
    .await;
    dcs.mirror_cluster(&ha.cluster);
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
        resp.message.contains("failover_priority"),
        "{}",
        resp.message
    );
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failover_accepts_published_default_tags_candidate() {
    let (mut ha, dir, tx, dcs) = candidate_validation_ha("rt-fo-default", Tags::default()).await;
    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Failover {
            candidate: Some("node2".into()),
        },
    )
    .await;
    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert!(dcs.last_failover_value.lock().unwrap().is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_sync_manager_skips_published_nosync_peer() {
    let n2 = published_peer(
        "node2",
        "rt-nosync-2",
        Tags {
            nosync: true,
            ..Tags::default()
        },
        100,
    )
    .await;
    let n3 = published_peer("node3", "rt-nosync-3", Tags::default(), 100).await;
    let mgr = crate::sync::SyncManager::new(crate::sync::SyncMode::Priority, 1, false);
    let names = mgr.compute_sync_standby_names(
        &[n2, n3],
        "node1",
        &replicas_at(100, &["node2", "node3"]),
        None,
        &[],
    );
    assert_eq!(names.as_deref(), Some("FIRST 1 (\"node3\")"));
}

#[tokio::test]
async fn test_sync_manager_orders_by_published_sync_priority() {
    let n2 = published_peer("node2", "rt-syncprio-2", Tags::default(), 100).await;
    let n3 = published_peer(
        "node3",
        "rt-syncprio-3",
        Tags {
            sync_priority: 9,
            ..Tags::default()
        },
        100,
    )
    .await;
    let mgr = crate::sync::SyncManager::new(crate::sync::SyncMode::Priority, 1, false);
    let names = mgr.compute_sync_standby_names(
        &[n2, n3],
        "node1",
        &replicas_at(100, &["node2", "node3"]),
        None,
        &[],
    );
    assert_eq!(names.as_deref(), Some("FIRST 1 (\"node3\")"));
}

/// Open point (a): when every standby is nosync nothing is eligible. The
/// existing code already defines the outcome: non-strict degrades to
/// async (empty), strict emits the unsatisfiable placeholder so commits
/// wait. Publishing tags only makes this reachable; it is not changed.
#[tokio::test]
async fn test_sync_manager_all_standbys_nosync_keeps_defined_behaviour() {
    let nosync = Tags {
        nosync: true,
        ..Tags::default()
    };
    let n2 = published_peer("node2", "rt-allnosync-2", nosync.clone(), 100).await;
    let n3 = published_peer("node3", "rt-allnosync-3", nosync, 100).await;
    let members = [n2, n3];
    let snap = replicas_at(100, &["node2", "node3"]);

    let relaxed = crate::sync::SyncManager::new(crate::sync::SyncMode::Priority, 1, false);
    assert_eq!(
        relaxed
            .compute_sync_standby_names(&members, "node1", &snap, None, &[])
            .as_deref(),
        Some("")
    );
    let strict = crate::sync::SyncManager::new(crate::sync::SyncMode::Priority, 1, true);
    assert_eq!(
        strict
            .compute_sync_standby_names(&members, "node1", &snap, None, &[])
            .as_deref(),
        Some(crate::sync::STRICT_NO_ELIGIBLE_PLACEHOLDER)
    );
}

#[tokio::test]
async fn test_cascade_topology_shows_published_replicatefrom() {
    let n3 = published_peer(
        "node3",
        "rt-cascade-3",
        Tags {
            replicatefrom: Some("node2".to_string()),
            ..Tags::default()
        },
        100,
    )
    .await;
    let cluster = Cluster {
        leader: Some(Leader {
            name: "node1".into(),
            version: 1,
        }),
        members: vec![
            running_member("node1", 100),
            running_member("node2", 100),
            n3,
        ],
        ..Default::default()
    };
    let topology = crate::cascading::CascadeManager::build_cascade_topology(&cluster);
    let node3 = topology.iter().find(|n| n.name == "node3").unwrap();
    assert_eq!(node3.upstream.as_deref(), Some("node2"));
    assert_eq!(node3.replicatefrom.as_deref(), Some("node2"));
}

#[tokio::test]
async fn test_unmarked_standby_not_blocked_by_marked_peer_with_higher_wal() {
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) = identity_test_ha("node2", "c4-peer", dcs.clone(), Some(true), true);
    let marked_peer = vec![
        marked_member("node1", 900, 1),
        member_with_tl("node2", 500, 2),
    ];
    ha.cluster = unlocked(marked_peer, Some(2));

    assert!(ha.is_healthiest_node());
    let _ = ha.process_unhealthy_cluster().await;
    assert!(ha.is_leader());
    assert!(lock_held_by(&dcs).is_some());

    // The same peer without the marker is on an older timeline. Its higher
    // LSN is not comparable, so it does not win.
    ha.cluster = unlocked(
        vec![
            member_with_tl("node1", 900, 1),
            member_with_tl("node2", 500, 2),
        ],
        Some(2),
    );
    assert!(ha.is_healthiest_node());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_higher_timeline_beats_a_larger_lsn_on_an_older_timeline() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node2", "tl-before-lsn", dcs, Some(true), true);
    ha.cluster = unlocked(
        vec![
            member_with_tl("node1", 900, 2),
            member_with_tl("node2", 100, 3),
        ],
        Some(3),
    );

    assert!(ha.is_healthiest_node());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_older_timeline_loses_despite_a_larger_lsn() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node1", "tl-older-lsn", dcs, Some(true), true);
    ha.cluster = unlocked(
        vec![
            member_with_tl("node1", 900, 2),
            member_with_tl("node2", 100, 3),
        ],
        Some(3),
    );

    assert!(!ha.is_healthiest_node());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_missing_timeline_cannot_beat_a_published_timeline_on_lsn() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node2", "tl-missing-peer", dcs, Some(true), true);
    let unpublished = Member {
        timeline: None,
        ..running_member("node1", 900)
    };
    ha.cluster = unlocked(vec![unpublished, member_with_tl("node2", 100, 3)], Some(3));

    assert!(ha.is_healthiest_node());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_node_without_a_published_timeline_loses_to_one_that_has_it() {
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) = identity_test_ha("node1", "tl-missing-self", dcs, Some(true), true);
    ha.cluster = unlocked(
        vec![
            Member {
                timeline: None,
                ..running_member("node1", 900)
            },
            member_with_tl("node2", 100, 2),
        ],
        Some(2),
    );

    assert!(!ha.is_healthiest_node());
    let _ = std::fs::remove_dir_all(&dir);
}

/// R2 regression (35ff9df): after a failover to timeline 6, node1 was
/// rewound (control file copied from the source: checkpoint timeline 6)
/// and has the least WAL; node3 streamed all along but has not made a
/// restartpoint yet (checkpoint timeline still 5). The leader dies before
/// the next restartpoint. Publishing the checkpoint timeline made node1
/// win and dropped node3's extra WAL; the receiver timeline makes both 6
/// and the larger LSN wins.
#[tokio::test]
async fn test_replica_without_a_restartpoint_still_wins_on_lsn() {
    use crate::postgresql::{ReplicaWalSample, resolve_replica_wal};

    let run = "2026-10-27 08:00:00+00".to_string();
    let observe = |receive: u64, checkpoint_tl: u64| {
        let streaming = ReplicaWalSample {
            receive_lsn: Some(receive),
            replay_lsn: Some(receive),
            checkpoint_timeline: Some(checkpoint_tl),
            receiver: Some((receive, 6)),
            postmaster_start: Some(run.clone()),
            min_recovery_end: None,
            ..Default::default()
        };
        let last = resolve_replica_wal(&streaming, None).remember;
        // The leader died: its last WAL (shutdown checkpoint) arrived
        // after that sample, then the receiver stopped.
        let after = ReplicaWalSample {
            receive_lsn: Some(receive + 48),
            replay_lsn: Some(receive + 48),
            receiver: None,
            ..streaming
        };
        let r = resolve_replica_wal(&after, last.as_ref());
        member_with_tl("unused", r.wal_position, r.timeline.unwrap_or(0))
    };
    let rewound = Member {
        name: "node1".into(),
        ..observe(100, 6)
    };
    let streamed = Member {
        name: "node3".into(),
        ..observe(900, 5)
    };
    assert_eq!(rewound.timeline, Some(6));
    assert_eq!(
        streamed.timeline,
        Some(6),
        "receiver timeline, not checkpoint 5"
    );

    let dcs = Arc::new(MockDcs::new().with_timeline(6));
    let (mut ha, dir) = identity_test_ha("node3", "tl-no-restartpoint", dcs, Some(true), true);
    ha.cluster = unlocked(vec![rewound.clone(), streamed.clone()], Some(6));
    assert!(
        ha.is_healthiest_node(),
        "node3 has more WAL on the same timeline"
    );

    let dcs = Arc::new(MockDcs::new().with_timeline(6));
    let (mut other, other_dir) =
        identity_test_ha("node1", "tl-no-restartpoint-1", dcs, Some(true), true);
    other.cluster = unlocked(vec![rewound, streamed], Some(6));
    assert!(!other.is_healthiest_node());

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&other_dir);
}

#[tokio::test]
async fn test_marked_peer_at_cluster_timeline_still_counts() {
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) = identity_test_ha("node2", "c4-peer-at", dcs, Some(true), true);
    ha.cluster = unlocked(
        vec![
            marked_member("node1", 900, 2),
            member_with_tl("node2", 500, 2),
        ],
        Some(2),
    );

    assert!(!ha.is_healthiest_node());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_healthiest_node_marked_peer_table() {
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) = identity_test_ha("node2", "c4-peer-table", dcs, Some(true), true);
    let mut cells = 0;
    for peer_marked in [false, true] {
        for peer_tl in [1, 2] {
            for peer_wal_higher in [false, true] {
                let peer = Member {
                    rewind_check: peer_marked,
                    ..member_with_tl("node1", if peer_wal_higher { 900 } else { 100 }, peer_tl)
                };
                ha.cluster = unlocked(vec![peer, member_with_tl("node2", 500, 2)], Some(2));
                // A lower timeline never wins on LSN. Same timeline: higher LSN wins.
                let expected = peer_tl < 2 || !peer_wal_higher;
                assert_eq!(
                    ha.is_healthiest_node(),
                    expected,
                    "marked {peer_marked}, tl {peer_tl}, wal higher {peer_wal_higher}"
                );
                cells += 1;
            }
        }
    }
    assert_eq!(cells, 8);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_ineligible_candidate_is_ignored_by_other_nodes() {
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) = identity_test_ha("node2", "c4-cand-ignored", dcs.clone(), Some(true), true);
    ha.cluster = candidate_cluster(marked_member("node3", 900, 1));

    let _ = ha.process_unhealthy_cluster().await;

    assert!(ha.is_leader());
    assert!(lock_held_by(&dcs).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_eligible_marked_candidate_is_still_honoured() {
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) =
        identity_test_ha("node2", "c4-cand-eligible", dcs.clone(), Some(true), true);
    ha.cluster = candidate_cluster(marked_member("node3", 900, 2));

    let result = ha.process_unhealthy_cluster().await;

    assert_eq!(
        follower_msg(&result),
        "deferring to designated candidate (node3)"
    );
    assert!(!ha.is_leader());
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_behind_candidate_is_ignored_even_without_a_marker() {
    // I3: node3 is on timeline 1, the latest is 2. Deferring to it would
    // leave the cluster without a primary; the election goes on without
    // a designated candidate.
    let dcs = Arc::new(MockDcs::new().with_timeline(2));
    let (mut ha, dir) =
        identity_test_ha("node2", "c4-cand-unmarked", dcs.clone(), Some(true), true);
    put_history(&dir, 2);
    ha.cluster = candidate_cluster(member_with_tl("node3", 900, 1));

    let _ = ha.process_unhealthy_cluster().await;

    assert!(ha.is_leader());
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_without_candidate_former_leader_does_not_take_the_lock() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node1", "so-nocand-old", dcs.clone(), Some(true), true);
    write_marker(&dir);
    ha.cluster = nocandidate_switchover(
        marked_member("node1", 5000, 3),
        member_with_tl("node2", 4000, 3),
    );

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        !ha.is_leader(),
        "the leader switchover stepped down must not acquire the lock again"
    );
    assert_eq!(lock_held_by(&dcs), None);
    assert_eq!(
        follower_msg(&result),
        "switchover asked this node to step down; not taking part in the election"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_without_candidate_replica_wins_despite_former_leaders_wal() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node2", "so-nocand-new", dcs.clone(), Some(true), true);
    ha.cluster = nocandidate_switchover(
        marked_member("node1", 5000, 3),
        member_with_tl("node2", 4000, 3),
    );

    let _ = ha.process_unhealthy_cluster().await;

    assert!(
        ha.is_leader(),
        "a replica must be able to win; deferring to the stepped-down leader leaves the cluster with no primary"
    );
    assert!(lock_held_by(&dcs).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_ineligible_candidate_does_not_return_the_lock_to_the_former_leader() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node2", "so-a25-old", dcs.clone(), Some(true), true);
    ha.cluster = Cluster {
        leader: None,
        timeline: rec(3),
        failover: Some(Failover {
            leader: Some("node1".into()),
            candidate: Some("node3".into()),
            scheduled_at: None,
        }),
        members: vec![
            marked_member("node1", 5000, 3),
            member_with_tl("node2", 4000, 3),
            marked_member("node3", 9000, 1),
        ],
        ..Default::default()
    };

    let _ = ha.process_unhealthy_cluster().await;

    assert!(
        ha.is_leader(),
        "an ineligible candidate falls through to an election that still excludes the stepped-down leader"
    );
    assert!(lock_held_by(&dcs).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_manual_failover_without_leader_still_follows_wal() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) =
        identity_test_ha("node1", "fo-no-leader-field", dcs.clone(), Some(true), true);
    ha.cluster = Cluster {
        leader: None,
        timeline: rec(3),
        failover: Some(Failover {
            leader: None,
            candidate: None,
            scheduled_at: None,
        }),
        members: vec![
            member_with_tl("node1", 5000, 3),
            member_with_tl("node2", 4000, 3),
        ],
        ..Default::default()
    };

    let _ = ha.process_unhealthy_cluster().await;

    assert!(
        ha.is_leader(),
        "a manual failover does not name a leader to exclude"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_designated_candidate_still_wins_when_former_leader_has_more_wal() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir) = identity_test_ha("node3", "so-cand-wins", dcs.clone(), Some(true), true);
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
            member_with_tl("node2", 4000, 3),
            member_with_tl("node3", 1000, 3),
        ],
        ..Default::default()
    };

    let _ = ha.process_unhealthy_cluster().await;

    assert!(ha.is_leader());
    assert!(lock_held_by(&dcs).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_former_leader_still_primary_is_fenced_not_reselected() {
    let dcs = Arc::new(MockDcs::new().with_timeline(3));
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node1",
        "so-nocand-primary",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    ha.cluster = nocandidate_switchover(
        member_with_tl("node1", 5000, 3),
        member_with_tl("node2", 4000, 3),
    );

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        is_error_starting(&result, "stale primary: stop failed"),
        "{result}"
    );
    assert!(!ha.is_leader());
    assert_eq!(lock_held_by(&dcs), None);
    assert!(dir.join("standby.signal").is_file());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_without_candidate_rejected_when_nobody_else_can_take_over() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        "so-nocand-alone",
        dcs.clone(),
        Some(false),
        false,
        None,
    );
    ha.is_leader = true;
    let mut stopped = running_member("node2", 100);
    stopped.state = MemberState::Stopped;
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: Some(Leader {
            name: "node1".into(),
            version: 1,
        }),
        members: vec![running_member("node1", 5000), stopped],
        ..Default::default()
    };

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

    assert_eq!(resp.status, CommandStatus::Rejected, "{}", resp.message);
    assert_eq!(
        resp.message,
        "No other running member can take over; refusing switchover without a candidate"
    );
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    assert!(ha.is_leader());
    assert!(!dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_switchover_rejects_marked_candidate() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        "c4-switchover-marked",
        dcs.clone(),
        Some(false),
        false,
        None,
    );
    ha.is_leader = true;
    ha.cluster = Cluster {
        timeline: rec(1),
        members: vec![running_member("node1", 100), marked_member("node2", 100, 1)],
        ..leader_cluster("node1", "node2")
    };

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
    assert_eq!(resp.message, MARKED_CANDIDATE_MSG);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    assert!(ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

/// leader = candidate = the current primary used to be accepted: the leader
/// lock was released and nobody was named to take over.
#[tokio::test]
async fn test_switchover_rejects_the_leader_as_its_own_candidate() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        "switchover-self-candidate",
        dcs.clone(),
        Some(false),
        false,
        None,
    );
    ha.is_leader = true;
    ha.cluster = Cluster {
        timeline: rec(1),
        members: vec![running_member("node1", 100), running_member("node2", 100)],
        ..leader_cluster("node1", "node2")
    };
    dcs.mirror_cluster(&ha.cluster);
    for leader in [Some("node1".to_string()), None] {
        let resp = send_cmd(
            &mut ha,
            &tx,
            ManagementCommand::Switchover {
                leader,
                candidate: Some("node1".into()),
                scheduled_at: None,
            },
        )
        .await;
        assert_eq!(resp.status, CommandStatus::Rejected, "{}", resp.message);
        assert!(
            resp.message.contains("is the current leader"),
            "{}",
            resp.message
        );
        assert!(dcs.last_failover_value.lock().unwrap().is_none());
        assert!(ha.is_leader());
        assert!(!dir.join("standby.signal").exists());
    }
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn test_failover_rejects_marked_candidate() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node3",
        "c4-failover-marked",
        dcs.clone(),
        Some(true),
        true,
        None,
    );
    ha.cluster = unlocked(
        vec![running_member("node3", 100), marked_member("node2", 100, 1)],
        None,
    );

    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Failover {
            candidate: Some("node2".into()),
        },
    )
    .await;

    assert_eq!(resp.status, CommandStatus::Rejected);
    assert_eq!(resp.message, MARKED_CANDIDATE_MSG);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failover_rejects_nofailover_and_not_running_candidates() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node3",
        "c4-failover-tags",
        dcs.clone(),
        Some(true),
        true,
        None,
    );
    let mut nofailover = running_member("node2", 100);
    nofailover
        .tags
        .insert("nofailover".into(), serde_json::json!(true));
    let mut stopped = running_member("node1", 100);
    stopped.state = crate::cluster::MemberState::Stopped;
    ha.cluster = unlocked(
        vec![running_member("node3", 100), nofailover, stopped],
        None,
    );

    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Failover {
            candidate: Some("node2".into()),
        },
    )
    .await;
    assert_eq!(resp.status, CommandStatus::Rejected);
    assert!(resp.message.contains("nofailover"), "{}", resp.message);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());

    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Failover {
            candidate: Some("node1".into()),
        },
    )
    .await;
    assert_eq!(resp.status, CommandStatus::Rejected);
    assert!(resp.message.contains("not running"), "{}", resp.message);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failover_write_failure_is_not_accepted() {
    let dcs = Arc::new(MockDcs::new());
    dcs.fail_failover_writes();
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node3",
        "c4-failover-write-fail",
        dcs.clone(),
        Some(true),
        true,
        None,
    );
    ha.cluster = unlocked(
        vec![running_member("node3", 100), running_member("node2", 100)],
        None,
    );

    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Failover {
            candidate: Some("node2".into()),
        },
    )
    .await;

    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(resp.message.contains("/failover"), "{}", resp.message);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_dynamic_ttl_updates_dcs_lock_ttl() {
    let dcs = Arc::new(MockDcs::new());
    assert_eq!(dcs.ttl(), 30);
    let (mut ha, dir) = identity_test_ha("node1", "dyn-ttl", dcs.clone(), Some(false), false);
    *dcs.config_value.lock().unwrap() =
        Some(serde_json::json!({"ttl": 60, "loop_wait": 10, "retry_timeout": 10}).to_string());

    ha.process_dynamic_config().await;

    assert_eq!(ha.config().ttl, 60);
    assert_eq!(dcs.ttl(), 60, "lock TTL must follow dynamic /config");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_scheduled_switchover_is_rejected() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node1",
        "c4-scheduled-rejected",
        dcs.clone(),
        Some(false),
        false,
        None,
    );
    ha.is_leader = true;
    ha.cluster = leader_cluster("node1", "node2");

    dcs.mirror_cluster(&ha.cluster);
    let resp = send_cmd(
        &mut ha,
        &tx,
        ManagementCommand::Switchover {
            leader: Some("node1".into()),
            candidate: Some("node2".into()),
            scheduled_at: Some("2026-10-17T01:00:00Z".into()),
        },
    )
    .await;

    assert_eq!(resp.status, CommandStatus::Rejected);
    assert!(resp.message.contains("not implemented"), "{}", resp.message);
    assert!(dcs.last_failover_value.lock().unwrap().is_none());
    assert!(ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_nofailover_designated_candidate_is_not_honoured() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = identity_test_ha("node3", "c4-nofailover-honour", dcs, Some(true), true);
    let mut nofailover = running_member("node2", 9999);
    nofailover
        .tags
        .insert("nofailover".into(), serde_json::json!(true));
    ha.cluster = unlocked(vec![running_member("node3", 100), nofailover], Some(1));
    ha.cluster.failover = Some(crate::cluster::Failover {
        leader: None,
        candidate: Some("node2".into()),
        scheduled_at: None,
    });
    put_history(&dir, 1);

    // Without the fix, peers would defer forever to a nofailover candidate.
    assert!(ha.is_healthiest_node());
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        !matches!(result, CycleResult::Follower(ref m) if m.contains("deferring")),
        "must not defer to nofailover designated candidate; got: {result}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_standby_with_ready_leader_runs_rewind_check() {
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-rewind-check",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    put_marker(&dir);
    ha.cluster = ready_cluster();

    let result = ha.process_healthy_cluster().await;

    // Rejoin chosen, DCS check and live probe passed, then the stop of
    // the standby failed (no pg_ctl): pg_rewind not reached.
    assert!(is_error_starting(&result, "Rejoin stop failed"), "{result}");
    assert_eq!(ha.postgresql().observed_in_recovery(), None);
    assert!(marker(&dir).is_some());
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_standby_waits_for_a_confirmed_lock_before_rewind() {
    // Follow gate on the RewindCheck path (a forked-off running
    // standby is marked): pg_rewind stops PostgreSQL, so an unconfirmed lock waits.
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    dcs.quorum_confirmed
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-rewind-check-unconfirmed",
        dcs,
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    put_marker(&dir);
    ha.cluster = ready_cluster();

    let result = ha.process_healthy_cluster().await;

    assert!(
        follower_containing(
            &result,
            "rewind-check marker present; not running pg_rewind against node1: the DCS has no leader with a quorum here"
        ),
        "{result}"
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "not stopped"
    );
    assert!(marker(&dir).is_some());
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rewind_skipped_when_source_answers_in_recovery() {
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-probe-in-recovery",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::SourceInRecovery)),
    );
    put_marker(&dir);
    ha.cluster = ready_cluster();

    let result = ha.process_healthy_cluster().await;

    assert!(
        follower_containing(
            &result,
            "not running pg_rewind: node1 does not answer as a primary yet (it is in recovery)"
        ),
        "{result}"
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "not stopped"
    );
    assert!(!rewind_called(&dir));
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    assert!(marker(&dir).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rewind_skipped_when_source_unreachable() {
    // No psql in bin_dir: the probe gives no answer.
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-probe-unreachable",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        None,
    );
    put_marker(&dir);
    ha.cluster = ready_cluster();

    let result = ha.process_healthy_cluster().await;

    assert!(
        follower_containing(
            &result,
            "does not answer as a primary yet (connection or query failed)"
        ),
        "{result}"
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "not stopped"
    );
    assert!(!rewind_called(&dir));
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    assert!(marker(&dir).is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rewind_skipped_when_source_stops_during_local_stop() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c5-probe2",
        Arc::new(MockDcs::with_leader("node1")),
        Some(fake_pg_bin(FakeBin::SourceStopsAfterFirstProbe)),
    );
    put_signal(&dir);
    put_marker(&dir);
    let counter = dir.join("probe-count");
    let url = format!(
        "host=node1 port=5432 application_name={}",
        counter.display()
    );
    ha.cluster = cluster_led_by("node1", Some(&url), "node2");

    let result = ha.rejoin_as_replica("node1").await;

    assert!(counter.exists(), "first probe answered");
    assert!(
        follower_containing(&result, "does not answer as a primary yet")
            && follower_containing(&result, "PostgreSQL stopped"),
        "{result}"
    );
    assert!(!rewind_called(&dir));
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    assert!(marker(&dir).is_some());
    assert!(!ha.rewind_hold);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_primary_rejoin_fenced_when_source_probe_fails() {
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-primary-probe-fails",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::SourceInRecovery)),
    );
    ha.cluster = ready_cluster();

    let result = ha.process_healthy_cluster().await;

    assert!(is_error_starting(&result, "Rejoin stop failed"), "{result}");
    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("leader not ready for pg_rewind"), "{m}");
    assert!(ha.stop_pending);
    assert!(!rewind_called(&dir));
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rewind_then_slow_start_is_not_a_failure() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c5-slow-start",
        Arc::new(MockDcs::with_leader("node1")),
        Some(fake_pg_bin(FakeBin::RewindOkThenRunning)),
    );
    put_signal(&dir);
    put_marker(&dir);
    ha.cluster = ready_cluster();

    let result = ha.rejoin_as_replica("node1").await;

    assert!(rewind_called(&dir));
    assert!(
        matches!(result, CycleResult::Follower(ref m) if m == "rejoined via pg_rewind; PostgreSQL still starting"),
        "{result}"
    );
    assert_eq!(marker(&dir), None, "marker removed after pg_rewind");
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    assert!(!ha.rewind_hold);
    assert_eq!(ha.postgresql().state(), PgState::Starting);
    assert!(dir.join("PG_VERSION").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_marked_standby_waits_for_leader_running_as_primary() {
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-wait-leader",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    put_marker(&dir);
    // node1 holds the lock but its member record says replica.
    ha.cluster = leader_cluster("node1", "node2");

    let result = ha.process_healthy_cluster().await;

    assert!(
        follower_containing(
            &result,
            "rewind-check marker present; waiting for node1 to run as a primary before pg_rewind"
        ),
        "{result}"
    );
    assert_eq!(
        ha.postgresql().observed_in_recovery(),
        Some(true),
        "not stopped"
    );
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_unmarked_standby_follows() {
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-unmarked",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    ha.cluster = ready_cluster();

    let result = ha.process_healthy_cluster().await;

    assert!(
        follower_containing(&result, "no action. I am (node2), a secondary"),
        "{result}"
    );
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_primary_rejoin_stops_when_leader_not_ready() {
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-primary-not-ready",
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    ha.cluster = leader_cluster("node1", "node2");

    let result = ha.process_healthy_cluster().await;

    assert!(is_error_starting(&result, "Rejoin stop failed"), "{result}");
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(!rewind_called(&dir));
    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("leader not ready for pg_rewind"), "{m}");
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rejoin_refuses_source_that_is_not_the_lock_holder() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c5-not-lock-holder",
        Arc::new(MockDcs::new()),
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    let mut cluster = ready_cluster();
    cluster.leader = None;
    ha.cluster = cluster;

    let result = ha.rejoin_as_replica("node1").await;

    assert!(
        follower_containing(&result, "not the leader-lock holder"),
        "{result}"
    );
    assert!(!rewind_called(&dir));
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_stale_primary_is_stopped_not_rewound() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "c5-stale",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    ha.cluster = unlocked(
        vec![running_member("node2", 1), running_member("node1", 100)],
        Some(1),
    );

    let result = ha.process_unhealthy_cluster().await;

    assert!(
        is_error_starting(&result, "stale primary: stop failed"),
        "{result}"
    );
    assert_eq!(ha.postgresql().observed_in_recovery(), None, "stop called");
    assert!(!rewind_called(&dir));
    assert_eq!(lock_held_by(&dcs), None);
    assert!(dir.join("standby.signal").is_file());
    let m = marker(&dir).expect("rewind-check marker");
    assert!(m.contains("stopped as a stale primary"), "{m}");
    assert!(ha.stop_pending);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_fail_count_without_leader_does_not_rewind() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c5-fail-count-no-leader",
        Arc::new(MockDcs::new()),
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    put_signal(&dir);
    ha.start_fail_count = 3;
    ha.cluster = unlocked(
        vec![running_member("node1", 100), running_member("node2", 50)],
        None,
    );

    let _ = ha.handle_postgres_not_running().await;

    assert_start_attempted(&ha, 1);
    assert!(!rewind_called(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_start_fail_count_with_ready_leader_rewinds() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "c5-fail-count-leader",
        Arc::new(MockDcs::with_leader("node1")),
        Some(fake_pg_bin(FakeBin::RewindOk)),
    );
    put_signal(&dir);
    put_marker(&dir);
    ha.start_fail_count = 3;
    ha.cluster = ready_cluster();

    let _ = ha.handle_postgres_not_running().await;

    assert!(rewind_called(&dir));
    assert_eq!(marker(&dir), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rewind_failure_holds_node_by_default() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-hold", FakeBin::RewindFail);

    let result = ha.rejoin_as_replica("node1").await;

    assert!(
        matches!(result, CycleResult::Error(ref m) if m == HOLD_RESULT && m.contains("operator action required")),
        "{result}"
    );
    assert!(rewind_called(&dir));
    let hold = std::fs::read_to_string(state_of(&dir).join(REWIND_HOLD_FILE)).expect("hold file");
    assert!(
        hold.starts_with(
            "pg_rewind failed: pg_rewind: error: could not find previous WAL record at 0/3000060\n"
        ),
        "{hold}"
    );
    assert!(marker(&dir).is_some(), "marker kept");
    assert!(dir.join("PG_VERSION").exists(), "data directory kept");
    assert_eq!(ha.postgresql().state(), PgState::Unknown, "not started");
    assert!(ha.rewind_hold && ha.rewind_hold_persisted);
    assert!(ha.rewind_hold_logged_at.is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_rewind_failure_rebuilds_when_enabled() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-rebuild", FakeBin::RewindFail);
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;

    let result = ha.rejoin_as_replica("node1").await;

    assert!(
        is_error_starting(&result, "Rejoin failed: rewind=")
            && matches!(result, CycleResult::Error(ref m) if m.contains(", basebackup=")),
        "{result}"
    );
    assert!(!dir.join("PG_VERSION").exists(), "data directory emptied");
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists());
    assert!(!ha.rewind_hold);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_successful_rewind_removes_marker_then_holds_on_start_failure() {
    let (mut ha, dir, _tx) = rewind_test_ha("c5-start-fails", FakeBin::RewindOk);

    let result = ha.rejoin_as_replica("node1").await;

    assert!(rewind_called(&dir));
    assert_eq!(marker(&dir), None, "marker removed after pg_rewind");
    assert!(
        matches!(result, CycleResult::Error(ref m) if m == HOLD_RESULT),
        "{result}"
    );
    let hold = std::fs::read_to_string(state_of(&dir).join(REWIND_HOLD_FILE)).expect("hold file");
    assert!(
        hold.starts_with("Starting PostgreSQL after pg_rewind failed"),
        "{hold}"
    );
    assert!(dir.join("PG_VERSION").exists());
    let _ = std::fs::remove_dir_all(&dir);
}
