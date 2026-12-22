use super::*;
use crate::bootstrap::{
    IDENTIFY_FORMAT_VERSION, IdentifyResponse, JoinerVerdict, check_joiner, fmt_cluster_id,
};
use pg_ha_core::cluster::{ClusterConfig, Failover, Leader, Recovery, SyncState};
use std::collections::HashMap;

const A: NodeId = 0x0a;
const B: NodeId = 0x0b;
const C: NodeId = 0x0c;
const NEW: NodeId = 0x0d;

fn record(name: &str, id: NodeId, role: MemberRole) -> Member {
    Member {
        name: name.into(),
        conn_url: String::new(),
        api_url: String::new(),
        state: MemberState::Running,
        role,
        wal_position: None,
        timeline: None,
        tags: Default::default(),
        version: None,
        rewind_check: false,
        lineage: None,
        watchdog_failed: false,
        node_id: Some(fmt_node_id(id)),
        quorum_settled: None,
        parameter_overrides: Vec::new(),
    }
}

/// Three healthy nodes; node A holds the lock as a running primary.
fn healthy() -> Cluster {
    Cluster {
        leader: Some(Leader {
            name: "n1".into(),
            version: 1,
        }),
        members: vec![
            record("n1", A, MemberRole::Primary),
            record("n2", B, MemberRole::Replica),
            record("n3", C, MemberRole::Replica),
        ],
        ..Default::default()
    }
}

fn grant() -> Recovery {
    Recovery {
        candidate: "n2".into(),
        lost: Vec::new(),
        snapshot: pg_ha_core::cluster::RecoverySnapshot {
            sync_leader: "n1".into(),
            voters: vec!["n2".into(), "n3".into()],
            quorum: 1,
            timeline: None,
            timeline_version: None,
        },
        timeline_loss: false,
        named_online: false,
        digest: String::new(),
        created_by: "n2".into(),
        pg_ha_version: "0".into(),
        expire_at_ms: None,
    }
}

fn metrics() -> MetricsSummary {
    MetricsSummary {
        joint: false,
        voters: vec![(A, Some(0)), (B, Some(3)), (C, Some(100))],
        node_count: 3,
        marker: MarkerRead::Absent,
    }
}

fn reason(r: Result<(), Refusal>) -> &'static str {
    r.unwrap_err().reason
}

fn quorum_sync() -> SyncState {
    SyncState {
        leader: "n1".into(),
        sync_standby: Some("n2,n3".into()),
        quorum: 1,
        kind: SyncKind::Quorum,
    }
}

#[test]
fn healthy_cluster_passes_every_gate() {
    assert!(check_add_preconditions(&healthy(), &metrics()).is_ok());
}

#[test]
fn change_in_progress() {
    let mut m = metrics();
    m.joint = true;
    assert_eq!(
        reason(check_add_preconditions(&healthy(), &m)),
        "change_in_progress"
    );
}

#[test]
fn voter_offline() {
    let mut c = healthy();
    c.members.retain(|m| m.name != "n3");
    let r = check_add_preconditions(&c, &metrics()).unwrap_err();
    assert_eq!(r.reason, "voter_offline");
    assert_eq!(r.code, MemberOpCode::MemberChangeRefused);
    assert_eq!(r.details["node_id"], fmt_node_id(C));
    // A record without a node id (older version) does not vouch for a voter.
    let mut c = healthy();
    c.members[2].node_id = None;
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "voter_offline"
    );
}

#[test]
fn voter_not_caught_up() {
    let mut m = metrics();
    m.voters[1].1 = Some(101);
    let r = check_add_preconditions(&healthy(), &m).unwrap_err();
    assert_eq!(r.reason, "voter_not_caught_up");
    assert_eq!(r.details["lag_entries"], 101);
    // No acknowledgement yet counts as not caught up.
    let mut m = metrics();
    m.voters[1].1 = None;
    assert_eq!(
        reason(check_add_preconditions(&healthy(), &m)),
        "voter_not_caught_up"
    );
    // 100 is still caught up (the negative control is `metrics()` itself).
}

#[test]
fn no_primary() {
    let mut c = healthy();
    c.leader = None;
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "no_primary"
    );
    // The holder's record is not a running primary.
    let mut c = healthy();
    c.members[0].role = MemberRole::Replica;
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "no_primary"
    );
    let mut c = healthy();
    c.members[0].state = MemberState::Starting;
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "no_primary"
    );
    // The holder has no record at all.
    let mut c = healthy();
    c.members.remove(0);
    let mut m = metrics();
    m.voters.remove(0);
    assert_eq!(reason(check_add_preconditions(&c, &m)), "no_primary");
}

#[test]
fn cluster_paused() {
    let mut c = healthy();
    c.config = Some(ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".into(), json!(true))]),
    });
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "cluster_paused"
    );
    // `pause: false` is the negative control.
    c.config = Some(ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".into(), json!(false))]),
    });
    assert!(check_add_preconditions(&c, &metrics()).is_ok());
}

#[test]
fn recovery_grant_active() {
    let mut c = healthy();
    c.recovery = Some(grant());
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "recovery_grant_active"
    );
}

#[test]
fn switchover_pending() {
    let mut c = healthy();
    c.failover = Some(Failover {
        leader: Some("n1".into()),
        candidate: None,
        scheduled_at: None,
    });
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "switchover_pending"
    );
}

#[test]
fn sync_not_settled_needs_a_settled_primary_in_quorum_mode() {
    let mut c = healthy();
    c.sync_state = Some(quorum_sync());
    for value in [None, Some(false)] {
        c.members[0].quorum_settled = value;
        assert_eq!(
            reason(check_add_preconditions(&c, &metrics())),
            "sync_not_settled",
            "{value:?}"
        );
    }
    c.members[0].quorum_settled = Some(true);
    assert!(check_add_preconditions(&c, &metrics()).is_ok());
    // Other modes do not look at the value.
    let mut c = healthy();
    c.members[0].quorum_settled = Some(false);
    c.sync_state = Some(SyncState {
        kind: SyncKind::Priority,
        ..quorum_sync()
    });
    assert!(check_add_preconditions(&c, &metrics()).is_ok());
    c.sync_state = Some(SyncState {
        leader: String::new(),
        ..quorum_sync()
    });
    assert!(check_add_preconditions(&c, &metrics()).is_ok());
}

#[test]
fn member_limit() {
    let mut m = metrics();
    m.node_count = MEMBER_LIMIT;
    let r = check_add_preconditions(&healthy(), &m).unwrap_err();
    assert_eq!(r.reason, "member_limit");
    assert_eq!(r.code, MemberOpCode::MemberChangeRefused);
    m.node_count = MEMBER_LIMIT - 1;
    assert!(check_add_preconditions(&healthy(), &m).is_ok());
}

/// Two conditions at once: the earlier one in the list is reported.
#[test]
fn the_first_failing_gate_is_reported() {
    // Everything is wrong at once; remove one condition at a time from the
    // front and the next reason shows.
    let mut c = healthy();
    c.members.retain(|m| m.name != "n3");
    c.config = Some(ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".into(), json!(true))]),
    });
    c.recovery = Some(grant());
    c.failover = Some(Failover {
        leader: None,
        candidate: None,
        scheduled_at: None,
    });
    c.sync_state = Some(quorum_sync());
    let mut m = metrics();
    m.joint = true;
    m.voters[1].1 = Some(500);
    m.node_count = MEMBER_LIMIT;
    let mut order = Vec::new();
    loop {
        match check_add_preconditions(&c, &m) {
            Ok(()) => break,
            Err(r) => {
                order.push(r.reason);
                match r.reason {
                    "change_in_progress" => m.joint = false,
                    "voter_offline" => c.members.push(record("n3", C, MemberRole::Replica)),
                    "voter_not_caught_up" => m.voters[1].1 = Some(0),
                    "cluster_paused" => c.config = None,
                    "recovery_grant_active" => c.recovery = None,
                    "switchover_pending" => c.failover = None,
                    "sync_not_settled" => c.members[0].quorum_settled = Some(true),
                    "member_limit" => m.node_count = 3,
                    other => panic!("unexpected {other}"),
                }
            }
        }
    }
    assert_eq!(
        order,
        [
            "change_in_progress",
            "voter_offline",
            "voter_not_caught_up",
            "cluster_paused",
            "recovery_grant_active",
            "switchover_pending",
            "sync_not_settled",
            "member_limit",
        ]
    );
    // `no_primary` sits between `voter_not_caught_up` and `cluster_paused`.
    let mut c = healthy();
    c.leader = None;
    c.config = Some(ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".into(), json!(true))]),
    });
    assert_eq!(
        reason(check_add_preconditions(&c, &metrics())),
        "no_primary"
    );
}

fn request(name: &str, addr: &str, id: NodeId) -> AddMemberRequest {
    AddMemberRequest {
        name: name.into(),
        addr: addr.into(),
        node_id: fmt_node_id(id),
    }
}

fn target(name: &str, addr: &str, id: NodeId) -> AddTarget {
    AddTarget::from_request(&request(name, addr, id)).unwrap()
}

fn nodes() -> Vec<(NodeId, String)> {
    vec![
        (A, "10.0.0.1:2380".into()),
        (B, "10.0.0.2:2380".into()),
        (C, "Node3.Example:2380".into()),
    ]
}

fn live(_: NodeId) -> bool {
    false
}

#[test]
fn a_new_node_has_no_conflict() {
    let t = target("n4", "10.0.0.4:2380", NEW);
    assert!(check_conflicts(&t, &nodes(), &healthy().members, &live).is_ok());
}

fn conflict_reason(t: &AddTarget, tomb: &dyn Fn(NodeId) -> bool) -> &'static str {
    let r = check_conflicts(t, &nodes(), &healthy().members, tomb).unwrap_err();
    assert_eq!(r.code, MemberOpCode::MemberConflict);
    r.reason
}

#[test]
fn node_id_removed() {
    let t = target("n4", "10.0.0.4:2380", NEW);
    assert_eq!(conflict_reason(&t, &|id| id == NEW), "node_id_removed");
    assert_eq!(conflict_reason(&t, &|id| id == NEW), "node_id_removed");
    // Another id in the record is not a conflict.
    assert!(check_conflicts(&t, &nodes(), &healthy().members, &|id| id == A).is_ok());
}

#[test]
fn node_id_in_use() {
    // Same id at another address.
    let t = target("n4", "10.0.0.4:2380", B);
    assert_eq!(conflict_reason(&t, &live), "node_id_in_use");
    // Same id and address but another name: still not a repeat.
    let t = target("other", "10.0.0.2:2380", B);
    assert_eq!(conflict_reason(&t, &live), "node_id_in_use");
}

#[test]
fn addr_in_use_ignores_host_case_only() {
    let t = target("n4", "NODE3.example:2380", NEW);
    assert_eq!(conflict_reason(&t, &live), "addr_in_use");
    let t = target("n4", "10.0.0.1:2380", NEW);
    assert_eq!(conflict_reason(&t, &live), "addr_in_use");
    // Another port is another address.
    let t = target("n4", "10.0.0.1:2381", NEW);
    assert!(check_conflicts(&t, &nodes(), &healthy().members, &live).is_ok());
}

#[test]
fn name_in_use_ignores_case_the_same_id_and_removed_ids() {
    let t = target("N2", "10.0.0.4:2380", NEW);
    assert_eq!(conflict_reason(&t, &live), "name_in_use");
    // The record belongs to a removed id: a stale record, not a conflict.
    assert!(check_conflicts(&t, &nodes(), &healthy().members, &|id| id == B).is_ok());
    // The record carries the id of the request (a node adding itself again).
    let mut members = healthy().members;
    members[1].node_id = Some(fmt_node_id(NEW));
    assert!(check_conflicts(&t, &nodes(), &members, &live).is_ok());
    // A record without a node id is live.
    let mut members = healthy().members;
    members[1].node_id = None;
    assert!(check_conflicts(&t, &nodes(), &members, &live).is_err());
}

#[test]
fn conflicts_are_reported_in_order() {
    // Id removed, id in use, address in use and name in use all at once.
    let t = target("n2", "10.0.0.1:2380", B);
    assert_eq!(conflict_reason(&t, &|id| id == B), "node_id_removed");
    assert_eq!(conflict_reason(&t, &live), "node_id_in_use");
    let t = target("n2", "10.0.0.1:2380", NEW);
    assert_eq!(conflict_reason(&t, &live), "addr_in_use");
    let t = target("n2", "10.0.0.4:2380", NEW);
    assert_eq!(conflict_reason(&t, &live), "name_in_use");
}

#[test]
fn replay_needs_the_same_id_and_address_and_no_other_name() {
    let members = healthy().members;
    assert!(is_replay(
        &target("n2", "10.0.0.2:2380", B),
        &nodes(),
        &members
    ));
    // Host case does not matter.
    assert!(is_replay(
        &target("n3", "NODE3.EXAMPLE:2380", C),
        &nodes(),
        &members
    ));
    // A node whose record has not appeared yet repeats too.
    assert!(is_replay(&target("n9", "10.0.0.2:2380", B), &nodes(), &[]));
    // Different address, different id, different recorded name: no replay.
    assert!(!is_replay(
        &target("n2", "10.0.0.9:2380", B),
        &nodes(),
        &members
    ));
    assert!(!is_replay(
        &target("n2", "10.0.0.4:2380", NEW),
        &nodes(),
        &members
    ));
    assert!(!is_replay(
        &target("n9", "10.0.0.2:2380", B),
        &nodes(),
        &members
    ));
}

fn answer(id: NodeId, name: &str, cluster: Option<u128>, pristine: bool) -> IdentifyResponse {
    IdentifyResponse {
        format_version: IDENTIFY_FORMAT_VERSION,
        node_id: fmt_node_id(id),
        name: name.into(),
        cluster_id: cluster.map(fmt_cluster_id),
        pristine,
        addrs: vec!["10.0.0.4:2380".into()],
        member_ids: None,
    }
}

const CLUSTER: u128 = 0x77;

fn joiner(a: &IdentifyResponse, learner: bool) -> Result<JoinerVerdict, MemberOpError> {
    check_joiner(
        a,
        &request("n4", "10.0.0.4:2380", NEW),
        Some(CLUSTER),
        learner,
    )
}

#[test]
fn a_pristine_node_with_the_requested_identity_is_fresh() {
    assert_eq!(
        joiner(&answer(NEW, "n4", None, true), false),
        Ok(JoinerVerdict::Fresh)
    );
}

#[test]
fn joiner_mismatch_reasons() {
    let cases = [
        (answer(B, "n4", None, true), "node_id"),
        (answer(NEW, "other", None, true), "name"),
        (answer(NEW, "", None, true), "name"),
        (answer(NEW, "n4", Some(0x99), true), "other_cluster"),
        (answer(NEW, "n4", None, false), "not_pristine"),
        (answer(NEW, "n4", Some(CLUSTER), false), "not_pristine"),
    ];
    for (a, why) in cases {
        let e = joiner(&a, false).unwrap_err();
        assert_eq!(e.code, MemberOpCode::JoinerMismatch, "{why}");
        assert_eq!(e.reason(), Some(why));
    }
}

#[test]
fn joiner_mismatch_reasons_are_reported_in_order() {
    // Wrong id, name, cluster and not pristine at once.
    let mut a = answer(B, "other", Some(0x99), false);
    assert_eq!(joiner(&a, false).unwrap_err().reason(), Some("node_id"));
    a.node_id = fmt_node_id(NEW);
    assert_eq!(joiner(&a, false).unwrap_err().reason(), Some("name"));
    a.name = "n4".into();
    assert_eq!(
        joiner(&a, false).unwrap_err().reason(),
        Some("other_cluster")
    );
    a.cluster_id = None;
    assert_eq!(
        joiner(&a, false).unwrap_err().reason(),
        Some("not_pristine")
    );
    a.pristine = true;
    assert_eq!(joiner(&a, false), Ok(JoinerVerdict::Fresh));
}

#[test]
fn a_learner_of_this_cluster_is_a_repeat() {
    let a = answer(NEW, "n4", Some(CLUSTER), false);
    assert_eq!(joiner(&a, true), Ok(JoinerVerdict::AlreadyLearner));
    // Not a learner (any more): the node holds state, so it is refused.
    assert_eq!(
        joiner(&a, false).unwrap_err().reason(),
        Some("not_pristine")
    );
    // Another cluster is refused before the learner check.
    let a = answer(NEW, "n4", Some(0x99), false);
    assert_eq!(
        joiner(&a, true).unwrap_err().reason(),
        Some("other_cluster")
    );
}

#[test]
fn an_answer_this_build_cannot_read_is_unreachable() {
    let mut a = answer(NEW, "n4", None, true);
    a.format_version += 1;
    assert_eq!(
        joiner(&a, false).unwrap_err().code,
        MemberOpCode::JoinerUnreachable
    );
    let mut a = answer(NEW, "n4", None, true);
    a.node_id = "not hex".into();
    assert_eq!(
        joiner(&a, false).unwrap_err().code,
        MemberOpCode::JoinerUnreachable
    );
}
fn set(ids: &[NodeId]) -> BTreeSet<NodeId> {
    ids.iter().copied().collect()
}
/// Three voters and the learner `NEW`.
fn uniform() -> MembershipState {
    MembershipState {
        nodes: set(&[A, B, C, NEW]),
        configs: vec![set(&[A, B, C])],
        committed: true,
    }
}
/// The joint step of promoting `NEW`.
fn joint() -> MembershipState {
    MembershipState {
        configs: vec![set(&[A, B, C]), set(&[A, B, C, NEW])],
        ..uniform()
    }
}
fn plan_reason(r: Result<PromotePlan, Refusal>) -> (MemberOpCode, &'static str) {
    let e = r.unwrap_err();
    (e.code, e.reason)
}
#[test]
fn promote_of_a_learner_starts_and_of_a_voter_is_a_repeat() {
    assert_eq!(plan_promote(NEW, &uniform()), Ok(PromotePlan::Start));
    assert_eq!(plan_promote(A, &uniform()), Ok(PromotePlan::AlreadyVoter));
}
#[test]
fn promote_of_an_unknown_node_is_not_found() {
    assert_eq!(
        plan_reason(plan_promote(0x99, &uniform())),
        (MemberOpCode::MemberNotFound, "not_a_member")
    );
}
#[test]
fn promote_waits_for_an_uncommitted_configuration() {
    for state in [uniform(), joint()] {
        let state = MembershipState {
            committed: false,
            ..state
        };
        for target in [NEW, A] {
            assert_eq!(
                plan_reason(plan_promote(target, &state)),
                (MemberOpCode::MemberChangeRefused, "change_in_progress"),
                "{state:?} {target}"
            );
        }
    }
}
#[test]
fn promote_during_its_own_joint_configuration_completes_it() {
    // The target already votes in the union, so a repeat must not read as
    // `already_voter`.
    assert_eq!(plan_promote(NEW, &joint()), Ok(PromotePlan::CompleteJoint));
}
#[test]
fn promote_of_another_node_during_a_joint_configuration_is_refused() {
    let mut state = joint();
    state.nodes.insert(0x0e);
    let r = plan_promote(0x0e, &state).unwrap_err();
    assert_eq!(
        (r.code, r.reason),
        (MemberOpCode::MemberChangeRefused, "change_in_progress")
    );
    assert_eq!(r.details["joint_target"], fmt_node_id(NEW));
    // An old voter is not the target either.
    assert_eq!(
        plan_reason(plan_promote(A, &state)),
        (MemberOpCode::MemberChangeRefused, "change_in_progress")
    );
}
#[test]
fn joint_shapes_other_than_a_promote_are_not_completed() {
    // A removal: the new set is a subset of the old one.
    let removal = MembershipState {
        configs: vec![set(&[A, B, C, NEW]), set(&[A, B, C])],
        ..uniform()
    };
    assert_eq!(removal.promote_target(), None);
    assert_eq!(
        plan_reason(plan_promote(NEW, &removal)),
        (MemberOpCode::MemberChangeRefused, "change_in_progress")
    );
    // Two ids added at once, a replacement, three sets.
    for configs in [
        vec![set(&[A, B]), set(&[A, B, C, NEW])],
        vec![set(&[A, B, C]), set(&[A, B, NEW])],
        vec![set(&[A, B, C]), set(&[A, B, C])],
        vec![set(&[A]), set(&[A, B]), set(&[A, B, C])],
    ] {
        let state = MembershipState {
            configs,
            ..uniform()
        };
        assert_eq!(state.promote_target(), None, "{state:?}");
        assert!(plan_promote(NEW, &state).is_err());
    }
    assert_eq!(joint().promote_target(), Some(NEW));
    assert_eq!(uniform().promote_target(), None);
}
fn promote_gate(c: &Cluster, m: &MetricsSummary, lag: Option<u64>) -> &'static str {
    check_promote_ready(c, m, NEW, lag).unwrap_err().reason
}
#[test]
fn promote_gates_are_the_add_gates_without_the_member_limit() {
    assert!(check_promote_ready(&healthy(), &metrics(), NEW, Some(0)).is_ok());
    let mut m = metrics();
    m.joint = true;
    assert_eq!(promote_gate(&healthy(), &m, Some(0)), "change_in_progress");
    let mut c = healthy();
    c.members.retain(|m| m.name != "n3");
    assert_eq!(promote_gate(&c, &metrics(), Some(0)), "voter_offline");
    let mut m = metrics();
    m.voters[1].1 = Some(101);
    assert_eq!(promote_gate(&healthy(), &m, Some(0)), "voter_not_caught_up");
    let mut c = healthy();
    c.leader = None;
    assert_eq!(promote_gate(&c, &metrics(), Some(0)), "no_primary");
    let mut c = healthy();
    c.config = Some(ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".into(), json!(true))]),
    });
    assert_eq!(promote_gate(&c, &metrics(), Some(0)), "cluster_paused");
    let mut c = healthy();
    c.recovery = Some(grant());
    assert_eq!(
        promote_gate(&c, &metrics(), Some(0)),
        "recovery_grant_active"
    );
    let mut c = healthy();
    c.failover = Some(Failover {
        leader: Some("n1".into()),
        candidate: None,
        scheduled_at: None,
    });
    assert_eq!(promote_gate(&c, &metrics(), Some(0)), "switchover_pending");
    let mut c = healthy();
    c.sync_state = Some(quorum_sync());
    assert_eq!(promote_gate(&c, &metrics(), Some(0)), "sync_not_settled");
    c.members[0].quorum_settled = Some(true);
    assert!(check_promote_ready(&c, &metrics(), NEW, Some(0)).is_ok());
    // A full cluster may still promote: the limit counts nodes, and a
    // promote adds none. The add refuses the same state.
    let mut m = metrics();
    m.node_count = MEMBER_LIMIT;
    assert!(check_promote_ready(&healthy(), &m, NEW, Some(0)).is_ok());
    assert_eq!(
        reason(check_add_preconditions(&healthy(), &m)),
        "member_limit"
    );
}
#[test]
fn a_learner_more_than_100_entries_behind_is_not_caught_up() {
    // 100 passes (the control), 101 and "no acknowledgement" do not.
    assert!(check_promote_ready(&healthy(), &metrics(), NEW, Some(100)).is_ok());
    let r = check_promote_ready(&healthy(), &metrics(), NEW, Some(101)).unwrap_err();
    assert_eq!(
        (r.code, r.reason),
        (MemberOpCode::MemberChangeRefused, "learner_not_caught_up")
    );
    assert_eq!(r.details["lag_entries"], 101);
    assert_eq!(r.details["node_id"], fmt_node_id(NEW));
    let r = check_promote_ready(&healthy(), &metrics(), NEW, None).unwrap_err();
    assert_eq!(r.reason, "learner_not_caught_up");
    assert!(r.details["lag_entries"].is_null());
    // The health gates come first.
    let mut c = healthy();
    c.leader = None;
    assert_eq!(promote_gate(&c, &metrics(), None), "no_primary");
}
#[test]
fn cancel_rolls_a_joint_promote_back_to_the_old_voters() {
    let plan = plan_cancel(&joint(), &MarkerRead::Absent, &|_| false).unwrap();
    assert_eq!(
        plan,
        CancelPlan::RollBackJoint {
            old: set(&[A, B, C]),
            target: NEW
        }
    );
}
#[test]
fn cancel_without_a_joint_configuration_is_not_found() {
    let r = plan_cancel(&uniform(), &MarkerRead::Absent, &|_| false).unwrap_err();
    assert_eq!(
        (r.code, r.reason),
        (MemberOpCode::MemberNotFound, "no_change")
    );
}
#[test]
fn cancel_is_refused_when_a_removed_node_is_involved() {
    for removed in [A, NEW] {
        let r = plan_cancel(&joint(), &MarkerRead::Absent, &|id| id == removed).unwrap_err();
        assert_eq!(r.code, MemberOpCode::ChangePastPointOfNoReturn, "{removed}");
        assert_eq!(r.details["node_id"], fmt_node_id(removed));
    }
    // Control: a removed id outside both sets does not matter.
    assert!(plan_cancel(&joint(), &MarkerRead::Absent, &|id| id == 0x99).is_ok());
    // Past the point of no return wins over the other refusals.
    let removal = MembershipState {
        configs: vec![set(&[A, B, C, NEW]), set(&[A, B, C])],
        committed: false,
        ..uniform()
    };
    assert_eq!(
        plan_cancel(&removal, &MarkerRead::Absent, &|id| id == NEW)
            .unwrap_err()
            .code,
        MemberOpCode::ChangePastPointOfNoReturn
    );
}
#[test]
fn cancel_waits_for_a_commit_and_refuses_other_joint_shapes() {
    let uncommitted = MembershipState {
        committed: false,
        ..joint()
    };
    let r = plan_cancel(&uncommitted, &MarkerRead::Absent, &|_| false).unwrap_err();
    assert_eq!(
        (r.code, r.reason),
        (MemberOpCode::MemberChangeRefused, "change_in_progress")
    );
    let removal = MembershipState {
        configs: vec![set(&[A, B, C, NEW]), set(&[A, B, C])],
        ..uniform()
    };
    // The joint step of a removal can only be completed: the removed-node
    // record has the id before that step is written.
    let r = plan_cancel(&removal, &MarkerRead::Absent, &|_| false).unwrap_err();
    assert_eq!(r.code, MemberOpCode::ChangePastPointOfNoReturn);
    assert_eq!(r.details["node_id"], fmt_node_id(NEW));
    // Another joint shape is not a promote.
    let other = MembershipState {
        configs: vec![set(&[A, B]), set(&[A, C])],
        ..uniform()
    };
    let r = plan_cancel(&other, &MarkerRead::Absent, &|_| false).unwrap_err();
    assert_eq!(
        (r.code, r.reason),
        (MemberOpCode::MemberChangeRefused, "change_in_progress")
    );
}

// ---------------------------------------------------------------- remove

fn marker_for(id: NodeId, name: &str) -> MarkerRead {
    let marker = Marker::remove(id, name, "h:1", 7);
    let raw = serde_json::to_string(&marker).unwrap();
    MarkerRead::Present { marker, raw }
}
/// A uniform membership of the voters A, B, C and the learner NEW.
fn nodes_without(ids: &[NodeId]) -> MembershipState {
    let mut state = uniform();
    for id in ids {
        state.nodes.remove(id);
        for c in &mut state.configs {
            c.remove(id);
        }
    }
    state
}
/// The joint step of removing `id` from A, B, C, NEW.
fn joint_removing(id: NodeId) -> MembershipState {
    let old = set(&[A, B, C]);
    let mut new = old.clone();
    new.remove(&id);
    MembershipState {
        nodes: set(&[A, B, C, NEW]),
        configs: vec![old, new],
        committed: true,
    }
}
fn steps(plan: &RemovePlan) -> Vec<RemoveStep> {
    plan.steps.clone()
}
use RemoveStep::{
    ChangeMembership, CreateMarker, DeleteMarker, DeleteRecord, Drain, Gates, Recheck,
};
const TOMB: RemoveStep = RemoveStep::Tombstone;

#[test]
fn tombstone_appends_once_and_keeps_the_newest_thousand() {
    let mut t = Tombstone::empty();
    assert!(t.push(A));
    assert!(!t.push(A), "a second push of the same id changes nothing");
    assert_eq!(t.len(), 1);
    assert_eq!(
        t.render(),
        r#"{"format_version":1,"ids":["000000000000000a"]}"#
    );
    assert_eq!(Tombstone::parse(&t.render()).unwrap(), t);
    let mut big = Tombstone::empty();
    for i in 1..=(TOMBSTONE_LIMIT as u64 + 5) {
        big.push(i);
    }
    assert_eq!(big.len(), TOMBSTONE_LIMIT);
    assert!(
        !big.contains(1) && !big.contains(5),
        "the oldest are dropped"
    );
    assert!(big.contains(6) && big.contains(TOMBSTONE_LIMIT as u64 + 5));
}
#[test]
fn tombstone_parse_refuses_what_it_cannot_rewrite() {
    for bad in [
        "",
        "not json",
        r#"{"ids":["000000000000000a"]}"#,
        r#"{"format_version":2,"ids":[]}"#,
        r#"{"format_version":1,"ids":["a"]}"#,
        r#"{"format_version":1,"ids":["000000000000000g"]}"#,
        r#"{"format_version":1,"ids":["000000000000000a","000000000000000a"]}"#,
        r#"{"format_version":1,"ids":[1]}"#,
    ] {
        assert!(Tombstone::parse(bad).is_err(), "{bad:?}");
    }
    // Control: the same shape with a valid id parses.
    assert!(Tombstone::parse(r#"{"format_version":1,"ids":["000000000000000a"]}"#).is_ok());
    assert!(Tombstone::parse(r#"{"format_version":1,"ids":[]}"#).is_ok());
}
#[test]
fn marker_reads_as_absent_present_or_unreadable() {
    let m = Marker::remove(A, "n1", "n1:2380", 5);
    let raw = serde_json::to_string(&m).unwrap();
    assert!(matches!(
        MarkerRead::parse(&raw),
        MarkerRead::Present { .. }
    ));
    assert_eq!(MarkerRead::parse(&raw).target(), Some(A));
    for bad in [
        "x",
        "{}",
        r#"{"format_version":2,"op":"remove","node_id":"000000000000000a","name":"n","addr":"a","started_at_ms":1}"#,
        r#"{"format_version":1,"op":"other","node_id":"000000000000000a","name":"n","addr":"a","started_at_ms":1}"#,
        r#"{"format_version":1,"op":"remove","node_id":"zz","name":"n","addr":"a","started_at_ms":1}"#,
    ] {
        assert!(
            matches!(MarkerRead::parse(bad), MarkerRead::Unreadable { .. }),
            "{bad}"
        );
    }
}
#[test]
fn a_marker_blocks_add_and_promote_but_not_its_own_remove() {
    let mut m = metrics();
    m.marker = marker_for(C, "n3");
    assert_eq!(
        reason(check_add_preconditions(&healthy(), &m)),
        "change_in_progress"
    );
    assert_eq!(
        reason(check_promote_ready(&healthy(), &m, NEW, Some(0))),
        "change_in_progress"
    );
    m.marker = MarkerRead::Unreadable { raw: "x".into() };
    assert_eq!(
        reason(check_add_preconditions(&healthy(), &m)),
        "change_in_progress"
    );
    // Control: no marker.
    assert!(check_add_preconditions(&healthy(), &metrics()).is_ok());
    // The remove's own gates do not look at the marker (the plan did).
    m.marker = marker_for(C, "n3");
    assert!(check_remove_preconditions(&healthy(), &m, &voter_target(C, "n3")).is_ok());
}
#[test]
fn remove_target_reads_the_joint_step_of_a_removal() {
    assert_eq!(joint_removing(C).remove_target(), Some(C));
    assert_eq!(joint_removing(C).promote_target(), None);
    assert_eq!(joint().remove_target(), None);
    assert_eq!(uniform().remove_target(), None);
    // Two ids at once, or a replacement, are not a remove.
    for configs in [
        vec![set(&[A, B, C]), set(&[A])],
        vec![set(&[A, B, C]), set(&[A, B, NEW])],
    ] {
        let state = MembershipState {
            configs,
            ..uniform()
        };
        assert_eq!(state.remove_target(), None);
    }
}

#[test]
fn plan_of_a_fresh_remove_runs_every_step() {
    let plan = plan_remove(C, &uniform(), false, &MarkerRead::Absent, A).unwrap();
    assert_eq!(plan.kind, RemoveKind::Fresh);
    assert_eq!(plan.change, ChangeKind::RemoveVoter);
    assert_eq!(
        steps(&plan),
        [
            Gates,
            CreateMarker,
            Drain,
            Recheck,
            TOMB,
            ChangeMembership,
            DeleteRecord,
            DeleteMarker
        ]
    );
    let plan = plan_remove(NEW, &uniform(), false, &MarkerRead::Absent, A).unwrap();
    assert_eq!(plan.change, ChangeKind::RemoveLearner);
    assert_eq!(plan.steps.len(), 8);
}
#[test]
fn the_tombstone_comes_before_the_membership_change_unless_the_leader_goes() {
    for target in [B, C, NEW] {
        let plan = plan_remove(target, &uniform(), false, &MarkerRead::Absent, A).unwrap();
        let at = |step| plan.steps.iter().position(|s| *s == step);
        assert!(at(TOMB) < at(ChangeMembership), "{target}");
        assert!(at(Drain) < at(TOMB), "{target}");
        assert!(at(Recheck) < at(TOMB), "{target}");
    }
    // The leader steps down once the change applies; its record and marker
    // are left to the next leader.
    let plan = plan_remove(A, &uniform(), false, &MarkerRead::Absent, A).unwrap();
    assert_eq!(
        steps(&plan),
        [Gates, CreateMarker, Drain, Recheck, ChangeMembership]
    );
}
#[test]
fn a_remove_resumes_from_the_marker_and_the_tombstone() {
    let marker = marker_for(C, "n3");
    let plan = plan_remove(C, &uniform(), false, &marker, A).unwrap();
    assert_eq!(plan.kind, RemoveKind::Resume);
    assert_eq!(
        steps(&plan),
        [
            Drain,
            Recheck,
            TOMB,
            ChangeMembership,
            DeleteRecord,
            DeleteMarker
        ]
    );
    // The record has the id: no gates, no wait, only the way forward.
    let plan = plan_remove(C, &uniform(), true, &marker, A).unwrap();
    assert_eq!(plan.kind, RemoveKind::Resume);
    assert_eq!(steps(&plan), [ChangeMembership, DeleteRecord, DeleteMarker]);
    let plan = plan_remove(C, &uniform(), true, &MarkerRead::Absent, A).unwrap();
    assert_eq!(steps(&plan), [ChangeMembership, DeleteRecord, DeleteMarker]);
    // The leader as target, resumed after the record had it somehow.
    let plan = plan_remove(A, &uniform(), true, &marker_for(A, "n1"), A).unwrap();
    assert_eq!(steps(&plan), [ChangeMembership]);
}
#[test]
fn the_joint_step_of_the_same_target_is_completed() {
    let plan = plan_remove(C, &joint_removing(C), true, &marker_for(C, "n3"), A).unwrap();
    assert_eq!(plan.kind, RemoveKind::Resume);
    assert_eq!(plan.change, ChangeKind::CompleteJoint);
    assert_eq!(steps(&plan), [ChangeMembership, DeleteRecord, DeleteMarker]);
    // The id is not recorded yet: write it first.
    let plan = plan_remove(C, &joint_removing(C), false, &marker_for(C, "n3"), A).unwrap();
    assert_eq!(
        steps(&plan),
        [TOMB, ChangeMembership, DeleteRecord, DeleteMarker]
    );
    // The leader as target: only the change.
    let plan = plan_remove(A, &joint_removing(A), false, &marker_for(A, "n1"), A).unwrap();
    assert_eq!(steps(&plan), [ChangeMembership]);
}
#[test]
fn another_joint_configuration_is_a_change_in_progress() {
    for (state, why) in [
        (joint_removing(B), "another target"),
        (joint(), "a promote"),
    ] {
        let r = plan_remove(C, &state, false, &MarkerRead::Absent, A).unwrap_err();
        assert_eq!(
            (r.code, r.reason),
            (MemberOpCode::MemberChangeRefused, "change_in_progress"),
            "{why}"
        );
    }
    // Control: the same target is let through.
    assert!(plan_remove(C, &joint_removing(C), true, &MarkerRead::Absent, A).is_ok());
}
#[test]
fn a_node_that_is_gone_is_already_removed_finished_or_not_found() {
    let gone = nodes_without(&[C]);
    let plan = plan_remove(C, &gone, true, &MarkerRead::Absent, A).unwrap();
    assert_eq!(plan.kind, RemoveKind::AlreadyRemoved);
    assert_eq!(plan.change, ChangeKind::None);
    assert_eq!(steps(&plan), [DeleteRecord, DeleteMarker]);
    // Out of the membership, not in the record, the marker has it: the leader
    // that did it stepped down; finish.
    let plan = plan_remove(C, &gone, false, &marker_for(C, "n3"), A).unwrap();
    assert_eq!(plan.kind, RemoveKind::Finish);
    assert_eq!(steps(&plan), [TOMB, DeleteRecord, DeleteMarker]);
    // Out, not recorded, no marker: it never was a member.
    let r = plan_remove(C, &gone, false, &MarkerRead::Absent, A).unwrap_err();
    assert_eq!(
        (r.code, r.reason),
        (MemberOpCode::MemberNotFound, "not_a_member")
    );
    // A marker for another node does not make it a member.
    let r = plan_remove(C, &gone, false, &marker_for(B, "n2"), A).unwrap_err();
    assert_eq!(r.code, MemberOpCode::MemberNotFound);
}
#[test]
fn a_marker_of_another_node_or_an_unreadable_one_is_a_change_in_progress() {
    let r = plan_remove(C, &uniform(), false, &marker_for(B, "n2"), A).unwrap_err();
    assert_eq!(r.reason, "change_in_progress");
    assert_eq!(r.details["change_node_id"], fmt_node_id(B));
    let r = plan_remove(
        C,
        &uniform(),
        false,
        &MarkerRead::Unreadable { raw: "x".into() },
        A,
    )
    .unwrap_err();
    assert_eq!(r.reason, "change_in_progress");
    let uncommitted = MembershipState {
        committed: false,
        ..uniform()
    };
    let r = plan_remove(C, &uncommitted, false, &MarkerRead::Absent, A).unwrap_err();
    assert_eq!(r.reason, "change_in_progress");
}

fn voter_target(id: NodeId, name: &str) -> RemoveTarget {
    RemoveTarget {
        id,
        name: name.into(),
        is_voter: true,
    }
}
fn learner_target() -> RemoveTarget {
    RemoveTarget {
        id: NEW,
        name: "n4".into(),
        is_voter: false,
    }
}
fn remove_reason(c: &Cluster, m: &MetricsSummary, t: &RemoveTarget) -> &'static str {
    check_remove_preconditions(c, m, t).unwrap_err().reason
}
fn data(entries: &[(&str, Value)]) -> Option<ClusterConfig> {
    Some(ClusterConfig {
        version: 1,
        data: entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect(),
    })
}
#[test]
fn a_healthy_cluster_lets_a_voter_and_a_learner_go() {
    assert!(check_remove_preconditions(&healthy(), &metrics(), &voter_target(C, "n3")).is_ok());
    assert!(check_remove_preconditions(&healthy(), &metrics(), &learner_target()).is_ok());
}
#[test]
fn remove_refuses_each_unhealthy_condition_and_passes_without_it() {
    let t = voter_target(C, "n3");
    type Breaker = fn(&mut Cluster, &mut MetricsSummary);
    let cases: [(&str, Breaker); 8] = [
        ("change_in_progress", |_, m| m.joint = true),
        ("voter_offline", |c, _| c.members.retain(|m| m.name != "n2")),
        ("voter_not_caught_up", |_, m| m.voters[1].1 = Some(500)),
        ("no_primary", |c, _| c.leader = None),
        ("cluster_paused", |c, _| {
            c.config = data(&[("pause", json!(true))])
        }),
        ("recovery_grant_active", |c, _| c.recovery = Some(grant())),
        ("switchover_pending", |c, _| {
            c.failover = Some(Failover {
                leader: Some("n1".into()),
                candidate: None,
                scheduled_at: None,
            })
        }),
        ("sync_not_settled", |c, _| {
            c.sync_state = Some(quorum_sync());
        }),
    ];
    for (expected, break_it) in cases {
        let (mut c, mut m) = (healthy(), metrics());
        break_it(&mut c, &mut m);
        assert_eq!(remove_reason(&c, &m, &t), expected);
    }
    // Controls: the same cluster with the condition undone passes.
    let mut c = healthy();
    c.sync_state = Some(quorum_sync());
    c.members[0].quorum_settled = Some(true);
    assert!(check_remove_preconditions(&c, &metrics(), &t).is_ok());
}
#[test]
fn remove_refuses_the_lock_holder_and_the_sync_leader() {
    let c = healthy();
    let r = check_remove_preconditions(&c, &metrics(), &voter_target(A, "n1")).unwrap_err();
    assert_eq!(r.reason, "target_holds_leader_lock");
    assert_eq!(r.code, MemberOpCode::MemberChangeRefused);
    // The holder is found by the record's id as well as by the name given.
    let r = check_remove_preconditions(&c, &metrics(), &voter_target(A, "other")).unwrap_err();
    assert_eq!(r.reason, "target_holds_leader_lock");
    let mut c = healthy();
    c.sync_state = Some(SyncState {
        leader: "n3".into(),
        sync_standby: Some("n2".into()),
        quorum: 0,
        kind: SyncKind::Priority,
    });
    assert_eq!(
        remove_reason(&c, &metrics(), &voter_target(C, "n3")),
        "target_is_sync_leader"
    );
    // Control: another node is not the sync leader.
    assert!(check_remove_preconditions(&c, &metrics(), &voter_target(B, "n2")).is_ok());
    // An empty /sync names nobody.
    c.sync_state = Some(SyncState {
        leader: String::new(),
        sync_standby: None,
        quorum: 0,
        kind: SyncKind::Priority,
    });
    assert!(check_remove_preconditions(&c, &metrics(), &voter_target(C, "n3")).is_ok());
}
#[test]
fn remove_refuses_the_source_of_a_cascade() {
    let mut c = healthy();
    c.members[1]
        .tags
        .insert("replicatefrom".into(), json!("N3"));
    let r = check_remove_preconditions(&c, &metrics(), &voter_target(C, "n3")).unwrap_err();
    assert_eq!(r.reason, "cascade_source");
    assert_eq!(r.details["followers"], json!(["n2"]));
    // Control: the tag names another node.
    c.members[1]
        .tags
        .insert("replicatefrom".into(), json!("n1"));
    assert!(check_remove_preconditions(&c, &metrics(), &voter_target(C, "n3")).is_ok());
}
#[test]
fn remove_refuses_to_leave_fewer_synchronous_standbys_than_configured() {
    let mut c = healthy();
    c.config = data(&[
        ("synchronous_mode", json!("quorum")),
        ("synchronous_node_count", json!(2)),
    ]);
    c.sync_state = Some(quorum_sync());
    c.members[0].quorum_settled = Some(true);
    let r = check_remove_preconditions(&c, &metrics(), &voter_target(C, "n3")).unwrap_err();
    assert_eq!(r.reason, "sync_would_degrade");
    assert_eq!(r.details["eligible"], 1);
    // Controls: a count of one, asynchronous mode, an unparsable mode, and a
    // spare replica each let it through.
    for config in [
        data(&[
            ("synchronous_mode", json!("quorum")),
            ("synchronous_node_count", json!(1)),
        ]),
        data(&[
            ("synchronous_mode", json!("async")),
            ("synchronous_node_count", json!(2)),
        ]),
        data(&[
            ("synchronous_mode", json!(true)),
            ("synchronous_node_count", json!(2)),
        ]),
    ] {
        c.config = config;
        assert!(
            check_remove_preconditions(&c, &metrics(), &voter_target(C, "n3")).is_ok(),
            "{:?}",
            c.config
        );
    }
    c.config = data(&[
        ("synchronous_mode", json!("sync")),
        ("synchronous_node_count", json!(2)),
    ]);
    c.sync_state = Some(SyncState {
        kind: SyncKind::Priority,
        ..quorum_sync()
    });
    assert_eq!(
        remove_reason(&c, &metrics(), &voter_target(C, "n3")),
        "sync_would_degrade"
    );
    c.members.push(record("n4", NEW, MemberRole::Replica));
    assert!(check_remove_preconditions(&c, &metrics(), &voter_target(C, "n3")).is_ok());
    // A nosync replica does not count; neither does one that is not running.
    c.members[3].tags.insert("nosync".into(), json!(true));
    assert_eq!(
        remove_reason(&c, &metrics(), &voter_target(C, "n3")),
        "sync_would_degrade"
    );
    c.members[3].tags.clear();
    c.members[3].state = MemberState::Stopped;
    assert_eq!(
        remove_reason(&c, &metrics(), &voter_target(C, "n3")),
        "sync_would_degrade"
    );
}
#[test]
fn an_offline_voter_goes_when_every_other_voter_is_up_and_two_remain() {
    let mut c = healthy();
    c.members.retain(|m| m.name != "n3");
    // Voters A, B stay: online and caught up. Control: the target's own lag
    // and record do not count.
    let mut m = metrics();
    m.voters[2].1 = None;
    assert!(check_remove_preconditions(&c, &m, &voter_target(C, "n3")).is_ok());
    // Another voter offline too.
    let mut c2 = c.clone();
    c2.members.retain(|m| m.name != "n2");
    assert_eq!(
        remove_reason(&c2, &m, &voter_target(C, "n3")),
        "voter_offline"
    );
    // Another voter behind.
    let mut m2 = m.clone();
    m2.voters[1].1 = Some(900);
    assert_eq!(
        remove_reason(&c, &m2, &voter_target(C, "n3")),
        "voter_not_caught_up"
    );
    // One voter would remain: refused for an offline target ...
    let mut m3 = m.clone();
    m3.voters.remove(1);
    let r = check_remove_preconditions(&c, &m3, &voter_target(C, "n3")).unwrap_err();
    assert_eq!(r.reason, "would_leave_no_voters");
    assert_eq!(r.details["remaining"], 1);
    assert_eq!(r.details["required"], 2);
    // ... and allowed for an online one (control).
    let online = healthy();
    assert!(check_remove_preconditions(&online, &m3, &voter_target(C, "n3")).is_ok());
    // Nobody would remain.
    let mut m4 = metrics();
    m4.voters = vec![(C, Some(0))];
    let r = check_remove_preconditions(&online, &m4, &voter_target(C, "n3")).unwrap_err();
    assert_eq!(r.reason, "would_leave_no_voters");
    assert_eq!(r.details["required"], 1);
}
#[test]
fn a_learner_goes_without_asking_the_voters() {
    let mut c = healthy();
    c.members.retain(|m| m.name != "n2");
    let mut m = metrics();
    m.voters[0].1 = Some(900);
    m.voters[1].1 = None;
    assert!(check_remove_preconditions(&c, &m, &learner_target()).is_ok());
    // The same conditions refuse an add and a voter's removal.
    assert_eq!(reason(check_add_preconditions(&c, &m)), "voter_offline");
    assert_eq!(
        remove_reason(&c, &m, &voter_target(C, "n3")),
        "voter_offline"
    );
    // The other gates still apply to a learner.
    c.leader = None;
    assert_eq!(remove_reason(&c, &m, &learner_target()), "no_primary");
}
#[test]
fn remove_reports_the_first_failing_gate() {
    let mut c = healthy();
    c.members[1]
        .tags
        .insert("replicatefrom".into(), json!("n3"));
    c.config = data(&[
        ("pause", json!(true)),
        ("synchronous_mode", json!("quorum")),
        ("synchronous_node_count", json!(2)),
    ]);
    c.recovery = Some(grant());
    c.failover = Some(Failover {
        leader: None,
        candidate: None,
        scheduled_at: None,
    });
    c.sync_state = Some(SyncState {
        leader: "n3".into(),
        ..quorum_sync()
    });
    let mut m = metrics();
    m.joint = true;
    m.voters = vec![(A, Some(0)), (B, Some(500)), (C, Some(0))];
    c.members.retain(|r| r.name != "n2");
    c.members.push(record("n2", B, MemberRole::Replica));
    c.members.retain(|r| r.name != "n1");
    let t = voter_target(A, "n1");
    let mut order = Vec::new();
    loop {
        match check_remove_preconditions(&c, &m, &t) {
            Ok(()) => break,
            Err(r) => {
                order.push(r.reason);
                match r.reason {
                    "change_in_progress" => m.joint = false,
                    "voter_not_caught_up" => m.voters[1].1 = Some(0),
                    "no_primary" => {
                        c.members.push(record("n1", A, MemberRole::Primary));
                        c.leader = Some(Leader {
                            name: "n1".into(),
                            version: 1,
                        });
                    }
                    "cluster_paused" => {
                        c.config = data(&[
                            ("synchronous_mode", json!("quorum")),
                            ("synchronous_node_count", json!(2)),
                        ])
                    }
                    "recovery_grant_active" => c.recovery = None,
                    "switchover_pending" => c.failover = None,
                    "sync_not_settled" => c.members.last_mut().unwrap().quorum_settled = Some(true),
                    // The gates after the lock holder are checked one by one
                    // above; the chain ends here.
                    _ => break,
                }
            }
        }
    }
    assert_eq!(
        order,
        [
            "change_in_progress",
            "voter_not_caught_up",
            "no_primary",
            "cluster_paused",
            "recovery_grant_active",
            "switchover_pending",
            "sync_not_settled",
            "target_holds_leader_lock",
        ],
        "{order:?}"
    );
}

#[test]
fn cancel_clears_a_marker_that_is_before_its_point_of_no_return() {
    let marker = marker_for(C, "n3");
    let raw = match &marker {
        MarkerRead::Present { raw, .. } => raw.clone(),
        _ => unreachable!(),
    };
    let plan = plan_cancel(&uniform(), &marker, &|_| false).unwrap();
    assert!(
        matches!(&plan, CancelPlan::ClearMarker { raw: r, marker: Some(m) } if *r == raw && m.name == "n3")
    );
    // An unreadable marker can be cleared as well, by its raw text.
    let bad = MarkerRead::Unreadable { raw: "x".into() };
    assert_eq!(
        plan_cancel(&uniform(), &bad, &|_| false).unwrap(),
        CancelPlan::ClearMarker {
            raw: "x".into(),
            marker: None
        }
    );
}
#[test]
fn cancel_of_a_removal_is_refused_past_the_point_of_no_return() {
    let marker = marker_for(C, "n3");
    // The record has the id.
    let r = plan_cancel(&uniform(), &marker, &|id| id == C).unwrap_err();
    assert_eq!(r.code, MemberOpCode::ChangePastPointOfNoReturn);
    // The node left the membership (the leader finished the change).
    let r = plan_cancel(&nodes_without(&[C]), &marker, &|_| false).unwrap_err();
    assert_eq!(r.code, MemberOpCode::ChangePastPointOfNoReturn);
    // The joint step of the removal, with or without a readable marker.
    for m in [
        marker.clone(),
        MarkerRead::Unreadable { raw: "x".into() },
        MarkerRead::Absent,
    ] {
        let r = plan_cancel(&joint_removing(C), &m, &|_| false).unwrap_err();
        assert_eq!(r.code, MemberOpCode::ChangePastPointOfNoReturn);
    }
}
#[test]
fn cancel_without_marker_or_joint_has_nothing_to_cancel() {
    let r = plan_cancel(&uniform(), &MarkerRead::Absent, &|_| false).unwrap_err();
    assert_eq!(
        (r.code, r.reason),
        (MemberOpCode::MemberNotFound, "no_change")
    );
    let uncommitted = MembershipState {
        committed: false,
        ..uniform()
    };
    let r = plan_cancel(&uncommitted, &marker_for(C, "n3"), &|_| false).unwrap_err();
    assert_eq!(r.reason, "change_in_progress");
}
