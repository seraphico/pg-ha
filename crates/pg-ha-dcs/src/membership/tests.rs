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
