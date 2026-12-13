//! In-process tests of `member add` on three real Raft nodes: through the
//! leader and through a follower (which forwards), repeats, a joiner that
//! needs a snapshot, conflicts, joiner checks, the health gates on the real
//! leader path, and concurrent requests.
use super::identity_tests::{
    ONE_AT_A_TIME, TestNode, form_cluster, free_addrs, leader_of, open, put, test_dir, wait_value,
};
use super::*;
use pg_ha_core::cluster::RecoverySnapshot;
use pg_ha_core::membership::OUTCOME_ADDED;
use serde_json::json;
use std::collections::BTreeSet;
use std::time::Duration;

const MEMBERS: &str = "/service/identity/members/";
pub(super) const REMOVED_KEY: &str = "/service/identity/removed_nodes";

/// A node of the test cluster that serves the member-op route too.
pub(super) async fn start_node(
    name: &str,
    dir: &std::path::Path,
    addr: &str,
    configured: &[String],
) -> TestNode {
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let dcs = Arc::new(open(name, dir).await);
    let router = crate::raft_router_with_member_ops(dcs.clone(), configured.to_vec());
    let server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await;
    });
    TestNode {
        dcs,
        dir: dir.to_path_buf(),
        addr: addr.to_string(),
        configured: configured.to_vec(),
        server,
    }
}

pub(super) struct Fx {
    pub(super) base: PathBuf,
    pub(super) nodes: Vec<TestNode>,
    pub(super) joiners: Vec<TestNode>,
}

impl Fx {
    /// Three formed nodes `node0..node2`; `node0` is the PostgreSQL primary
    /// in the member records, whichever node leads Raft.
    pub(super) async fn start(label: &str) -> Fx {
        let base = test_dir(label);
        let addrs = free_addrs(3).await;
        let mut nodes = Vec::new();
        for (i, addr) in addrs.iter().enumerate() {
            nodes.push(
                start_node(
                    &format!("node{i}"),
                    &base.join(format!("n{i}")),
                    addr,
                    &addrs,
                )
                .await,
            );
        }
        form_cluster(&nodes).await;
        let fx = Fx {
            base,
            nodes,
            joiners: Vec::new(),
        };
        fx.heal(None).await;
        fx
    }

    pub(super) fn leader(&self) -> &TestNode {
        let id = leader_of(&self.nodes[0]).expect("a leader");
        self.nodes
            .iter()
            .find(|n| n.dcs.identity().node_id == id)
            .expect("the leader is one of the nodes")
    }

    pub(super) fn follower(&self) -> &TestNode {
        let id = leader_of(&self.nodes[0]).expect("a leader");
        self.nodes
            .iter()
            .find(|n| n.dcs.identity().node_id != id)
            .unwrap()
    }

    /// Healthy member records, the lock held by `node0` running as primary,
    /// and every voter caught up on the leader. `settled` is the
    /// `quorum_settled` the primary publishes.
    pub(super) async fn heal(&self, settled: Option<bool>) {
        for (i, n) in self.nodes.iter().enumerate() {
            let mut data = json!({
                "name": format!("node{i}"),
                "conn_url": "",
                "api_url": "",
                "state": "running",
                "role": if i == 0 { "primary" } else { "replica" },
                "tags": {},
            });
            if let (0, Some(s)) = (i, settled) {
                data["quorum_settled"] = json!(s);
            }
            assert!(n.dcs.touch_member(&data).await.unwrap());
        }
        let primary = &self.nodes[0].dcs;
        let lock = Leader {
            name: "node0".into(),
            version: 0,
        };
        if !primary.attempt_to_acquire_leader().await.unwrap() {
            assert!(primary.update_leader(&lock).await.unwrap());
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let m = self.leader().dcs.metrics_summary().await;
            if m.voters
                .iter()
                .all(|(_, lag)| lag.is_some_and(|l| l <= crate::membership::CATCH_UP_LAG))
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "voters never caught up"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A pristine node that waits to be added.
    pub(super) async fn joiner(&mut self, name: &str) -> usize {
        let mut configured = self.nodes[0].configured.clone();
        let addr = free_addrs(1).await.remove(0);
        configured.push(addr.clone());
        configured.sort();
        let node = start_node(name, &self.base.join(name), &addr, &configured).await;
        self.joiners.push(node);
        self.joiners.len() - 1
    }

    pub(super) fn request(&self, joiner: usize, name: &str) -> AddMemberRequest {
        let j = &self.joiners[joiner];
        AddMemberRequest {
            name: name.into(),
            addr: j.addr.clone(),
            node_id: fmt_node_id(j.dcs.identity().node_id),
        }
    }

    /// Voters and learners as the leader sees them.
    pub(super) fn membership(&self) -> (BTreeSet<NodeId>, BTreeSet<NodeId>) {
        let m = self.leader().dcs.raft().metrics().borrow().clone();
        let ms = m.membership_config.membership();
        (ms.voter_ids().collect(), ms.learner_ids().collect())
    }

    pub(super) async fn stop(self) {
        for n in self.joiners.into_iter().chain(self.nodes) {
            let _ = n.stop().await;
        }
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

pub(super) async fn eventually(what: &str, ok: impl FnMut() -> bool) {
    eventually_within(what, Duration::from_secs(20), ok).await;
}
/// [`eventually`] with its own deadline, for waits such as an election that
/// a loaded machine can stretch.
pub(super) async fn eventually_within(what: &str, limit: Duration, mut ok: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + limit;
    while !ok() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) fn reason(e: &MemberOpError) -> &str {
    e.reason().unwrap_or("")
}

pub(super) fn hex(n: &TestNode) -> String {
    fmt_node_id(n.dcs.identity().node_id)
}

/// A healthy cluster takes a new node as a learner through the leader and
/// through a follower; a repeat changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn add_through_leader_and_follower_then_repeat() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("add-basic").await;
    let (voters0, learners0) = fx.membership();
    assert_eq!((voters0.len(), learners0.len()), (3, 0));
    let j1 = fx.joiner("node3").await;
    let req = fx.request(j1, "node3");
    let ok = fx.leader().dcs.member_add(&req).await.unwrap();
    assert_eq!(ok.code, OUTCOME_ADDED);
    assert_eq!(ok.role.as_deref(), Some("learner"));
    assert_eq!(ok.node_id.as_deref(), Some(req.node_id.as_str()));
    let (voters, learners) = fx.membership();
    assert_eq!(voters, voters0);
    assert_eq!(
        learners,
        BTreeSet::from([fx.joiners[j1].dcs.identity().node_id])
    );
    // The new node adopts the cluster id and sees itself as a learner.
    let joined = fx.joiners[j1].dcs.clone();
    eventually("learner role", || {
        joined.raft_role_name() == Some("learner")
    })
    .await;
    assert_eq!(
        joined.identity().cluster_id,
        fx.leader().dcs.identity().cluster_id
    );
    // The view on the leader: four nodes, the learner caught up and named
    // once it publishes a record; on a follower the lag is unknown.
    let leader = fx.leader().dcs.clone();
    let mut view = leader.membership_view().await.unwrap();
    for _ in 0..100 {
        let n = view
            .nodes
            .iter()
            .find(|n| n.node_id == req.node_id)
            .unwrap();
        if n.caught_up == Some(true) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        view = leader.membership_view().await.unwrap();
    }
    assert_eq!(view.nodes.len(), 4);
    assert_eq!(view.voters.len(), 3);
    assert_eq!(view.learners, vec![req.node_id.clone()]);
    assert!(!view.joint);
    assert_eq!(view.raft_leader, Some(hex(fx.leader())));
    assert_eq!(view.change, None);
    assert!(view.notices.is_empty(), "{:?}", view.notices);
    let learner = view
        .nodes
        .iter()
        .find(|n| n.node_id == req.node_id)
        .unwrap();
    assert_eq!(learner.role, "learner");
    assert_eq!(learner.caught_up, Some(true));
    assert_eq!(learner.name, None);
    let voter = view
        .nodes
        .iter()
        .find(|n| n.name.as_deref() == Some("node1"))
        .unwrap();
    assert_eq!(voter.role, "voter");
    let fview = fx.follower().dcs.membership_view().await.unwrap();
    assert!(
        fview
            .nodes
            .iter()
            .all(|n| n.caught_up.is_none() && n.lag_entries.is_none())
    );
    // A repeat of the same request, through the leader and a follower.
    for node in [fx.leader(), fx.follower()] {
        let again = node.dcs.member_add(&req).await.unwrap();
        assert_eq!(again.code, OUTCOME_ALREADY_MEMBER);
        assert_eq!(again.role.as_deref(), Some("learner"));
    }
    assert_eq!(fx.membership(), (voters, learners));
    // Through a follower, which forwards to the leader.
    let j2 = fx.joiner("node4").await;
    let req2 = fx.request(j2, "node4");
    let ok = fx.follower().dcs.member_add(&req2).await.unwrap();
    assert_eq!(ok.code, OUTCOME_ADDED);
    assert_eq!(fx.membership().1.len(), 2);
    let second = fx.joiners[j2].dcs.clone();
    eventually("second learner", || {
        second.raft_role_name() == Some("learner")
    })
    .await;
    // An even voter count is not what this view shows here (3 voters).
    fx.stop().await;
}

/// A node with an empty directory added after the log was purged gets a
/// snapshot and catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pristine_node_added_after_the_log_was_purged_catches_up_by_snapshot() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("add-snapshot").await;
    for i in 0..5 {
        put(fx.leader(), &format!("before-{i}")).await;
    }
    put(fx.leader(), "after").await;
    let raft = fx.leader().dcs.raft().clone();
    raft.trigger().snapshot().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let upto = loop {
        if let Some(s) = raft.metrics().borrow().snapshot {
            break s;
        }
        assert!(tokio::time::Instant::now() < deadline, "no snapshot built");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    raft.trigger().purge_log(upto.index).await.unwrap();
    eventually("log purged", || {
        raft.metrics()
            .borrow()
            .purged
            .is_some_and(|p| p.index >= upto.index)
    })
    .await;
    fx.heal(None).await;
    let j = fx.joiner("node3").await;
    assert!(fx.joiners[j].dcs.store().is_pristine().await);
    let req = fx.request(j, "node3");
    let ok = fx.leader().dcs.member_add(&req).await.unwrap();
    assert_eq!(ok.code, OUTCOME_ADDED);
    wait_value(&fx.joiners[j], "after").await;
    let joined = fx.joiners[j].dcs.clone();
    eventually("snapshot installed", || {
        joined.raft().metrics().borrow().snapshot.is_some()
    })
    .await;
    // The snapshot predates the add; the entry that lists the node follows it.
    eventually("learner role", || {
        joined.raft_role_name() == Some("learner")
    })
    .await;
    fx.stop().await;
}

pub(super) fn tombstone_value(ids: &[NodeId]) -> String {
    let ids: Vec<String> = ids.iter().map(|i| fmt_node_id(*i)).collect();
    json!({"format_version": 1, "ids": ids}).to_string()
}

/// Id, address and name conflicts and every joiner check refuse before any
/// membership change; a request that is right then succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conflicts_and_joiner_checks_refuse_without_changing_the_membership() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("add-conflicts").await;
    let before = fx.membership();
    let leader = fx.leader().dcs.clone();
    let existing = &fx.nodes[1];
    let fresh = |name: &str, addr: &str, id: NodeId| AddMemberRequest {
        name: name.into(),
        addr: addr.into(),
        node_id: fmt_node_id(id),
    };
    // Conflicts (no joiner needed: they are found before identify).
    let removed: NodeId = 0x00aa_bbcc_ddee_ff01;
    let r = leader
        .propose(Request::Set {
            key: REMOVED_KEY.into(),
            value: tombstone_value(&[removed]),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    let cases = [
        (fresh("ghost", "127.0.0.1:1", removed), "node_id_removed"),
        (
            fresh("x1", "127.0.0.1:1", existing.dcs.identity().node_id),
            "node_id_in_use",
        ),
        (
            fresh("x2", &existing.addr, 0x1234_5678_9abc_def0),
            "addr_in_use",
        ),
        (
            fresh("NODE1", "127.0.0.1:1", 0x2222_2222_2222_2222),
            "name_in_use",
        ),
    ];
    for (req, why) in cases {
        let e = leader.member_add(&req).await.unwrap_err();
        assert_eq!(e.code, MemberOpCode::MemberConflict, "{why}");
        assert_eq!(reason(&e), why);
        assert_eq!(fx.membership(), before, "{why}");
    }
    // A joiner that does not answer.
    let dead = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().to_string()
    };
    let e = leader
        .member_add(&fresh("ghost2", &dead, 0x3333_3333_3333_3333))
        .await
        .unwrap_err();
    assert_eq!(e.code, MemberOpCode::JoinerUnreachable);
    assert_eq!(fx.membership(), before);
    // The joiner is not what the request says.
    let j = fx.joiner("node3").await;
    let mut wrong_id = fx.request(j, "node3");
    wrong_id.node_id = fmt_node_id(0x4444_4444_4444_4444);
    let e = leader.member_add(&wrong_id).await.unwrap_err();
    assert_eq!(
        (e.code, reason(&e)),
        (MemberOpCode::JoinerMismatch, "node_id")
    );
    let e = leader
        .member_add(&fx.request(j, "node3-other"))
        .await
        .unwrap_err();
    assert_eq!((e.code, reason(&e)), (MemberOpCode::JoinerMismatch, "name"));
    // A node of another cluster.
    let other = fx.joiner("other").await;
    fx.joiners[other]
        .dcs
        .store()
        .ensure_cluster_id()
        .await
        .unwrap();
    let e = leader
        .member_add(&fx.request(other, "other"))
        .await
        .unwrap_err();
    assert_eq!(
        (e.code, reason(&e)),
        (MemberOpCode::JoinerMismatch, "other_cluster")
    );
    // A node that holds Raft state but has no cluster id.
    let dirty = fx.joiner("dirty").await;
    let d = &fx.joiners[dirty];
    let own = BTreeMap::from([(d.dcs.identity().node_id, BasicNode::new(&d.addr))]);
    d.dcs.raft().initialize(own).await.unwrap();
    let e = leader
        .member_add(&fx.request(dirty, "dirty"))
        .await
        .unwrap_err();
    assert_eq!(
        (e.code, reason(&e)),
        (MemberOpCode::JoinerMismatch, "not_pristine")
    );
    assert_eq!(fx.membership(), before);
    // Control: the right request for the right joiner is accepted.
    let ok = leader.member_add(&fx.request(j, "node3")).await.unwrap();
    assert_eq!(ok.code, OUTCOME_ADDED);
    assert_eq!(fx.membership().1.len(), 1);
    fx.stop().await;
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Break {
    Paused,
    Switchover,
    Recovery,
    NoPrimary,
    VoterOffline,
    SyncNotSettled,
}

fn grant() -> String {
    serde_json::to_string(&Recovery {
        candidate: "node1".into(),
        lost: Vec::new(),
        snapshot: RecoverySnapshot {
            sync_leader: "node0".into(),
            voters: vec!["node1".into(), "node2".into()],
            quorum: 1,
            timeline: None,
            timeline_version: None,
        },
        timeline_loss: false,
        named_online: false,
        digest: "ab".repeat(32),
        created_by: "node1".into(),
        pg_ha_version: "0".into(),
        expire_at_ms: None,
    })
    .unwrap()
}

impl Fx {
    /// Put the cluster into (`on`) or out of the condition.
    pub(super) async fn set(&self, case: Break, on: bool) {
        let dcs = &self.leader().dcs;
        match (case, on) {
            (Break::Paused, true) => {
                dcs.set_config_value(r#"{"pause":true}"#).await.unwrap();
            }
            (Break::Paused, false) => {
                dcs.set_config_value("{}").await.unwrap();
            }
            (Break::Switchover, true) => {
                dcs.set_failover_value(r#"{"leader":"node0"}"#)
                    .await
                    .unwrap();
            }
            (Break::Switchover, false) => {
                dcs.set_failover_value("").await.unwrap();
            }
            (Break::Recovery, true) => assert!(dcs.create_recovery(&grant()).await.unwrap()),
            (Break::Recovery, false) => assert!(dcs.delete_recovery().await.unwrap()),
            (Break::NoPrimary, true) => {
                let lock = Leader {
                    name: "node0".into(),
                    version: 0,
                };
                assert!(self.nodes[0].dcs.delete_leader(&lock).await.unwrap());
            }
            (Break::VoterOffline, true) => {
                let r = dcs
                    .propose(Request::Delete {
                        key: format!("{MEMBERS}node2"),
                        prev_value: None,
                        recursive: false,
                    })
                    .await;
                assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
            }
            (Break::NoPrimary | Break::VoterOffline, false) => self.heal(None).await,
            (Break::SyncNotSettled, true) => {
                let sync = json!({
                    "leader": "node0",
                    "sync_standby": "node1,node2",
                    "quorum": 1,
                    "kind": "quorum",
                });
                dcs.set_sync_value(&sync.to_string()).await.unwrap();
                self.heal(Some(false)).await;
            }
            (Break::SyncNotSettled, false) => self.heal(Some(true)).await,
        }
    }
}

/// Each health gate refuses on the real leader path, leaves the membership
/// alone, and the same request succeeds once the condition is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_gates_refuse_on_the_leader_path_and_pass_when_cleared() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("add-gates").await;
    let cases = [
        (Break::Paused, "cluster_paused"),
        (Break::Switchover, "switchover_pending"),
        (Break::Recovery, "recovery_grant_active"),
        (Break::NoPrimary, "no_primary"),
        (Break::VoterOffline, "voter_offline"),
        (Break::SyncNotSettled, "sync_not_settled"),
    ];
    for (case, why) in cases {
        let name = format!("join-{why}");
        let j = fx.joiner(&name).await;
        let req = fx.request(j, &name);
        fx.heal(None).await;
        let before = fx.membership();
        fx.set(case, true).await;
        let e = fx.leader().dcs.member_add(&req).await.unwrap_err();
        assert_eq!(e.code, MemberOpCode::MemberChangeRefused, "{case:?}: {e}");
        assert_eq!(reason(&e), why, "{case:?}");
        assert_eq!(fx.membership(), before, "{case:?}");
        // Through a follower the refusal is the same.
        let via = fx.follower().dcs.member_add(&req).await.unwrap_err();
        assert_eq!(reason(&via), why, "{case:?}");
        fx.set(case, false).await;
        fx.heal(matches!(case, Break::SyncNotSettled).then_some(true))
            .await;
        let ok = fx.leader().dcs.member_add(&req).await;
        assert!(ok.is_ok(), "{case:?} cleared: {ok:?}");
        assert_eq!(fx.membership().1.len(), before.1.len() + 1, "{case:?}");
    }
    fx.stop().await;
}

/// An error that went through a follower is the leader's own, byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwarded_errors_equal_the_leaders_own() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("add-forward-errors").await;
    let j = fx.joiner("node3").await;
    let req = fx.request(j, "node3");
    let clash = AddMemberRequest {
        name: "node1".into(),
        addr: "127.0.0.1:1".into(),
        node_id: fmt_node_id(0x5555_5555_5555_5555),
    };
    fx.set(Break::Paused, true).await;
    for r in [&req, &clash] {
        let own = fx.leader().dcs.member_add(r).await.unwrap_err();
        let forwarded = fx.follower().dcs.member_add(r).await.unwrap_err();
        assert_eq!(
            serde_json::to_string(&own).unwrap(),
            serde_json::to_string(&forwarded).unwrap()
        );
        assert_eq!(reason(&own), "cluster_paused");
    }
    fx.set(Break::Paused, false).await;
    let own = fx.leader().dcs.member_add(&clash).await.unwrap_err();
    let forwarded = fx.follower().dcs.member_add(&clash).await.unwrap_err();
    assert_eq!(
        serde_json::to_string(&own).unwrap(),
        serde_json::to_string(&forwarded).unwrap()
    );
    assert_eq!(reason(&own), "name_in_use");
    fx.stop().await;
}

/// Two different adds at once: each either succeeds or is refused as a change
/// in progress, and the membership never holds a node twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_adds_never_duplicate_a_member() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("add-concurrent").await;
    let a = fx.joiner("node3").await;
    let b = fx.joiner("node4").await;
    let (ra, rb) = (fx.request(a, "node3"), fx.request(b, "node4"));
    let leader = fx.leader().dcs.clone();
    let (x, y) = tokio::join!(leader.member_add(&ra), leader.member_add(&rb));
    let results = [x, y];
    assert!(results.iter().any(|r| r.is_ok()), "{results:?}");
    for r in &results {
        if let Err(e) = r {
            assert_eq!(reason(e), "change_in_progress", "{e}");
        }
    }
    let oks = results.iter().filter(|r| r.is_ok()).count();
    let m = leader.raft().metrics().borrow().clone();
    let ids: Vec<NodeId> = m
        .membership_config
        .membership()
        .nodes()
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(ids.len(), 3 + oks);
    assert_eq!(ids.iter().collect::<BTreeSet<_>>().len(), ids.len());
    // The lock is released: the refused one goes through now.
    for (r, req) in results.iter().zip([&ra, &rb]) {
        if r.is_err() {
            assert!(leader.member_add(req).await.is_ok());
        }
    }
    assert_eq!(fx.membership().1.len(), 2);
    fx.stop().await;
}
