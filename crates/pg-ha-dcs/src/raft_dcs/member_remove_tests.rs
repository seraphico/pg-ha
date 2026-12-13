//! In-process tests of `member remove` on real Raft nodes: removing a
//! learner and a voter, the wait for the synchronous-replication state, every
//! refusal, a node that is offline, repeats, a remove that stops at each
//! step and is repeated, cancel before and after the removed-node record,
//! removing the Raft leader itself, a removed node that tries to forward or
//! to campaign, concurrent writers of the removed-node record, and a restart
//! of every node in the middle of a remove.
use super::identity_tests::{ONE_AT_A_TIME, TestNode, leader_of, put};
use super::member_add_tests::{
    Break, Fx, REMOVED_KEY, eventually, eventually_within, reason, start_node,
};
use super::member_promote_tests::{add_learner, is_uniform_with, node_hex, promote_until_done};
use super::member_remove::DRAIN_WAIT_MS;
use super::*;
use crate::membership::{Marker, MarkerRead, RemoveStep};
use pg_ha_core::membership::{
    NOTICE_REMOVAL_FINISHING, OUTCOME_ADDED, OUTCOME_ALREADY_REMOVED, OUTCOME_CHANGE_CANCELLED,
    OUTCOME_DRAINING, OUTCOME_FINISHING, OUTCOME_MEMBER_REMOVED,
};
use serde_json::json;
use std::collections::BTreeSet;
use std::time::Duration;

const CHANGE_KEY: &str = "/service/identity/membership_change";
const MEMBERS: &str = "/service/identity/members/";

fn id_of(n: &TestNode) -> NodeId {
    n.dcs.identity().node_id
}

/// Everything a refused or repeated remove must leave as it was.
#[derive(Debug, PartialEq)]
struct Snap {
    nodes: BTreeSet<NodeId>,
    voters: BTreeSet<NodeId>,
    marker: Option<String>,
    tombstone: Option<String>,
}
async fn snap(fx: &Fx) -> Snap {
    let d = &fx.leader().dcs;
    let st = d.membership_state();
    Snap {
        nodes: st.nodes.clone(),
        voters: st.voters(),
        marker: d.store().get(CHANGE_KEY).await.map(|e| e.value),
        tombstone: d.store().get(REMOVED_KEY).await.map(|e| e.value),
    }
}
async fn record_exists(dcs: &RaftDcs, name: &str) -> bool {
    dcs.store().get(&format!("{MEMBERS}{name}")).await.is_some()
}
fn tombstoned(fx: &Fx, id: NodeId) -> bool {
    fx.leader().dcs.store().is_tombstoned(id)
}
/// A voter that is neither the lock holder (`node0`) nor the Raft leader.
fn removable(fx: &Fx) -> usize {
    let leader = leader_of(&fx.nodes[0]).expect("a leader");
    (1..fx.nodes.len())
        .find(|i| id_of(&fx.nodes[*i]) != leader)
        .expect("a follower voter")
}
fn name_of(i: usize) -> String {
    format!("node{i}")
}
/// Make a node other than `node0` (the lock holder) the Raft leader.
async fn lead_with_a_node_other_than_the_primary(fx: &Fx) {
    let primary = id_of(&fx.nodes[0]);
    for _ in 0..10 {
        if leader_of(&fx.nodes[0]).is_some_and(|l| l != primary) {
            return;
        }
        let _ = fx.nodes[1].dcs.raft().trigger().elect().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    panic!("INVALID: could not move the Raft leadership off node0");
}
/// Repeat a remove while the group has no leader or answers "not now".
async fn remove_until_done(dcs: &RaftDcs, id: &str, name: &str) -> MemberOpOk {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        match dcs.member_remove(id, name).await {
            Ok(ok) => return ok,
            Err(e)
                if matches!(
                    e.code,
                    MemberOpCode::NoRaftLeader
                        | MemberOpCode::RaftUnavailable
                        | MemberOpCode::NotRaftLeader
                        | MemberOpCode::MembershipJoint
                ) || reason(&e) == "change_in_progress" => {}
            Err(e) => panic!("remove failed: {e}"),
        }
        assert!(tokio::time::Instant::now() < deadline, "remove never done");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}
async fn put_marker_for(dcs: &RaftDcs, id: NodeId, name: &str) {
    let marker = Marker::remove(id, name, "127.0.0.1:1", 1);
    let r = dcs
        .propose(Request::Set {
            key: CHANGE_KEY.into(),
            value: serde_json::to_string(&marker).unwrap(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
}
async fn delete_key(dcs: &RaftDcs, key: &str) {
    let r = dcs
        .propose(Request::Delete {
            key: key.into(),
            prev_value: None,
            recursive: false,
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
}
/// Two voters in the synchronous set, a settled primary, `node0` leading it.
async fn quorum_sync_over(fx: &Fx, voters: &str) {
    let sync = json!({
        "leader": "node0", "sync_standby": voters, "quorum": 1, "kind": "quorum",
    });
    fx.leader()
        .dcs
        .set_sync_value(&sync.to_string())
        .await
        .unwrap();
    fx.heal(Some(true)).await;
}
async fn add_voter(fx: &mut Fx, name: &str) -> (usize, String) {
    let (j, hex) = add_learner(fx, name).await;
    promote_until_done(&fx.leader().dcs, &hex).await;
    fx.heal(None).await;
    (j, hex)
}

/// A learner goes without any voter being healthy; a voter does not, under
/// the same conditions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_a_learner_needs_no_voter_health() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-learner").await;
    let (j, hex3) = add_learner(&mut fx, "node3").await;
    let id3 = id_of(&fx.joiners[j]);
    fx.heal(None).await;
    fx.set(Break::VoterOffline, true).await;
    let before = snap(&fx).await;
    // A voter is refused while another voter is offline.
    let hex1 = node_hex(id_of(&fx.nodes[1]));
    let e = fx
        .leader()
        .dcs
        .member_remove(&hex1, "node1")
        .await
        .unwrap_err();
    assert_eq!(e.code, MemberOpCode::MemberChangeRefused, "{e}");
    assert_eq!(reason(&e), "voter_offline");
    assert_eq!(snap(&fx).await, before);
    // The learner is not.
    let ok = fx
        .follower()
        .dcs
        .member_remove(&hex3, "node3")
        .await
        .unwrap();
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    assert_eq!(ok.role.as_deref(), Some("learner"));
    assert!(!fx.leader().dcs.membership_state().nodes.contains(&id3));
    assert!(tombstoned(&fx, id3));
    assert!(!record_exists(&fx.leader().dcs, "node3").await);
    assert_eq!(snap(&fx).await.marker, None);
    assert_eq!(snap(&fx).await.voters, before.voters);
    fx.stop().await;
}

/// A voter that the synchronous-replication state counts is not removed
/// until the state stops counting it; the wait is a 202 and the overlay
/// shows the node as `nosync` and `nofailover` in memory only. A learner
/// outside the set goes at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_a_voter_in_v_drains_first() {
    let _serial = ONE_AT_A_TIME.lock().await;
    DRAIN_WAIT_MS.store(1500, std::sync::atomic::Ordering::Relaxed);
    let mut fx = Fx::start("remove-drain").await;
    let (_, hex3) = add_learner(&mut fx, "node3").await;
    quorum_sync_over(&fx, "node1,node2").await;
    // Control: a node outside V needs no wait.
    let ok = fx.leader().dcs.member_remove(&hex3, "node3").await.unwrap();
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED, "no 202 for a learner");
    // A voter in V.
    let t = removable(&fx);
    let (tname, tid) = (name_of(t), id_of(&fx.nodes[t]));
    let thex = node_hex(tid);
    let other = name_of(if t == 1 { 2 } else { 1 });
    let ok = fx.leader().dcs.member_remove(&thex, &tname).await.unwrap();
    assert_eq!(ok.code, OUTCOME_DRAINING);
    assert_eq!(ok.change.as_ref().unwrap()["phase"], "draining");
    let leader = fx.leader().dcs.clone();
    assert!(matches!(
        leader.read_marker().await,
        MarkerRead::Present { .. }
    ));
    assert!(leader.membership_state().voters().contains(&tid));
    assert!(!tombstoned(&fx, tid));
    // The overlay: in the view of `get_cluster`, not in the stored record.
    let cluster = leader.get_cluster().await.unwrap();
    let seen = cluster.get_member(&tname).unwrap();
    assert!(seen.is_nosync() && seen.is_nofailover());
    assert!(!cluster.get_member(&other).unwrap().is_nosync());
    let stored: Member = serde_json::from_str(
        &leader
            .store()
            .get(&format!("{MEMBERS}{tname}"))
            .await
            .unwrap()
            .value,
    )
    .unwrap();
    assert!(stored.tags.is_empty(), "{:?}", stored.tags);
    let view = leader.membership_view().await.unwrap();
    let change = view.change.unwrap();
    assert_eq!(change["op"], "remove");
    assert_eq!(change["phase"], "draining");
    assert_eq!(change["node_id"], thex);
    // Another membership change waits.
    let j = fx.joiner("node4").await;
    let e = leader
        .member_add(&fx.request(j, "node4"))
        .await
        .unwrap_err();
    assert_eq!(reason(&e), "change_in_progress");
    // The executor drops the node from V; the repeat finishes.
    quorum_sync_over_one(&fx, &other).await;
    let ok = fx
        .follower()
        .dcs
        .member_remove(&thex, &tname)
        .await
        .unwrap();
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    assert_eq!(ok.role.as_deref(), Some("voter"));
    assert!(ok.message.contains("2 voting members"), "{}", ok.message);
    let after = snap(&fx).await;
    assert!(!after.nodes.contains(&tid));
    assert_eq!(after.voters.len(), 2);
    assert_eq!(after.marker, None);
    assert!(tombstoned(&fx, tid));
    assert!(!record_exists(&leader, &tname).await);
    DRAIN_WAIT_MS.store(0, std::sync::atomic::Ordering::Relaxed);
    fx.stop().await;
}
/// V without the target and `q` lowered: what the executor writes.
async fn quorum_sync_over_one(fx: &Fx, voter: &str) {
    let sync = json!({
        "leader": "node0", "sync_standby": voter, "quorum": 0, "kind": "quorum",
    });
    fx.leader()
        .dcs
        .set_sync_value(&sync.to_string())
        .await
        .unwrap();
    fx.heal(Some(true)).await;
}

/// Each refusal leaves the membership, the marker and the removed-node
/// record alone, through the leader and through a follower; the same request
/// succeeds once the condition is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_refusal_changes_nothing_and_the_same_request_passes_when_cleared() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let fx = Fx::start("remove-gates").await;
    #[derive(Clone, Copy, Debug)]
    enum Case {
        Gate(Break),
        HoldsLock,
        SyncLeader,
        Cascade,
        Degrade,
        OtherMarker,
    }
    let cases = [
        (Case::Gate(Break::Paused), "cluster_paused"),
        (Case::Gate(Break::Switchover), "switchover_pending"),
        (Case::Gate(Break::Recovery), "recovery_grant_active"),
        (Case::Gate(Break::NoPrimary), "no_primary"),
        (Case::Gate(Break::VoterOffline), "voter_offline"),
        (Case::Gate(Break::SyncNotSettled), "sync_not_settled"),
        (Case::HoldsLock, "target_holds_leader_lock"),
        (Case::SyncLeader, "target_is_sync_leader"),
        (Case::Cascade, "cascade_source"),
        (Case::Degrade, "sync_would_degrade"),
        (Case::OtherMarker, "change_in_progress"),
    ];
    let id1 = id_of(&fx.nodes[1]);
    let id2 = id_of(&fx.nodes[2]);
    for (case, why) in cases {
        fx.heal(None).await;
        let (target, name) = match case {
            Case::HoldsLock => (id_of(&fx.nodes[0]), "node0"),
            _ => (id1, "node1"),
        };
        let thex = node_hex(target);
        match case {
            Case::Gate(b) => fx.set(b, true).await,
            Case::HoldsLock => {}
            Case::SyncLeader => {
                let sync = json!({
                    "leader": "node1", "sync_standby": "node2", "quorum": 0, "kind": "priority",
                });
                fx.leader()
                    .dcs
                    .set_sync_value(&sync.to_string())
                    .await
                    .unwrap();
            }
            Case::Cascade => {
                let record = json!({
                    "name": "node2", "conn_url": "", "api_url": "", "state": "running",
                    "role": "replica", "tags": {"replicatefrom": "node1"},
                });
                assert!(fx.nodes[2].dcs.touch_member(&record).await.unwrap());
            }
            Case::Degrade => {
                let cfg = r#"{"synchronous_mode":"quorum","synchronous_node_count":2}"#;
                fx.leader().dcs.set_config_value(cfg).await.unwrap();
            }
            Case::OtherMarker => put_marker_for(&fx.leader().dcs, id2, "node2").await,
        }
        let before = snap(&fx).await;
        for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
            let e = dcs.member_remove(&thex, name).await.unwrap_err();
            assert_eq!(e.code, MemberOpCode::MemberChangeRefused, "{case:?}: {e}");
            assert_eq!(reason(&e), why, "{case:?}");
        }
        assert_eq!(snap(&fx).await, before, "{case:?} changed something");
        match case {
            Case::Gate(b) => {
                fx.set(b, false).await;
                if matches!(b, Break::SyncNotSettled) {
                    delete_key(&fx.leader().dcs, "/service/identity/sync").await;
                }
            }
            Case::HoldsLock | Case::Cascade => {}
            Case::SyncLeader => {
                delete_key(&fx.leader().dcs, "/service/identity/sync").await;
            }
            Case::Degrade => {
                fx.leader().dcs.set_config_value("{}").await.unwrap();
            }
            Case::OtherMarker => delete_key(&fx.leader().dcs, CHANGE_KEY).await,
        }
    }
    // Control: with every condition gone the same request goes through.
    fx.heal(Some(true)).await;
    let t = removable(&fx);
    let ok = fx
        .leader()
        .dcs
        .member_remove(&node_hex(id_of(&fx.nodes[t])), &name_of(t))
        .await;
    assert!(ok.is_ok(), "all conditions cleared: {ok:?}");
    assert_eq!(fx.leader().dcs.membership_state().voters().len(), 2);
    fx.stop().await;
}

/// A voter that is far behind blocks the removal of another node; once it is
/// back, the removal goes through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_that_is_behind_blocks_a_remove_until_it_catches_up() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-lag").await;
    let victim = removable(&fx);
    let target = if victim == 1 { 2 } else { 1 };
    let vhex = node_hex(id_of(&fx.nodes[victim]));
    let thex = node_hex(id_of(&fx.nodes[target]));
    // Fresh records for everyone, then the victim stops.
    fx.heal(None).await;
    let mut saved = Vec::new();
    for i in 0..3 {
        let key = format!("{MEMBERS}{}", name_of(i));
        let value = fx.leader().dcs.store().get(&key).await.unwrap().value;
        saved.push((key, value));
    }
    let (dir, addr, configured) = fx.nodes.remove(victim).stop().await;
    for i in 0..150 {
        put(fx.leader(), &format!("while-down-{i}")).await;
    }
    // No member record may have expired by now (a slow run takes longer than
    // the records' TTL): the stopped voter is behind, not offline.
    for (key, value) in saved {
        let r = fx
            .leader()
            .dcs
            .propose(Request::Set {
                key,
                value,
                ttl: Some(300),
                prev_exist: None,
                prev_value: None,
                prev_version: None,
                now: current_millis(),
            })
            .await;
        assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    }
    let before = snap(&fx).await;
    let e = fx
        .leader()
        .dcs
        .member_remove(&thex, &name_of(target))
        .await
        .unwrap_err();
    assert_eq!(e.code, MemberOpCode::MemberChangeRefused, "{e}");
    // The record of the stopped voter has not expired yet.
    assert_eq!(reason(&e), "voter_not_caught_up");
    assert_eq!(e.details["node_id"], vhex);
    assert_eq!(snap(&fx).await, before);
    // Control: back up and caught up.
    fx.nodes.insert(
        victim,
        start_node(&name_of(victim), &dir, &addr, &configured).await,
    );
    let leader = fx.leader().dcs.clone();
    let victim_id = id_of(&fx.nodes[victim]);
    eventually("the voter caught up", || {
        leader
            .matched_lag(victim_id)
            .is_some_and(|l| l <= crate::membership::CATCH_UP_LAG)
    })
    .await;
    // The restart may have moved the Raft leadership to the target, which
    // would make this the removal of the leader itself: move it away.
    let target_id = id_of(&fx.nodes[target]);
    for _ in 0..10 {
        if leader_of(&fx.nodes[0]).is_some_and(|l| l != target_id) {
            break;
        }
        let _ = fx.nodes[victim].dcs.raft().trigger().elect().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert!(
        leader_of(&fx.nodes[0]).is_some_and(|l| l != target_id),
        "INVALID: could not move the Raft leadership off the target"
    );
    fx.heal(None).await;
    let ok = remove_until_done(&fx.leader().dcs, &thex, &name_of(target)).await;
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    fx.stop().await;
}

/// An offline voter may be removed while every other voter is online; not
/// when another voter is offline too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_voter_can_be_removed_when_the_others_are_healthy() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-offline").await;
    let victim = removable(&fx);
    let other = if victim == 1 { 2 } else { 1 };
    let (vname, vid) = (name_of(victim), id_of(&fx.nodes[victim]));
    let vhex = node_hex(vid);
    let dead = fx.nodes.remove(victim);
    let _ = dead.stop().await;
    delete_key(&fx.leader().dcs, &format!("{MEMBERS}{vname}")).await;
    // Another voter offline too: refused.
    let oname = name_of(other);
    let key = format!("{MEMBERS}{oname}");
    let saved = fx.leader().dcs.store().get(&key).await.unwrap().value;
    delete_key(&fx.leader().dcs, &key).await;
    let before = snap(&fx).await;
    let e = fx
        .leader()
        .dcs
        .member_remove(&vhex, &vname)
        .await
        .unwrap_err();
    assert_eq!(reason(&e), "voter_offline", "{e}");
    assert_eq!(snap(&fx).await, before);
    // The other voter is back: the offline one goes.
    let r = fx
        .leader()
        .dcs
        .propose(Request::Set {
            key,
            value: saved,
            ttl: Some(30),
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    fx.heal(None).await;
    let ok = remove_until_done(&fx.leader().dcs, &vhex, &vname).await;
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    assert!(!fx.leader().dcs.membership_state().nodes.contains(&vid));
    assert_eq!(fx.leader().dcs.membership_state().voters().len(), 2);
    assert!(tombstoned(&fx, vid));
    fx.stop().await;
}

/// A repeat answers `already_removed` and writes nothing; a wrong name, an
/// unknown id and malformed input are refused without a change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_is_already_removed_and_bad_input_is_refused() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-repeat").await;
    let (_, hex3) = add_learner(&mut fx, "node3").await;
    fx.heal(None).await;
    // A wrong name for a node that has a record.
    let thex = node_hex(id_of(&fx.nodes[1]));
    let before = snap(&fx).await;
    let e = fx
        .leader()
        .dcs
        .member_remove(&thex, "wrong")
        .await
        .unwrap_err();
    assert_eq!(e.code, MemberOpCode::MemberConflict);
    assert_eq!(reason(&e), "name");
    // An unknown id, a malformed id, a missing name.
    let e = fx
        .leader()
        .dcs
        .member_remove(&node_hex(0x1234_5678_9abc_def0), "ghost")
        .await
        .unwrap_err();
    assert_eq!(e.code, MemberOpCode::MemberNotFound);
    assert_eq!(reason(&e), "not_a_member");
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        let e = dcs.member_remove("xyz", "node1").await.unwrap_err();
        assert_eq!(
            (e.code, e.details["field"].clone()),
            (MemberOpCode::InvalidRequest, json!("node_id"))
        );
        for bad in ["", "a\nb"] {
            let e = dcs.member_remove(&thex, bad).await.unwrap_err();
            assert_eq!(
                (e.code, e.details["field"].clone()),
                (MemberOpCode::InvalidRequest, json!("name")),
                "{bad:?}"
            );
        }
    }
    assert_eq!(snap(&fx).await, before);
    // Control: the real request.
    let ok = fx.leader().dcs.member_remove(&hex3, "node3").await.unwrap();
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    let last = fx.leader().dcs.raft().metrics().borrow().last_log_index;
    for dcs in [&fx.leader().dcs, &fx.follower().dcs, &fx.leader().dcs] {
        let again = dcs.member_remove(&hex3, "node3").await.unwrap();
        assert_eq!(again.code, OUTCOME_ALREADY_REMOVED);
    }
    assert_eq!(
        fx.leader().dcs.raft().metrics().borrow().last_log_index,
        last,
        "a repeat writes no log entry"
    );
    fx.stop().await;
}

/// A remove that stops before each step, as if the process had died there,
/// is finished by repeating it, here through a follower.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remove_that_stopped_at_any_step_is_finished_by_repeating_it() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-resume").await;
    // (marker, record has the id, still a member, member record) at the stop.
    let steps = [
        (RemoveStep::CreateMarker, (false, false, true, true)),
        (RemoveStep::Drain, (true, false, true, true)),
        (RemoveStep::Recheck, (true, false, true, true)),
        (RemoveStep::Tombstone, (true, false, true, true)),
        (RemoveStep::ChangeMembership, (true, true, true, true)),
        (RemoveStep::DeleteRecord, (true, true, false, true)),
        (RemoveStep::DeleteMarker, (true, true, false, false)),
    ];
    for (k, (step, expected)) in steps.into_iter().enumerate() {
        let name = format!("rs{k}");
        let (j, hex) = add_learner(&mut fx, &name).await;
        let id = id_of(&fx.joiners[j]);
        fx.heal(None).await;
        let leader = fx.leader().dcs.clone();
        let e = leader
            .member_remove_inner(&hex, &name, Some(step))
            .await
            .unwrap_err();
        assert!(e.message.contains("halted"), "INVALID: {e}");
        let marker = matches!(leader.read_marker().await, MarkerRead::Present { .. });
        let tomb = leader.store().is_tombstoned(id);
        let member = leader.membership_state().nodes.contains(&id);
        let record = record_exists(&leader, &name).await;
        assert_eq!(
            (marker, tomb, member, record),
            expected,
            "INVALID: not stopped before {step:?}"
        );
        // The record has the id before the membership changes, and from
        // then on no cancel is possible.
        if matches!(
            step,
            RemoveStep::ChangeMembership | RemoveStep::DeleteRecord | RemoveStep::DeleteMarker
        ) {
            let e = leader.member_cancel().await.unwrap_err();
            assert_eq!(
                e.code,
                MemberOpCode::ChangePastPointOfNoReturn,
                "{step:?}: {e}"
            );
            assert_eq!(e.http_status(), 409);
        }
        let ok = fx.follower().dcs.member_remove(&hex, &name).await.unwrap();
        let wanted = if matches!(step, RemoveStep::DeleteRecord | RemoveStep::DeleteMarker) {
            OUTCOME_ALREADY_REMOVED
        } else {
            OUTCOME_MEMBER_REMOVED
        };
        assert_eq!(ok.code, wanted, "{step:?}");
        assert!(!leader.membership_state().nodes.contains(&id), "{step:?}");
        assert!(leader.store().is_tombstoned(id), "{step:?}");
        assert!(!record_exists(&leader, &name).await, "{step:?}");
        assert_eq!(snap(&fx).await.marker, None, "{step:?}");
        let again = leader.member_remove(&hex, &name).await.unwrap();
        assert_eq!(again.code, OUTCOME_ALREADY_REMOVED, "{step:?}");
    }
    fx.stop().await;
}

/// Stop a remove of a voter in its joint step: the joint configuration of
/// the same target is completed; another target and a cancel are refused.
async fn make_removal_joint(leader: &Arc<RaftDcs>, target: NodeId) {
    let raft = leader.raft().clone();
    let call = tokio::spawn(async move {
        raft.change_membership(
            openraft::ChangeMembers::RemoveVoters(BTreeSet::from([target])),
            false,
        )
        .await
    });
    let waited = leader
        .raft()
        .wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.membership_config.membership().get_joint_config().len() > 1,
            "a joint configuration",
        )
        .await;
    call.abort();
    let _ = call.await;
    assert!(
        waited.is_ok(),
        "INVALID: the removal never reached its joint step"
    );
    eventually("the joint step is committed", || {
        let s = leader.membership_state();
        s.is_joint() && s.committed
    })
    .await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_joint_step_of_a_remove_is_completed_by_the_same_target_only() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-joint").await;
    let (_, hex3) = add_learner(&mut fx, "node3").await;
    let t = removable(&fx);
    let (tname, tid) = (name_of(t), id_of(&fx.nodes[t]));
    let thex = node_hex(tid);
    let w = if t == 1 { 2 } else { 1 };
    let leader = fx.leader().dcs.clone();
    // What a remove has done when it stops here: marker and record first.
    put_marker_for(&leader, tid, &tname).await;
    leader.write_tombstone(tid).await.unwrap();
    make_removal_joint(&leader, tid).await;
    assert_eq!(leader.membership_state().remove_target(), Some(tid));
    let view = leader.membership_view().await.unwrap();
    assert_eq!(view.change.as_ref().unwrap()["op"], "remove");
    assert_eq!(view.change.as_ref().unwrap()["phase"], "joint");
    // Cancel is past the point; another remove and a promote are refused.
    let e = leader.member_cancel().await.unwrap_err();
    assert_eq!(e.code, MemberOpCode::ChangePastPointOfNoReturn);
    let before = leader.membership_state();
    let e = leader
        .member_remove(&node_hex(id_of(&fx.nodes[w])), &name_of(w))
        .await
        .unwrap_err();
    assert_eq!(reason(&e), "change_in_progress", "{e}");
    let e = leader.member_promote(&hex3).await.unwrap_err();
    assert_eq!(reason(&e), "change_in_progress", "{e}");
    assert_eq!(leader.membership_state(), before);
    // The same target finishes it.
    let ok = leader.member_remove(&thex, &tname).await.unwrap();
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    let voters = leader.membership_state().voters();
    assert!(!voters.contains(&tid) && voters.len() == 2);
    assert!(is_uniform_with(&leader, &voters));
    assert_eq!(snap(&fx).await.marker, None);
    assert!(!record_exists(&leader, &tname).await);
    fx.stop().await;
}

/// Cancel before the removed-node record deletes the marker and the overlay
/// goes with it; after the record it is refused; an unreadable marker blocks
/// every change until it is cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_works_before_the_removed_node_record_and_not_after() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-cancel").await;
    let (a, hexa) = add_learner(&mut fx, "node3").await;
    let (_b, hexb) = add_learner(&mut fx, "node4").await;
    let (c, hexc) = add_learner(&mut fx, "node5").await;
    fx.heal(None).await;
    let leader = fx.leader().dcs.clone();
    let ida = id_of(&fx.joiners[a]);
    // Before the record: the marker goes, the node stays.
    leader
        .member_remove_inner(&hexa, "node3", Some(RemoveStep::Tombstone))
        .await
        .unwrap_err();
    assert!(
        leader
            .get_cluster()
            .await
            .unwrap()
            .get_member("node3")
            .unwrap()
            .is_nosync()
    );
    let ok = fx.follower().dcs.member_cancel().await.unwrap();
    assert_eq!(ok.code, OUTCOME_CHANGE_CANCELLED);
    assert!(ok.message.contains("still a member"), "{}", ok.message);
    assert_eq!(snap(&fx).await.marker, None);
    assert!(leader.membership_state().nodes.contains(&ida));
    assert!(!tombstoned(&fx, ida));
    assert!(
        !leader
            .get_cluster()
            .await
            .unwrap()
            .get_member("node3")
            .unwrap()
            .is_nosync(),
        "the overlay is gone with the marker"
    );
    let e = leader.member_cancel().await.unwrap_err();
    assert_eq!(reason(&e), "no_change");
    let ok = leader.member_remove(&hexa, "node3").await.unwrap();
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    // After the record: refused, and the remove still finishes.
    leader
        .member_remove_inner(&hexb, "node4", Some(RemoveStep::ChangeMembership))
        .await
        .unwrap_err();
    let e = fx.follower().dcs.member_cancel().await.unwrap_err();
    assert_eq!(e.code, MemberOpCode::ChangePastPointOfNoReturn, "{e}");
    assert!(e.message.contains("member remove"), "{e}");
    assert!(snap(&fx).await.marker.is_some());
    assert_eq!(
        leader.member_remove(&hexb, "node4").await.unwrap().code,
        OUTCOME_MEMBER_REMOVED
    );
    // An unreadable marker.
    let r = leader
        .propose(Request::Set {
            key: CHANGE_KEY.into(),
            value: "not a marker".into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    let idc = id_of(&fx.joiners[c]);
    let _ = idc;
    let e = leader.member_remove(&hexc, "node5").await.unwrap_err();
    assert_eq!(reason(&e), "change_in_progress", "{e}");
    let j = fx.joiner("node6").await;
    let e = leader
        .member_add(&fx.request(j, "node6"))
        .await
        .unwrap_err();
    assert_eq!(reason(&e), "change_in_progress", "{e}");
    let cluster = leader.get_cluster().await.unwrap();
    assert!(
        cluster.members.iter().all(|m| !m.is_nosync()),
        "an unreadable marker drains nobody"
    );
    let view = leader.membership_view().await.unwrap();
    assert_eq!(view.change.unwrap()["phase"], "unreadable");
    let ok = leader.member_cancel().await.unwrap();
    assert_eq!(ok.code, OUTCOME_CHANGE_CANCELLED);
    assert_eq!(snap(&fx).await.marker, None);
    assert_eq!(
        leader.member_remove(&hexc, "node5").await.unwrap().code,
        OUTCOME_MEMBER_REMOVED
    );
    fx.stop().await;
}

/// The Raft leader removes itself: the call answers, the next leader
/// finishes the bookkeeping, and the write gap is measured.
async fn remove_the_raft_leader(
    label: &str,
    extra_voter: bool,
    finish_by_add: bool,
    finish_by_other_remove: bool,
) {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start(label).await;
    if extra_voter {
        add_voter(&mut fx, "node3").await;
    }
    lead_with_a_node_other_than_the_primary(&fx).await;
    fx.heal(None).await;
    let leader_id = leader_of(&fx.nodes[0]).unwrap();
    let all: Vec<&TestNode> = fx.nodes.iter().chain(fx.joiners.iter()).collect();
    let lnode = all.iter().find(|n| id_of(n) == leader_id).copied().unwrap();
    let lname = lnode.dcs.node_name.clone();
    let lhex = node_hex(leader_id);
    let survivors = fx.nodes[0].dcs.clone();
    // A writer through a node that stays, counting the longest pause.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gap = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let writer = {
        let (dcs, stop, gap) = (survivors.clone(), stop.clone(), gap.clone());
        tokio::spawn(async move {
            let mut last = std::time::Instant::now();
            let mut i = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let r = dcs
                    .propose(Request::Set {
                        key: "/service/identity/probe".into(),
                        value: format!("w{i}"),
                        ttl: None,
                        prev_exist: None,
                        prev_value: None,
                        prev_version: None,
                        now: current_millis(),
                    })
                    .await;
                if matches!(r, Ok(Response::Ok { .. })) {
                    let ms = last.elapsed().as_millis() as u64;
                    gap.fetch_max(ms, std::sync::atomic::Ordering::Relaxed);
                    last = std::time::Instant::now();
                    i += 1;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    let started = std::time::Instant::now();
    let ok = lnode.dcs.member_remove(&lhex, &lname).await.unwrap();
    let answered_in = started.elapsed();
    // Not finished: the record is the next leader's to write.
    assert_eq!(ok.code, OUTCOME_FINISHING);
    assert!(ok.notices.contains(&NOTICE_REMOVAL_FINISHING.to_string()));
    assert_eq!(ok.change.as_ref().unwrap()["phase"], "finishing");
    eventually("a new leader without the old one", || {
        leader_of(&fx.nodes[0]).is_some_and(|l| l != leader_id)
    })
    .await;
    // The record, the member record and the marker are still to be done.
    let new_leader = fx
        .nodes
        .iter()
        .chain(fx.joiners.iter())
        .find(|n| Some(id_of(n)) == leader_of(&fx.nodes[0]))
        .unwrap()
        .dcs
        .clone();
    assert!(!new_leader.membership_state().nodes.contains(&leader_id));
    assert!(!new_leader.store().is_tombstoned(leader_id));
    assert!(matches!(
        new_leader.read_marker().await,
        MarkerRead::Present { .. }
    ));
    let view = new_leader.membership_view().await.unwrap();
    assert_eq!(view.change.unwrap()["phase"], "finishing");
    // The removed leader itself answers node_removed, not a wait for a
    // leader it will never see.
    let e = lnode.dcs.member_remove(&lhex, &lname).await.unwrap_err();
    assert_eq!(e.code, MemberOpCode::NodeRemoved, "{e}");
    // It knows: its own membership no longer lists it.
    assert!(DcsAdapter::raft_removed(lnode.dcs.as_ref()));
    assert_eq!(lnode.dcs.raft_role_name(), None);
    // The next leader finishes it.
    if finish_by_other_remove {
        // A remove of another node finishes the leader's removal first.
        let other = fx.joiners[0].dcs.node_name.clone();
        let ohex = node_hex(id_of(&fx.joiners[0]));
        let ok = remove_until_done(&survivors, &ohex, &other).await;
        assert!(
            ok.code == OUTCOME_MEMBER_REMOVED || ok.code == OUTCOME_FINISHING,
            "{}",
            ok.code
        );
        assert!(new_leader.store().is_tombstoned(leader_id));
        assert!(!record_exists(&new_leader, &lname).await);
        assert!(!new_leader.membership_state().voters().contains(&leader_id));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let _ = writer.await;
        fx.stop().await;
        return;
    }
    if finish_by_add {
        let j = fx.joiner("node9").await;
        let ok = survivors.member_add(&fx.request(j, "node9")).await;
        let ok = match ok {
            Ok(ok) => ok,
            Err(e) => panic!("add after a removed leader: {e}"),
        };
        assert_eq!(ok.code, OUTCOME_ADDED);
    } else {
        let ok = remove_until_done(&survivors, &lhex, &lname).await;
        assert_eq!(ok.code, OUTCOME_ALREADY_REMOVED);
    }
    assert!(new_leader.store().is_tombstoned(leader_id));
    assert!(matches!(new_leader.read_marker().await, MarkerRead::Absent));
    assert!(!record_exists(&new_leader, &lname).await);
    // The group takes writes, and the old leader is out of the voters.
    let r = new_leader
        .propose(Request::Set {
            key: "/service/identity/probe".into(),
            value: "after-the-leader-left".into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    let voters = new_leader.membership_state().voters();
    assert!(!voters.contains(&leader_id));
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = writer.await;
    let gap_ms = gap.load(std::sync::atomic::Ordering::Relaxed);
    println!(
        "RESULT {label}: call answered in {} ms, longest pause between acknowledged writes {gap_ms} ms",
        answered_in.as_millis()
    );
    // The bound that matters is the lock TTL of these nodes (30 s): beyond it
    // a primary would demote. One write can wait up to `retry_timeout` (10 s)
    // for the new leader, so the gap may pass 10 s on a loaded machine; the
    // container measurement is the number that is reported.
    assert!(gap_ms < 30_000, "write gap {gap_ms} ms");
    fx.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_raft_leader_can_remove_itself_three_to_two() {
    remove_the_raft_leader("remove-leader-3", false, false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_raft_leader_can_remove_itself_four_to_three_and_the_next_add_finishes_it() {
    remove_the_raft_leader("remove-leader-4", true, true, false).await;
}
/// A remove of another node finishes the earlier leader's removal first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remove_of_another_node_finishes_the_removal_of_the_old_leader() {
    remove_the_raft_leader("remove-leader-other", true, false, true).await;
}
/// Leadership lost during the drain: the removed-node record is not written
/// by the node that no longer leads, and the marker stays. The local call is
/// used because `member_remove` would pass the refusal on to the new leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leadership_loss_during_the_drain_writes_no_removed_node_record() {
    let _serial = ONE_AT_A_TIME.lock().await;
    DRAIN_WAIT_MS.store(45_000, std::sync::atomic::Ordering::Relaxed);
    let mut fx = Fx::start("remove-drain-lost").await;
    // A learner as the target: its gates do not ask for voter progress,
    // which a node that no longer leads cannot see, so the recheck passes
    // and only the leadership check stands before the record.
    let (_, thex) = add_learner(&mut fx, "node3").await;
    let tid = id_of(&fx.joiners[0]);
    quorum_sync_over(&fx, "node1,node3").await;
    let old = fx.leader().dcs.clone();
    let old_id = old.identity().node_id;
    let call = {
        let (old, thex) = (old.clone(), thex.clone());
        tokio::spawn(async move { old.member_remove_local(&thex, "node3").await })
    };
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        !call.is_finished(),
        "INVALID: the call did not wait to drain"
    );
    // Another node takes over while the call waits. One triggered election
    // can lose (the other voter still sees the old leader's lease and refuses
    // the vote), and the old leader keeps its heartbeats going, so repeat it.
    let next = fx.follower().dcs.clone();
    for _ in 0..15 {
        if leader_of(&fx.nodes[0]).is_some_and(|l| l != old_id) {
            break;
        }
        let _ = next.raft().trigger().elect().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert!(
        leader_of(&fx.nodes[0]).is_some_and(|l| l != old_id),
        "INVALID: could not move the Raft leadership off the old leader"
    );
    // The executor drops the target from V, so the wait ends.
    quorum_sync_over_one(&fx, "node1").await;
    let e = call.await.unwrap().unwrap_err();
    assert_eq!(e.code, MemberOpCode::NotRaftLeader, "{e}");
    assert!(
        !tombstoned(&fx, tid),
        "INVALID: record written after the loss"
    );
    assert!(matches!(
        fx.leader().dcs.read_marker().await,
        MarkerRead::Present { .. }
    ));
    assert!(fx.leader().dcs.membership_state().nodes.contains(&tid));
    // The repeat continues on the new leader.
    let ok = remove_until_done(&fx.leader().dcs, &thex, "node3").await;
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    assert!(tombstoned(&fx, tid));
    DRAIN_WAIT_MS.store(0, std::sync::atomic::Ordering::Relaxed);
    fx.stop().await;
}

/// A removed node that tries to forward a membership operation gets
/// `node_removed` and knows it was removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_node_cannot_forward_and_learns_why() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-forward").await;
    let (j, hex3) = add_learner(&mut fx, "node3").await;
    fx.heal(None).await;
    let removed = fx.joiners[j].dcs.clone();
    // Control: before the removal the same call is forwarded and answered.
    let e = removed
        .member_remove(&node_hex(0x1234_5678_9abc_def0), "ghost")
        .await
        .unwrap_err();
    assert_eq!(e.code, MemberOpCode::MemberNotFound, "{e}");
    assert!(!removed.store().raft_removed());
    fx.leader().dcs.member_remove(&hex3, "node3").await.unwrap();
    for e in [
        removed.member_remove(&hex3, "node3").await.unwrap_err(),
        removed.member_promote(&hex3).await.unwrap_err(),
        removed.member_cancel().await.unwrap_err(),
    ] {
        assert_eq!(e.code, MemberOpCode::NodeRemoved, "{e}");
        assert_eq!(e.http_status(), 409);
        assert!(e.message.contains("another node"), "{}", e.message);
    }
    assert!(removed.store().raft_removed());
    fx.stop().await;
}

/// A removed voter that still campaigns (before it learns it was removed)
/// is refused before openraft sees the request, so the term of the others
/// stays. The rule that stops a removed node from campaigning is turned off
/// here so that it keeps trying.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_voter_does_not_raise_the_term_of_the_others() {
    let _serial = ONE_AT_A_TIME.lock().await;
    super::campaign::GATE_OFF.store(true, std::sync::atomic::Ordering::Relaxed);
    let fx = Fx::start("remove-term").await;
    let t = removable(&fx);
    let tid = id_of(&fx.nodes[t]);
    let ok = fx
        .leader()
        .dcs
        .member_remove(&node_hex(tid), &name_of(t))
        .await
        .unwrap();
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    let term = |n: &TestNode| n.dcs.raft().metrics().borrow().current_term;
    let live: Vec<&TestNode> = fx.nodes.iter().filter(|n| id_of(n) != tid).collect();
    let before: Vec<u64> = live.iter().map(|n| term(n)).collect();
    let leader = leader_of(&fx.nodes[0]);
    let removed_term = term(&fx.nodes[t]);
    // Longer than the longest election timeout, several times.
    tokio::time::sleep(Duration::from_secs(9)).await;
    let after: Vec<u64> = live.iter().map(|n| term(n)).collect();
    assert_eq!(before, after, "the removed voter raised the term");
    assert_eq!(leader_of(&fx.nodes[0]), leader);
    // Control: the removed node did try (its own term moved on).
    assert!(
        term(&fx.nodes[t]) > removed_term,
        "INVALID: the removed voter never campaigned"
    );
    put(fx.leader(), "still-writable").await;
    super::campaign::GATE_OFF.store(false, std::sync::atomic::Ordering::Relaxed);
    fx.stop().await;
}

/// Writers of the removed-node record never lose each other's ids; a record
/// that cannot be read is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_of_the_removed_node_record_lose_nothing() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let fx = Fx::start("remove-tombstone-cas").await;
    let leader = fx.leader().dcs.clone();
    let ids: Vec<NodeId> = (1..=4).map(|i| 0x7000 + i).collect();
    let results = futures_join(&leader, &ids).await;
    let record = leader.store().get(REMOVED_KEY).await.unwrap().value;
    let parsed = crate::membership::Tombstone::parse(&record).unwrap();
    let mut wrote = 0;
    for (id, r) in ids.iter().zip(&results) {
        match r {
            Ok(()) => {
                wrote += 1;
                assert!(parsed.contains(*id), "an acknowledged id was lost");
            }
            Err(e) => {
                assert_eq!(e.code, MemberOpCode::RaftUnavailable);
                assert_eq!(reason(e), "write_conflict");
            }
        }
    }
    assert!(wrote >= 1, "{results:?}");
    // Control: a repeat of an id in the record writes nothing.
    let last = leader.raft().metrics().borrow().last_log_index;
    leader.write_tombstone(ids[0]).await.ok();
    if parsed.contains(ids[0]) {
        assert_eq!(leader.raft().metrics().borrow().last_log_index, last);
    }
    // A record that cannot be read is not overwritten.
    let r = leader
        .propose(Request::Set {
            key: REMOVED_KEY.into(),
            value: "damaged".into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    let e = leader.write_tombstone(0x7777).await.unwrap_err();
    assert_eq!(reason(&e), "write_conflict");
    assert_eq!(
        leader.store().get(REMOVED_KEY).await.unwrap().value,
        "damaged"
    );
    fx.stop().await;
}
async fn futures_join(
    dcs: &Arc<RaftDcs>,
    ids: &[NodeId],
) -> Vec<std::result::Result<(), MemberOpError>> {
    let tasks: Vec<_> = ids
        .iter()
        .map(|id| {
            let (dcs, id) = (dcs.clone(), *id);
            tokio::spawn(async move { dcs.write_tombstone(id).await })
        })
        .collect();
    let mut out = Vec::new();
    for t in tasks {
        out.push(t.await.unwrap());
    }
    out
}

/// Every node restarts in the middle of a remove, after the removed-node
/// record and before the membership change: the marker, the record and the
/// membership are all still there, and a repeat finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_of_every_node_keeps_the_marker_the_record_and_the_members() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-restart").await;
    let (j, hex3) = add_learner(&mut fx, "node3").await;
    let id3 = id_of(&fx.joiners[j]);
    fx.heal(None).await;
    let voters = fx.membership().0;
    fx.leader()
        .dcs
        .member_remove_inner(&hex3, "node3", Some(RemoveStep::ChangeMembership))
        .await
        .unwrap_err();
    for n in fx.nodes.iter().chain(fx.joiners.iter()) {
        eventually("record and marker on every node", || {
            n.dcs.store().is_tombstoned(id3)
        })
        .await;
    }
    let mut stopped = Vec::new();
    for (i, n) in fx.nodes.drain(..).enumerate() {
        stopped.push((format!("node{i}"), n.stop().await, true));
    }
    for n in fx.joiners.drain(..) {
        stopped.push(("node3".to_string(), n.stop().await, false));
    }
    for (name, (dir, addr, configured), voter) in stopped {
        let node = start_node(&name, &dir, &addr, &configured).await;
        if voter {
            fx.nodes.push(node);
        } else {
            fx.joiners.push(node);
        }
    }
    eventually("a leader after the restart", || {
        leader_of(&fx.nodes[0]).is_some()
    })
    .await;
    for n in fx.nodes.iter().chain(fx.joiners.iter()) {
        assert!(n.dcs.store().is_tombstoned(id3), "record lost in a restart");
        assert!(
            matches!(n.dcs.read_marker().await, MarkerRead::Present { .. }),
            "marker lost in a restart"
        );
    }
    assert_eq!(fx.membership().0, voters);
    assert!(fx.leader().dcs.membership_state().nodes.contains(&id3));
    fx.heal(None).await;
    let ok = remove_until_done(&fx.nodes[0].dcs, &hex3, "node3").await;
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    assert!(!fx.leader().dcs.membership_state().nodes.contains(&id3));
    assert_eq!(snap(&fx).await.marker, None);
    fx.stop().await;
}

/// The Raft leader dies after the removed-node record and before the
/// membership change; a repeat on another node finishes the removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remove_continues_on_the_next_leader_after_the_leader_died() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("remove-kill-leader").await;
    add_voter(&mut fx, "node3").await;
    lead_with_a_node_other_than_the_primary(&fx).await;
    fx.heal(None).await;
    let leader_id = leader_of(&fx.nodes[0]).unwrap();
    let all_ids: Vec<NodeId> = fx
        .nodes
        .iter()
        .chain(fx.joiners.iter())
        .map(id_of)
        .collect();
    // A target that is neither the leader nor the lock holder.
    let tid = *all_ids
        .iter()
        .find(|id| **id != leader_id && **id != id_of(&fx.nodes[0]))
        .unwrap();
    let tname = fx
        .nodes
        .iter()
        .chain(fx.joiners.iter())
        .find(|n| id_of(n) == tid)
        .unwrap()
        .dcs
        .node_name
        .clone();
    let thex = node_hex(tid);
    fx.leader()
        .dcs
        .member_remove_inner(&thex, &tname, Some(RemoveStep::ChangeMembership))
        .await
        .unwrap_err();
    assert!(tombstoned(&fx, tid));
    let at = fx.nodes.iter().position(|n| id_of(n) == leader_id).unwrap();
    let _ = fx.nodes.remove(at).stop().await;
    eventually_within("a new leader", Duration::from_secs(90), || {
        leader_of(&fx.nodes[0]).is_some_and(|l| l != leader_id)
    })
    .await;
    let ok = remove_until_done(&fx.nodes[0].dcs, &thex, &tname).await;
    assert_eq!(ok.code, OUTCOME_MEMBER_REMOVED);
    let state = fx.nodes[0].dcs.membership_state();
    assert!(!state.nodes.contains(&tid));
    eventually("uniform membership", || {
        let s = fx.nodes[0].dcs.membership_state();
        !s.is_joint() && s.committed
    })
    .await;
    // Promoting is not refused by leftovers of the removal.
    assert!(matches!(
        fx.nodes[0].dcs.read_marker().await,
        MarkerRead::Absent
    ));
    fx.stop().await;
}

/// What the removed voter did after the Raft leader died.
struct AfterLeaderDied {
    /// Time to a new leader; `None` when none came within the bound.
    elected_in: Option<Duration>,
    /// The removed voter was seen as a candidate.
    target_campaigned: bool,
    /// Another node was seen voting for the removed voter.
    vote_for_target: bool,
    /// How far the removed voter's term rose.
    target_term_rise: u64,
}
/// 4 voters, the removed-node record has the target and the target knows it,
/// the leader dies before the membership change: the three left need the
/// target's vote. `gate_off` turns the "a removed node does not campaign"
/// rule off.
async fn removed_voter_after_the_leader_died(label: &str, gate_off: bool) -> AfterLeaderDied {
    super::campaign::GATE_OFF.store(gate_off, std::sync::atomic::Ordering::Relaxed);
    let mut fx = Fx::start(label).await;
    add_voter(&mut fx, "node3").await;
    lead_with_a_node_other_than_the_primary(&fx).await;
    fx.heal(None).await;
    let leader_id = leader_of(&fx.nodes[0]).unwrap();
    let all: Vec<&TestNode> = fx.nodes.iter().chain(fx.joiners.iter()).collect();
    let t = *all
        .iter()
        .find(|n| id_of(n) != leader_id && id_of(n) != id_of(&fx.nodes[0]))
        .unwrap();
    let (tid, tname) = (id_of(t), t.dcs.node_name.clone());
    let target = t.dcs.clone();
    fx.leader()
        .dcs
        .member_remove_inner(&node_hex(tid), &tname, Some(RemoveStep::ChangeMembership))
        .await
        .unwrap_err();
    eventually("the target knows it was removed", || {
        target.store().is_tombstoned(tid)
    })
    .await;
    // One check of the rule (every 500 ms) has seen it.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let at = fx.nodes.iter().position(|n| id_of(n) == leader_id).unwrap();
    let _ = fx.nodes.remove(at).stop().await;
    let term_at_kill = target.raft().metrics().borrow().current_term;
    let started = std::time::Instant::now();
    let bound = Duration::from_secs(30);
    let mut seen = AfterLeaderDied {
        elected_in: None,
        target_campaigned: false,
        vote_for_target: false,
        target_term_rise: 0,
    };
    while started.elapsed() < bound {
        for n in fx.nodes.iter().chain(fx.joiners.iter()) {
            let m = n.dcs.raft().metrics().borrow().clone();
            if m.id == tid && m.state == openraft::ServerState::Candidate {
                seen.target_campaigned = true;
            }
            if m.id != tid && m.vote.leader_id().voted_for() == Some(tid) {
                seen.vote_for_target = true;
            }
        }
        if leader_of(&fx.nodes[0]).is_some_and(|l| l != leader_id && l != tid) {
            seen.elected_in = Some(started.elapsed());
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    seen.target_term_rise = target
        .raft()
        .metrics()
        .borrow()
        .current_term
        .saturating_sub(term_at_kill);
    println!(
        "RESULT {label}: elected_in={:?} target_campaigned={} vote_for_target={} target_term_rise={}",
        seen.elected_in, seen.target_campaigned, seen.vote_for_target, seen.target_term_rise
    );
    super::campaign::GATE_OFF.store(false, std::sync::atomic::Ordering::Relaxed);
    fx.stop().await;
    seen
}
/// A removed voter does not campaign, so the others elect a leader with its
/// vote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_voter_does_not_campaign_after_the_leader_died() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let seen = removed_voter_after_the_leader_died("remove-no-campaign", false).await;
    assert!(seen.elected_in.is_some(), "no leader within 30 s");
    assert!(!seen.target_campaigned, "the removed voter campaigned");
    assert!(!seen.vote_for_target, "a node voted for the removed voter");
}
/// Control: without the rule the removed voter campaigns, and one of up to
/// ten runs ends without a leader or with a node voting for it. Run by hand
/// (`--ignored`): how often it happens depends on the election timers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn control_a_removed_voter_campaigns_without_the_rule() {
    let _serial = ONE_AT_A_TIME.lock().await;
    for i in 0..10 {
        let seen =
            removed_voter_after_the_leader_died(&format!("remove-campaign-control-{i}"), true)
                .await;
        if seen.target_campaigned || seen.vote_for_target || seen.elected_in.is_none() {
            return;
        }
    }
    panic!("the removed voter never campaigned in ten runs");
}

/// The overlay finds a record by its node id, and a record without one (an
/// older version) by its name; it never touches the stored record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_drain_overlay_matches_by_id_and_falls_back_to_the_name() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let fx = Fx::start("remove-overlay").await;
    let leader = fx.leader().dcs.clone();
    let legacy = json!({
        "name": "legacy", "conn_url": "", "api_url": "", "state": "running",
        "role": "replica", "tags": {},
    })
    .to_string();
    let r = leader
        .propose(Request::Set {
            key: format!("{MEMBERS}legacy"),
            value: legacy.clone(),
            ttl: Some(300),
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    let by_id = id_of(&fx.nodes[1]);
    for (target, who) in [(by_id, "node1"), (0x5555, "legacy")] {
        put_marker_for(&leader, target, who).await;
        let cluster = leader.get_cluster().await.unwrap();
        for m in &cluster.members {
            let expected = m.name == who;
            assert_eq!(m.is_nosync(), expected, "{who}: {}", m.name);
            assert_eq!(m.is_nofailover(), expected, "{who}: {}", m.name);
        }
        delete_key(&leader, CHANGE_KEY).await;
        let cluster = leader.get_cluster().await.unwrap();
        assert!(cluster.members.iter().all(|m| !m.is_nosync()), "{who}");
    }
    // Neither record was written back.
    assert_eq!(
        leader
            .store()
            .get(&format!("{MEMBERS}legacy"))
            .await
            .unwrap()
            .value,
        legacy
    );
    fx.stop().await;
}
