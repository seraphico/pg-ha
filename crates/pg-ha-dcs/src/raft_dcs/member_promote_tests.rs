//! In-process tests of `member promote` and `member cancel` on real Raft
//! nodes: the promote itself, every refusal, a joint configuration left
//! behind (by an aborted call and by a killed leader) that a repeated
//! promote completes or a cancel rolls back, and a joint configuration that
//! survives a restart of every node.
use super::identity_tests::{ONE_AT_A_TIME, leader_of, put};
use super::member_add_tests::start_node;
use super::member_add_tests::{Break, Fx, REMOVED_KEY, eventually, reason, tombstone_value};
use super::*;
use pg_ha_core::membership::{
    NOTICE_EVEN_VOTER_COUNT, OUTCOME_ALREADY_VOTER, OUTCOME_CHANGE_CANCELLED, OUTCOME_PROMOTED,
};
use serde_json::json;
use std::collections::BTreeSet;
use std::time::Duration;

pub(super) fn node_hex(id: NodeId) -> String {
    fmt_node_id(id)
}

/// The voter sets of the effective membership on `dcs`.
pub(super) fn configs(dcs: &RaftDcs) -> Vec<BTreeSet<NodeId>> {
    dcs.membership_state().configs
}

/// Add the next joiner as a learner and wait until the leader has it within
/// the catch-up limit.
pub(super) async fn add_learner(fx: &mut Fx, name: &str) -> (usize, String) {
    let j = fx.joiner(name).await;
    let req = fx.request(j, name);
    fx.leader().dcs.member_add(&req).await.unwrap();
    let id = fx.joiners[j].dcs.identity().node_id;
    // A running node publishes its member record; a voter without one counts
    // as offline for the health gates.
    let record = json!({
        "name": name,
        "conn_url": "",
        "api_url": "",
        "state": "running",
        "role": "replica",
        "tags": {},
    });
    assert!(fx.joiners[j].dcs.touch_member(&record).await.unwrap());
    let leader = fx.leader().dcs.clone();
    eventually("learner caught up", || {
        leader
            .matched_lag(id)
            .is_some_and(|l| l <= crate::membership::CATCH_UP_LAG)
    })
    .await;
    (j, node_hex(id))
}

/// Repeat a promote until it stops being refused for a reason that passes:
/// a leader change window or a change that is still being committed.
pub(super) async fn promote_until_done(dcs: &RaftDcs, id: &str) -> MemberOpOk {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    loop {
        match dcs.member_promote(id).await {
            Ok(ok) => return ok,
            Err(e)
                if matches!(
                    e.code,
                    MemberOpCode::NoRaftLeader | MemberOpCode::RaftUnavailable
                ) || reason(&e) == "change_in_progress" => {}
            Err(e) => panic!("promote failed: {e}"),
        }
        assert!(tokio::time::Instant::now() < deadline, "promote never done");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Leave the group in the joint step of promoting `target`: run the
/// change and drop it as soon as the joint configuration is in the leader's
/// log, before the call writes the second entry, then wait until the joint
/// configuration is committed. False when the call won the race and finished
/// (the caller must not use the state then).
pub(super) async fn make_joint(leader: &Arc<RaftDcs>, target: NodeId) -> bool {
    let raft = leader.raft().clone();
    let call = tokio::spawn(async move {
        raft.change_membership(
            openraft::ChangeMembers::AddVoterIds(BTreeSet::from([target])),
            true,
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
    if waited.is_err() {
        return false;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let state = leader.membership_state();
        if !state.is_joint() {
            return false;
        }
        if state.committed {
            return true;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the joint configuration was never committed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A joint promote of one of the learners in `learners`; the first that
/// lands in a joint state is used. Fails the test when none does, because
/// then nothing was checked.
async fn joint_for(fx: &Fx, learners: &[String]) -> String {
    for hexid in learners {
        let id = crate::bootstrap::parse_node_id(hexid).unwrap();
        if make_joint(&fx.leader().dcs, id).await {
            return hexid.clone();
        }
    }
    panic!("INVALID: no promote could be stopped between its two steps");
}

pub(super) fn is_uniform_with(dcs: &RaftDcs, voters: &BTreeSet<NodeId>) -> bool {
    let state = dcs.membership_state();
    !state.is_joint() && state.committed && &state.voters() == voters
}

/// A learner that is caught up becomes a voting member, through a follower
/// and with the notice for an even count; a repeat changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promote_a_caught_up_learner_then_repeat() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-basic").await;
    let (j, id) = add_learner(&mut fx, "node3").await;
    let old_voters = fx.membership().0;
    let ok = fx.follower().dcs.member_promote(&id).await.unwrap();
    assert_eq!(ok.code, OUTCOME_PROMOTED);
    assert_eq!(ok.role.as_deref(), Some("voter"));
    assert_eq!(ok.node_id.as_deref(), Some(id.as_str()));
    assert_eq!(ok.addr.as_deref(), Some(fx.joiners[j].addr.as_str()));
    assert_eq!(ok.notices, vec![NOTICE_EVEN_VOTER_COUNT.to_string()]);
    assert!(ok.message.contains("4 voting members"), "{}", ok.message);
    assert!(ok.message.contains("majority of 3"), "{}", ok.message);
    // Four voters in a plain configuration; the node stays in the membership.
    let (voters, learners) = fx.membership();
    assert_eq!(voters.len(), 4);
    assert!(voters.is_superset(&old_voters));
    assert!(learners.is_empty());
    let leader = fx.leader().dcs.clone();
    assert!(is_uniform_with(&leader, &voters));
    assert_eq!(leader.membership_state().nodes.len(), 4);
    let view = leader.membership_view().await.unwrap();
    assert!(!view.joint);
    assert_eq!(view.change, None);
    assert_eq!(view.voters.len(), 4);
    assert_eq!(view.notices, vec![NOTICE_EVEN_VOTER_COUNT.to_string()]);
    assert!(view.nodes.iter().all(|n| n.role == "voter"));
    // The node itself now takes part as a voting member.
    let joined = fx.joiners[j].dcs.clone();
    eventually("follower role", || {
        joined.raft_role_name() == Some("follower")
    })
    .await;
    // A repeat is `already_voter` and writes no log entry.
    let last = leader.raft().metrics().borrow().last_log_index;
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        let again = dcs.member_promote(&id).await.unwrap();
        assert_eq!(again.code, OUTCOME_ALREADY_VOTER);
        assert_eq!(again.role.as_deref(), Some("voter"));
    }
    assert_eq!(leader.raft().metrics().borrow().last_log_index, last);
    assert_eq!(fx.membership().0, voters);
    // Writes go through, and a fifth voter makes the count odd again.
    put(fx.leader(), "after-promote").await;
    let (_, id5) = add_learner(&mut fx, "node4").await;
    let ok = fx.leader().dcs.member_promote(&id5).await.unwrap();
    assert_eq!(ok.code, OUTCOME_PROMOTED);
    assert!(ok.notices.is_empty(), "{:?}", ok.notices);
    assert_eq!(fx.membership().0.len(), 5);
    fx.stop().await;
}

/// An id that is not a node, a node that is not in the membership, and a
/// malformed id each get their own error and change nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promote_of_unknown_or_malformed_ids_changes_nothing() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-unknown").await;
    let (_, id) = add_learner(&mut fx, "node3").await;
    let before = fx.membership();
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        let e = dcs
            .member_promote(&node_hex(0x1234_5678_9abc_def0))
            .await
            .unwrap_err();
        assert_eq!(e.code, MemberOpCode::MemberNotFound);
        assert_eq!(reason(&e), "not_a_member");
        for bad in ["", "xyz", "0000000000000000", "12345"] {
            let e = dcs.member_promote(bad).await.unwrap_err();
            assert_eq!(e.code, MemberOpCode::InvalidRequest, "{bad:?}");
        }
    }
    assert_eq!(fx.membership(), before);
    // Control: the real learner is promoted by the same call.
    assert_eq!(
        fx.leader().dcs.member_promote(&id).await.unwrap().code,
        OUTCOME_PROMOTED
    );
    fx.stop().await;
}

/// Each health gate refuses a promote on the real leader path, through the
/// leader and through a follower, and leaves the membership alone; the same
/// promote then succeeds once the conditions are gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_gates_refuse_a_promote_and_pass_when_cleared() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-gates").await;
    let (_, id) = add_learner(&mut fx, "node3").await;
    let cases = [
        (Break::Paused, "cluster_paused"),
        (Break::Switchover, "switchover_pending"),
        (Break::Recovery, "recovery_grant_active"),
        (Break::NoPrimary, "no_primary"),
        (Break::VoterOffline, "voter_offline"),
        (Break::SyncNotSettled, "sync_not_settled"),
    ];
    for (case, why) in cases {
        fx.heal(None).await;
        let before = fx.membership();
        fx.set(case, true).await;
        for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
            let e = dcs.member_promote(&id).await.unwrap_err();
            assert_eq!(e.code, MemberOpCode::MemberChangeRefused, "{case:?}: {e}");
            assert_eq!(reason(&e), why, "{case:?}");
        }
        assert_eq!(fx.membership(), before, "{case:?}");
        fx.set(case, false).await;
    }
    fx.heal(Some(true)).await;
    let ok = fx.leader().dcs.member_promote(&id).await;
    assert!(ok.is_ok(), "all conditions cleared: {ok:?}");
    assert_eq!(fx.membership().0.len(), 4);
    fx.stop().await;
}

/// A learner that is down while writes continue is more than 100 entries
/// behind and is refused with the lag; once it is back and caught up, the
/// same promote works.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_learner_that_is_not_caught_up_is_refused() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-lag").await;
    let (j, id) = add_learner(&mut fx, "node3").await;
    let (dir, addr, configured) = fx.joiners.remove(j).stop().await;
    for i in 0..150 {
        put(fx.leader(), &format!("while-down-{i}")).await;
    }
    fx.heal(None).await;
    let before = fx.membership();
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        let e = dcs.member_promote(&id).await.unwrap_err();
        assert_eq!(e.code, MemberOpCode::MemberChangeRefused, "{e}");
        assert_eq!(reason(&e), "learner_not_caught_up");
        let lag = e.details["lag_entries"].as_u64();
        assert!(lag.is_none_or(|l| l > 100), "{lag:?}");
        assert_eq!(e.details["node_id"], id);
    }
    assert_eq!(fx.membership(), before);
    let view = fx.leader().dcs.membership_view().await.unwrap();
    let node = view.nodes.iter().find(|n| n.node_id == id).unwrap();
    assert_eq!(node.caught_up, Some(false));
    // Control: back up, caught up, promoted.
    fx.joiners
        .insert(j, start_node("node3", &dir, &addr, &configured).await);
    let leader = fx.leader().dcs.clone();
    let target = fx.joiners[j].dcs.identity().node_id;
    eventually("learner caught up again", || {
        leader
            .matched_lag(target)
            .is_some_and(|l| l <= crate::membership::CATCH_UP_LAG)
    })
    .await;
    assert_eq!(
        fx.leader().dcs.member_promote(&id).await.unwrap().code,
        OUTCOME_PROMOTED
    );
    fx.stop().await;
}

/// A promote that stopped after its joint step shows as a joint
/// configuration, refuses other changes, and is completed by repeating the
/// same promote, even where the health gates would refuse a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeating_a_promote_completes_its_joint_configuration() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-joint-complete").await;
    let (_, a) = add_learner(&mut fx, "node3").await;
    let (_, b) = add_learner(&mut fx, "node4").await;
    let old = fx.membership().0;
    let target = joint_for(&fx, &[a.clone(), b.clone()]).await;
    let other = if target == a { b.clone() } else { a.clone() };
    let target_id = crate::bootstrap::parse_node_id(&target).unwrap();
    // The state is visible, on the leader and on a follower.
    let before = configs(&fx.leader().dcs);
    assert_eq!(before.len(), 2);
    assert_eq!(before[0], old);
    assert_eq!(before[1], &old | &BTreeSet::from([target_id]));
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        eventually("joint on every node", || dcs.membership_state().is_joint()).await;
        let view = dcs.membership_view().await.unwrap();
        assert!(view.joint);
        let change = view.change.expect("the joint change is shown");
        assert_eq!(change["op"], "promote");
        assert_eq!(change["node_id"], target);
        assert_eq!(change["phase"], "joint");
    }
    // Another promote, another add: refused, nothing changes.
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        let e = dcs.member_promote(&other).await.unwrap_err();
        assert_eq!(e.code, MemberOpCode::MemberChangeRefused, "{e}");
        assert_eq!(reason(&e), "change_in_progress");
        assert_eq!(e.details["joint_target"], target);
    }
    let extra = fx.joiner("node5").await;
    let req = fx.request(extra, "node5");
    let e = fx.leader().dcs.member_add(&req).await.unwrap_err();
    assert_eq!(reason(&e), "change_in_progress");
    assert_eq!(configs(&fx.leader().dcs), before);
    // A pause refuses a new promote but not the completion of this one.
    fx.set(Break::Paused, true).await;
    let ok = fx.follower().dcs.member_promote(&target).await.unwrap();
    assert_eq!(ok.code, OUTCOME_PROMOTED);
    assert_eq!(ok.notices, vec![NOTICE_EVEN_VOTER_COUNT.to_string()]);
    let voters = &old | &BTreeSet::from([target_id]);
    assert!(is_uniform_with(&fx.leader().dcs, &voters));
    assert_eq!(fx.membership().1.len(), 1, "the other learner stays");
    let e = fx.leader().dcs.member_promote(&other).await.unwrap_err();
    assert_eq!(reason(&e), "cluster_paused");
    fx.set(Break::Paused, false).await;
    assert_eq!(
        fx.leader().dcs.member_promote(&other).await.unwrap().code,
        OUTCOME_PROMOTED
    );
    assert_eq!(fx.membership().0.len(), 5);
    // The completed target repeats as `already_voter`.
    let again = fx.leader().dcs.member_promote(&target).await.unwrap();
    assert_eq!(again.code, OUTCOME_ALREADY_VOTER);
    fx.stop().await;
}

/// `cancel` rolls the joint step back: the old voters again, the node a
/// learner that is still in the membership (so a later promote works).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_rolls_a_joint_promote_back_to_a_learner() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-cancel").await;
    let (_, a) = add_learner(&mut fx, "node3").await;
    let old = fx.membership().0;
    // No change yet: nothing to cancel.
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        let e = dcs.member_cancel().await.unwrap_err();
        assert_eq!(e.code, MemberOpCode::MemberNotFound);
        assert_eq!(reason(&e), "no_change");
    }
    let target = joint_for(&fx, std::slice::from_ref(&a)).await;
    let target_id = crate::bootstrap::parse_node_id(&target).unwrap();
    let ok = fx.follower().dcs.member_cancel().await.unwrap();
    assert_eq!(ok.code, OUTCOME_CHANGE_CANCELLED);
    assert_eq!(ok.role.as_deref(), Some("learner"));
    assert_eq!(ok.node_id.as_deref(), Some(target.as_str()));
    let leader = fx.leader().dcs.clone();
    assert!(is_uniform_with(&leader, &old));
    let state = leader.membership_state();
    assert!(state.nodes.contains(&target_id), "the learner stays");
    assert_eq!(fx.membership().1, BTreeSet::from([target_id]));
    let view = leader.membership_view().await.unwrap();
    assert!(!view.joint);
    assert_eq!(view.change, None);
    let joined = fx
        .joiners
        .iter()
        .find(|n| n.dcs.identity().node_id == target_id)
        .unwrap()
        .dcs
        .clone();
    eventually("learner role again", || {
        joined.raft_role_name() == Some("learner")
    })
    .await;
    // A second cancel finds nothing; the promote can be done again.
    let e = fx.leader().dcs.member_cancel().await.unwrap_err();
    assert_eq!(reason(&e), "no_change");
    fx.heal(None).await;
    let again = fx.leader().dcs.member_promote(&target).await.unwrap();
    assert_eq!(again.code, OUTCOME_PROMOTED);
    assert_eq!(fx.membership().0.len(), 4);
    fx.stop().await;
}

/// With a removed node in the joint configuration the change can only be
/// completed, not rolled back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_is_refused_past_the_point_of_no_return() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-cancel-tombstone").await;
    let (_, a) = add_learner(&mut fx, "node3").await;
    let target = joint_for(&fx, std::slice::from_ref(&a)).await;
    let target_id = crate::bootstrap::parse_node_id(&target).unwrap();
    let joint = configs(&fx.leader().dcs);
    let r = fx
        .leader()
        .dcs
        .propose(Request::Set {
            key: REMOVED_KEY.into(),
            value: tombstone_value(&[target_id]),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
    for dcs in [&fx.leader().dcs, &fx.follower().dcs] {
        let e = dcs.member_cancel().await.unwrap_err();
        assert_eq!(e.code, MemberOpCode::ChangePastPointOfNoReturn, "{e}");
        assert_eq!(e.http_status(), 409);
        assert_eq!(e.details["node_id"], target);
    }
    assert_eq!(configs(&fx.leader().dcs), joint, "nothing rolled back");
    // Forward is still possible.
    let ok = fx.leader().dcs.member_promote(&target).await.unwrap();
    assert_eq!(ok.code, OUTCOME_PROMOTED);
    fx.stop().await;
}

#[derive(Clone, Copy, Debug)]
enum Finish {
    Promote,
    Cancel,
}

/// The Raft leader dies right after the joint step. The two other old
/// voters and the new node still hold the joint entry; after the election
/// the new leader refuses for a moment, then the joint configuration is
/// visible, and the promote completes it or the cancel rolls it back.
async fn leader_killed_in_joint(label: &str, finish: Finish) {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start(label).await;
    let (_, a) = add_learner(&mut fx, "node3").await;
    let old = fx.membership().0;
    let target = joint_for(&fx, std::slice::from_ref(&a)).await;
    let target_id = crate::bootstrap::parse_node_id(&target).unwrap();
    let dead_id = leader_of(&fx.nodes[0]).unwrap();
    let at = fx
        .nodes
        .iter()
        .position(|n| n.dcs.identity().node_id == dead_id)
        .unwrap();
    let dead = fx.nodes.remove(at);
    let _ = dead.stop().await;
    // A survivor that leads after the election.
    let survivor = fx.nodes[0].dcs.clone();
    eventually("a new leader", || {
        leader_of(&fx.nodes[0]).is_some_and(|l| l != dead_id)
    })
    .await;
    eventually("the joint configuration on the survivor", || {
        survivor.membership_state().is_joint()
    })
    .await;
    let view = survivor.membership_view().await.unwrap();
    assert!(view.joint);
    assert_eq!(view.change.unwrap()["node_id"], target);
    match finish {
        Finish::Promote => {
            let ok = promote_until_done(&survivor, &target).await;
            assert_eq!(ok.code, OUTCOME_PROMOTED);
            let voters = &old | &BTreeSet::from([target_id]);
            eventually("uniform with four voters", || {
                is_uniform_with(&survivor, &voters)
            })
            .await;
        }
        Finish::Cancel => {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
            let ok = loop {
                match survivor.member_cancel().await {
                    Ok(ok) => break ok,
                    Err(e)
                        if matches!(
                            e.code,
                            MemberOpCode::NoRaftLeader | MemberOpCode::RaftUnavailable
                        ) || reason(&e) == "change_in_progress" => {}
                    Err(e) => panic!("cancel failed: {e}"),
                }
                assert!(tokio::time::Instant::now() < deadline, "cancel never done");
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            assert_eq!(ok.code, OUTCOME_CHANGE_CANCELLED);
            eventually("the old voters again", || is_uniform_with(&survivor, &old)).await;
            assert!(survivor.membership_state().nodes.contains(&target_id));
        }
    }
    // The group takes writes in either case.
    assert_eq!(fx.nodes.len(), 2);
    let writer = fx
        .nodes
        .iter()
        .find(|n| n.dcs.raft().metrics().borrow().state == openraft::ServerState::Leader);
    if let Some(w) = writer {
        put(w, "after-recovery").await;
    }
    fx.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_leader_leaves_a_joint_configuration_that_a_repeated_promote_completes() {
    leader_killed_in_joint("promote-kill-complete", Finish::Promote).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_killed_leader_leaves_a_joint_configuration_that_cancel_rolls_back() {
    leader_killed_in_joint("promote-kill-cancel", Finish::Cancel).await;
}

/// Every node restarts while the configuration is joint: it is still joint
/// afterwards, on every node, and a repeated promote completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joint_configuration_survives_a_restart_of_every_node() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let mut fx = Fx::start("promote-joint-restart").await;
    let (_, a) = add_learner(&mut fx, "node3").await;
    let old = fx.membership().0;
    let target = joint_for(&fx, std::slice::from_ref(&a)).await;
    let target_id = crate::bootstrap::parse_node_id(&target).unwrap();
    let joint = configs(&fx.leader().dcs);
    // Every node must hold the committed joint entry before the stop.
    for n in fx.nodes.iter().chain(fx.joiners.iter()) {
        eventually("joint on every node", || {
            n.dcs.membership_state().is_joint()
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
        eventually("still joint after the restart", || configs(&n.dcs) == joint).await;
    }
    let survivor = fx.nodes[0].dcs.clone();
    let ok = promote_until_done(&survivor, &target).await;
    assert_eq!(ok.code, OUTCOME_PROMOTED);
    let voters = &old | &BTreeSet::from([target_id]);
    eventually("uniform with four voters", || {
        is_uniform_with(&survivor, &voters)
    })
    .await;
    fx.stop().await;
}
