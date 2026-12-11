//! The remove and cancel plans run against a small world: a membership, the
//! removed-node record, the marker, the node's member record, whether the
//! synchronous-replication state still counts the node, and a Raft leader. A
//! run is the list of atomic effects of the plan; a crash cuts it short, a
//! leader change moves the next run to another node, and the executor drains
//! the node once the marker is there. After every action these hold:
//!
//! 1. the membership change runs only after the removed-node record has the
//!    id, unless the node that is removed is the leader itself;
//! 2. the membership change runs only after the node left the synchronous
//!    voter set (`drained`);
//! 3. with the id in the removed-node record, a cancel never succeeds;
//! 4. an id that is out of the membership and not in the record means a
//!    leader removed itself and the marker still names it;
//! 5. repeating the remove without crashes ends with the node out, the id in
//!    the record, no marker and no member record, and one more repeat only
//!    reports it;
//! 6. nothing that was done is undone: the record keeps its id and the node
//!    does not come back.
//!
//! The mutation tests change the plan (the order of two steps, a missing
//! wait) and require the run to break an invariant.
use super::*;
use proptest::prelude::*;
use proptest::test_runner::{Config, RngAlgorithm, TestCaseError, TestRng, TestRunner};

const LEADER: NodeId = 1;
const FOLLOWER: NodeId = 2;
const LEARNER: NodeId = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mutation {
    None,
    /// The membership change before the removed-node record.
    ChangeBeforeTombstone,
    /// No wait for the synchronous-replication state.
    NoDrain,
}

#[derive(Debug, Clone)]
struct World {
    nodes: BTreeSet<NodeId>,
    configs: Vec<BTreeSet<NodeId>>,
    tombstone: bool,
    marker: Option<NodeId>,
    record: bool,
    drained: bool,
    in_v: bool,
    leader: NodeId,
    target: NodeId,
    self_removed: bool,
    /// The plan of the last run was resumed from a marker (for the report).
    log: Vec<String>,
}

#[derive(Debug, Clone, Copy)]
enum Act {
    /// The leader runs the remove.
    Run,
    /// The leader runs it and dies after this many effects.
    Crash(usize),
    /// Another voter leads.
    Elect(usize),
    /// The executor takes the node out of the synchronous voter set.
    Drains,
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Eff {
    Mark,
    Drain,
    Tombstone,
    Joint,
    Uniform,
    DeleteRecord,
    DeleteMarker,
}

impl World {
    fn new(target: NodeId, in_v: bool) -> World {
        let voters: BTreeSet<NodeId> = BTreeSet::from([1, 2, 3, 4]);
        let is_voter = voters.contains(&target);
        World {
            nodes: BTreeSet::from([1, 2, 3, 4, LEARNER]),
            configs: vec![voters],
            tombstone: false,
            marker: None,
            record: true,
            // A learner and a voter outside V need no wait.
            drained: !(is_voter && in_v),
            in_v: is_voter && in_v,
            leader: LEADER,
            target,
            self_removed: false,
            log: Vec::new(),
        }
    }
    fn state(&self) -> MembershipState {
        MembershipState {
            nodes: self.nodes.clone(),
            configs: self.configs.clone(),
            committed: true,
        }
    }
    fn marker_read(&self) -> MarkerRead {
        match self.marker {
            None => MarkerRead::Absent,
            Some(id) => {
                let marker = Marker::remove(id, "n", "h:1", 1);
                let raw = serde_json::to_string(&marker).unwrap();
                MarkerRead::Present { marker, raw }
            }
        }
    }
    fn voters(&self) -> BTreeSet<NodeId> {
        self.state().voters()
    }
    fn next_leader(&self) -> NodeId {
        let voters = self.voters();
        voters
            .range(self.leader + 1..)
            .next()
            .or_else(|| voters.iter().next())
            .copied()
            .unwrap_or(self.leader)
    }
    fn done(&self) -> bool {
        !self.nodes.contains(&self.target)
            && self.tombstone
            && self.marker.is_none()
            && !self.record
    }
}

fn effects(plan: &RemovePlan, mutation: Mutation) -> Vec<Eff> {
    let mut steps = plan.steps.clone();
    match mutation {
        Mutation::None => {}
        Mutation::ChangeBeforeTombstone => {
            let t = steps.iter().position(|s| *s == RemoveStep::Tombstone);
            let c = steps
                .iter()
                .position(|s| *s == RemoveStep::ChangeMembership);
            if let (Some(t), Some(c)) = (t, c) {
                steps.swap(t, c);
            }
        }
        Mutation::NoDrain => {
            steps.retain(|s| !matches!(s, RemoveStep::Drain | RemoveStep::Recheck))
        }
    }
    let mut out = Vec::new();
    for step in steps {
        match step {
            RemoveStep::Gates | RemoveStep::Recheck => {}
            RemoveStep::CreateMarker => out.push(Eff::Mark),
            RemoveStep::Drain => out.push(Eff::Drain),
            RemoveStep::Tombstone => out.push(Eff::Tombstone),
            RemoveStep::ChangeMembership => match plan.change {
                ChangeKind::RemoveVoter => out.extend([Eff::Joint, Eff::Uniform]),
                ChangeKind::RemoveLearner | ChangeKind::CompleteJoint => out.push(Eff::Uniform),
                ChangeKind::None => {}
            },
            RemoveStep::DeleteRecord => out.push(Eff::DeleteRecord),
            RemoveStep::DeleteMarker => out.push(Eff::DeleteMarker),
        }
    }
    out
}

/// Apply one effect. `Ok(false)` ends the run (the drain is not done).
fn apply(w: &mut World, eff: Eff) -> Result<bool, String> {
    let t = w.target;
    match eff {
        Eff::Mark => w.marker = Some(t),
        Eff::Drain => {
            if !w.drained {
                return Ok(false);
            }
        }
        Eff::Tombstone => w.tombstone = true,
        Eff::Joint | Eff::Uniform => {
            if !w.tombstone && t != w.leader {
                return Err(format!(
                    "I1: the membership change ran before the removed-node record; {:?}",
                    w.log
                ));
            }
            if !w.drained {
                return Err(format!(
                    "I2: the membership change ran while the synchronous state still counts the node; {:?}",
                    w.log
                ));
            }
            if eff == Eff::Joint {
                let old = w.configs[0].clone();
                let mut new = old.clone();
                new.remove(&t);
                w.configs = vec![old, new];
            } else {
                let mut voters = w.voters();
                voters.remove(&t);
                w.configs = vec![voters];
                w.nodes.remove(&t);
                if t == w.leader {
                    w.self_removed = true;
                    w.leader = w.next_leader();
                }
            }
        }
        Eff::DeleteRecord => w.record = false,
        Eff::DeleteMarker => {
            if w.marker == Some(t) {
                w.marker = None;
            }
        }
    }
    Ok(true)
}

/// Run the plan for the world's leader; `limit` cuts the run after that many
/// effects. Returns the kind of plan, or `None` when it was refused.
fn run(w: &mut World, limit: usize, mutation: Mutation) -> Result<Option<RemoveKind>, String> {
    let plan = match plan_remove(
        w.target,
        &w.state(),
        w.tombstone,
        &w.marker_read(),
        w.leader,
    ) {
        Ok(p) => p,
        Err(r) if r.reason == "not_a_member" => {
            return Err(format!(
                "the remove was refused as not_a_member; {:?}",
                w.log
            ));
        }
        Err(_) => return Ok(None),
    };
    w.log.push(format!("{:?}", plan.steps));
    for (n, eff) in effects(&plan, mutation).into_iter().enumerate() {
        if n >= limit {
            break;
        }
        if !apply(w, eff)? {
            break;
        }
    }
    Ok(Some(plan.kind))
}

fn cancel(w: &mut World) -> Result<(), String> {
    let decision = plan_cancel(&w.state(), &w.marker_read(), &|id| {
        w.tombstone && id == w.target
    });
    match decision {
        Ok(CancelPlan::ClearMarker { .. }) => {
            if w.tombstone {
                return Err(format!(
                    "I3: a cancel succeeded with the id in the removed-node record; {:?}",
                    w.log
                ));
            }
            w.marker = None;
            // The executor counts the node again.
            w.drained = !w.in_v;
            Ok(())
        }
        Ok(CancelPlan::RollBackJoint { .. }) => Err(format!(
            "a remove's joint step was rolled back; {:?}",
            w.log
        )),
        Err(_) => Ok(()),
    }
}

fn invariants(w: &World, before: &World) -> Result<(), String> {
    if !w.nodes.contains(&w.target)
        && !w.tombstone
        && !(w.self_removed && w.marker == Some(w.target))
    {
        return Err(format!(
            "I4: out of the membership, not in the record, and no leader-removal marker; {:?}",
            w.log
        ));
    }
    if before.tombstone && !w.tombstone {
        return Err("I6: the removed-node record lost its id".into());
    }
    if !before.nodes.contains(&w.target) && w.nodes.contains(&w.target) {
        return Err("I6: the removed node came back".into());
    }
    Ok(())
}

fn step(w: &mut World, act: Act, mutation: Mutation) -> Result<(), String> {
    let before = w.clone();
    match act {
        Act::Run => {
            run(w, usize::MAX, mutation)?;
        }
        Act::Crash(k) => {
            run(w, k, mutation)?;
            w.leader = w.next_leader();
        }
        Act::Elect(i) => {
            let voters: Vec<NodeId> = w.voters().into_iter().collect();
            w.leader = voters[i % voters.len()];
        }
        Act::Drains => {
            if w.marker.is_some() {
                w.drained = true;
            }
        }
        Act::Cancel => cancel(w)?,
    }
    invariants(w, &before)
}

/// I5: repeat the remove without crashes (the executor drains when it can)
/// until it is done, then once more.
fn converge(w: &mut World, mutation: Mutation) -> Result<(), String> {
    for _ in 0..6 {
        if w.done() {
            break;
        }
        step(w, Act::Drains, mutation)?;
        step(w, Act::Run, mutation)?;
    }
    if !w.done() {
        return Err(format!(
            "I5: repeating the remove did not finish it: {:?} {:?}",
            w, w.log
        ));
    }
    let again = w.clone();
    let kind = run(w, usize::MAX, mutation)?;
    if kind != Some(RemoveKind::AlreadyRemoved) {
        return Err(format!("I5: a repeat after the end was {kind:?}"));
    }
    if !(w.done() && w.nodes == again.nodes && w.tombstone) {
        return Err("I5: a repeat after the end changed something".into());
    }
    Ok(())
}

fn script(
    target: NodeId,
    in_v: bool,
    acts: &[Act],
    mutation: Mutation,
    finish: bool,
) -> Result<(), String> {
    let mut w = World::new(target, in_v);
    for act in acts {
        step(&mut w, *act, mutation)?;
    }
    if finish {
        converge(&mut w, mutation)?;
    }
    Ok(())
}

fn act() -> impl Strategy<Value = Act> {
    prop_oneof![
        5 => Just(Act::Run),
        3 => (0usize..9).prop_map(Act::Crash),
        2 => (0usize..4).prop_map(Act::Elect),
        3 => Just(Act::Drains),
        2 => Just(Act::Cancel),
    ]
}
fn scenario() -> impl Strategy<Value = (NodeId, bool, Vec<Act>)> {
    (
        prop_oneof![Just(FOLLOWER), Just(LEADER), Just(LEARNER)],
        any::<bool>(),
        proptest::collection::vec(act(), 0..30),
    )
}

/// Run `prop` under a fresh runner and report a counterexample, if any.
fn finds_counterexample<S: Strategy>(
    cases: u32,
    strat: S,
    prop: impl Fn(S::Value) -> Result<(), String>,
) -> Option<String> {
    let mut runner = TestRunner::new(Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    });
    runner
        .run(&strat, |v| prop(v).map_err(TestCaseError::fail))
        .err()
        .map(|e| e.to_string())
}

#[test]
fn every_action_sequence_keeps_the_invariants_and_a_repeat_finishes() {
    let found = finds_counterexample(2000, scenario(), |(target, in_v, acts)| {
        script(target, in_v, &acts, Mutation::None, true)
    });
    assert_eq!(found, None);
}

/// The model reaches what the invariants are about: runs that crash between
/// the record and the change, leaders that remove themselves, cancels that
/// succeed and cancels that are refused.
#[test]
fn the_model_actually_exercises_the_paths() {
    // A fixed seed: the floors below are for this sequence of cases.
    let mut runner = TestRunner::new_with_rng(
        Config {
            cases: 600,
            failure_persistence: None,
            ..Config::default()
        },
        TestRng::from_seed(RngAlgorithm::ChaCha, &[7; 32]),
    );
    let counts = std::cell::RefCell::new([0u32; 4]);
    runner
        .run(&scenario(), |(target, in_v, acts)| {
            let mut w = World::new(target, in_v);
            for a in &acts {
                let had_record = w.marker.is_some();
                let had_marker = w.marker.is_some();
                step(&mut w, *a, Mutation::None).map_err(TestCaseError::fail)?;
                if matches!(a, Act::Cancel) && had_marker && w.marker.is_none() {
                    counts.borrow_mut()[1] += 1;
                }
                if matches!(a, Act::Cancel) && had_marker && w.marker.is_some() {
                    counts.borrow_mut()[2] += 1;
                }
                if matches!(a, Act::Run) && had_record {
                    counts.borrow_mut()[3] += 1;
                }
            }
            if w.self_removed {
                counts.borrow_mut()[0] += 1;
            }
            Ok(())
        })
        .unwrap();
    let [self_removed, cancelled, refused, resumed_with_record] = *counts.borrow();
    // The fixed seed gives 120, 137, 63 and 462; the floors are about half.
    assert!(
        self_removed >= 60,
        "leaders removing themselves: {self_removed}"
    );
    assert!(
        cancelled >= 70,
        "cancels that deleted the marker: {cancelled}"
    );
    assert!(refused >= 30, "cancels that were refused: {refused}");
    assert!(
        resumed_with_record >= 200,
        "runs resumed from a marker: {resumed_with_record}"
    );
}

#[test]
fn mutation_removal_without_the_tombstone_first_is_caught() {
    // A deterministic three-node script: the leader removes a follower that
    // is already out of the synchronous voter set.
    let r = script(
        FOLLOWER,
        false,
        &[Act::Run],
        Mutation::ChangeBeforeTombstone,
        false,
    );
    assert!(r.unwrap_err().starts_with("I1"), "the script must break I1");
    // Control: the real plan on the same script.
    assert_eq!(
        script(FOLLOWER, false, &[Act::Run], Mutation::None, true),
        Ok(())
    );
    // And over random histories.
    let found = finds_counterexample(2000, scenario(), |(target, in_v, acts)| {
        script(target, in_v, &acts, Mutation::ChangeBeforeTombstone, true)
    });
    assert!(found.is_some(), "random histories never found the swap");
}

#[test]
fn mutation_removal_without_draining_is_caught() {
    let r = script(FOLLOWER, true, &[Act::Run], Mutation::NoDrain, false);
    assert!(r.unwrap_err().starts_with("I2"), "the script must break I2");
    // Control: with the wait, the same script stops at the drain and the node
    // is removed after the executor drained it.
    assert_eq!(
        script(
            FOLLOWER,
            true,
            &[Act::Run, Act::Drains, Act::Run],
            Mutation::None,
            true
        ),
        Ok(())
    );
    let found = finds_counterexample(2000, scenario(), |(target, in_v, acts)| {
        script(target, in_v, &acts, Mutation::NoDrain, true)
    });
    assert!(
        found.is_some(),
        "random histories never found the missing wait"
    );
}

#[test]
fn a_leader_that_removes_itself_leaves_the_bookkeeping_to_the_next_run() {
    let mut w = World::new(LEADER, false);
    step(&mut w, Act::Run, Mutation::None).unwrap();
    assert!(w.self_removed);
    assert!(!w.nodes.contains(&LEADER));
    assert!(!w.tombstone && w.marker == Some(LEADER) && w.record);
    assert_ne!(w.leader, LEADER);
    // A cancel now is past the point (the node is out of the membership).
    step(&mut w, Act::Cancel, Mutation::None).unwrap();
    assert_eq!(w.marker, Some(LEADER));
    step(&mut w, Act::Run, Mutation::None).unwrap();
    assert!(w.done());
}

#[test]
fn a_crash_between_the_record_and_the_change_is_resumed_and_cannot_be_cancelled() {
    let mut w = World::new(FOLLOWER, false);
    // Marker, the wait (nothing to wait for), record; the change does not run.
    step(&mut w, Act::Crash(3), Mutation::None).unwrap();
    assert!(w.tombstone && w.nodes.contains(&FOLLOWER));
    step(&mut w, Act::Cancel, Mutation::None).unwrap();
    assert_eq!(w.marker, Some(FOLLOWER), "the cancel must be refused");
    converge(&mut w, Mutation::None).unwrap();
}
