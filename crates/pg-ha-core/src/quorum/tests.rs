use super::*;

fn n(names: &[&str]) -> Names {
    fold(names.iter())
}

fn pos(name: &str, tl: u64, lsn: u64) -> WalPosition {
    WalPosition {
        name: name.into(),
        in_recovery: true,
        timeline: tl,
        lsn,
    }
}

/// Run `plan` to a fixed point, assuming every standby is caught up after
/// each batch (the steady case).
fn converge(mut st: QuorumState, tgt: &QuorumTarget) -> (QuorumState, Vec<Step>) {
    let mut all = Vec::new();
    for _ in 0..8 {
        let caught = st.voters.union(&st.pg_names).cloned().collect();
        let steps = plan(&st, tgt, &caught, 16);
        if steps.is_empty() {
            break;
        }
        for s in &steps {
            let enabling = in_enabling_window(
                &{
                    let mut next = st.clone();
                    next.apply(s);
                    next
                },
                tgt,
            );
            assert!(
                enabling || {
                    let mut next = st.clone();
                    next.apply(s);
                    next.si1_holds()
                },
                "SI-1 broken by {s:?} from {st:?}"
            );
            st.apply(s);
        }
        all.extend(steps);
    }
    (st, all)
}

// ---- planner: one test per transition in design 3.2 -------------------

#[test]
fn t1_add_voter_dcs_first_then_pg() {
    let st = QuorumState::new(["a", "b"], 1, ["a", "b"], 1);
    let tgt = QuorumTarget::new(["a", "b", "c"], 1);
    let steps = plan(&st, &tgt, &n(&["a", "b"]), 16);
    assert_eq!(
        steps,
        vec![
            Step::SetDcs {
                voters: n(&["a", "b", "c"]),
                quorum: 2
            },
            Step::SetPg {
                names: n(&["a", "b", "c"]),
                n: 1
            },
        ]
    );
    // Adding a voter raises q* by one (|V| grows, n stays), so q needs no
    // relaxing afterwards.
    let mut st2 = st.clone();
    for s in &steps {
        st2.apply(s);
    }
    assert!(plan(&st2, &tgt, &n(&["a", "b", "c"]), 16).is_empty());
}

#[test]
fn t2_remove_voter_pg_first_then_dcs_then_gated_relax() {
    let st = QuorumState::new(["a", "b", "c"], 2, ["a", "b", "c"], 1);
    let tgt = QuorumTarget::new(["a", "b"], 1);
    let steps = plan(&st, &tgt, &n(&["a", "b", "c"]), 16);
    assert_eq!(
        steps,
        vec![
            Step::SetPg {
                names: n(&["a", "b"]),
                n: 1
            },
            Step::SetDcs {
                voters: n(&["a", "b"]),
                quorum: 2
            },
        ]
    );
}

#[test]
fn t2_relax_waits_until_voters_pass_mark() {
    // Design 1.2 counter-example: S={a,b,c} n=2 -> drop c. Relaxing q to 0
    // before a and b are both past the mark would let `a` win without
    // having a commit that only {b,c} acknowledged.
    let st = QuorumState::new(["a", "b"], 1, ["a", "b"], 2);
    let tgt = QuorumTarget::new(["a", "b"], 2); // q* = 0
    // Only b is past the mark: |V ∖ C| = 1, so q may not go below 1.
    assert!(plan(&st, &tgt, &n(&["b"]), 4).is_empty());
    assert!(plan(&st, &tgt, &Names::new(), 4).is_empty());
    assert_eq!(
        plan(&st, &tgt, &n(&["a", "b"]), 4),
        vec![Step::SetDcs {
            voters: n(&["a", "b"]),
            quorum: 0
        }]
    );
}

#[test]
fn t4_n_increase_pg_first_then_relax_q() {
    let st = QuorumState::new(["a", "b", "c", "d"], 3, ["a", "b", "c", "d"], 1);
    let tgt = QuorumTarget::new(["a", "b", "c", "d"], 2);
    let (end, _) = converge(st, &tgt);
    assert_eq!(
        end,
        QuorumState::new(["a", "b", "c", "d"], 2, ["a", "b", "c", "d"], 2)
    );
}

#[test]
fn t5_n_decrease_raises_q_first() {
    let st = QuorumState::new(["a", "b", "c", "d"], 2, ["a", "b", "c", "d"], 2);
    let tgt = QuorumTarget::new(["a", "b", "c", "d"], 1);
    let first = plan(&st, &tgt, &n(&["a", "b", "c", "d"]), 1);
    assert_eq!(
        first,
        vec![Step::SetDcs {
            voters: n(&["a", "b", "c", "d"]),
            quorum: 3
        }]
    );
    let (end, _) = converge(st, &tgt);
    assert_eq!(end.quorum, 3);
    assert_eq!(end.pg_n, 1);
}

#[test]
fn t6_off_to_quorum() {
    let st = QuorumState::new::<[&str; 0], [&str; 0], _, _>([], 0, [], 0);
    let tgt = QuorumTarget::new(["a", "b"], 1);
    let steps = plan(&st, &tgt, &Names::new(), 16);
    // `/sync` is written with the settled q* = |V| - n first, then PG.
    assert_eq!(
        steps,
        vec![
            Step::SetDcs {
                voters: n(&["a", "b"]),
                quorum: 1
            },
            Step::SetPg {
                names: n(&["a", "b"]),
                n: 1
            },
        ]
    );
}

#[test]
fn enabling_writes_dcs_before_pg_and_resumes_after_a_crash() {
    let st = QuorumState::new::<[&str; 0], [&str; 0], _, _>([], 0, [], 0);
    let tgt = QuorumTarget::new(["a", "b", "c"], 2);
    let steps = plan(&st, &tgt, &Names::new(), 2);
    assert_eq!(
        steps,
        vec![
            Step::SetDcs {
                voters: n(&["a", "b", "c"]),
                quorum: 1
            },
            Step::SetPg {
                names: n(&["a", "b", "c"]),
                n: 2
            },
        ]
    );
    // Crash between the two writes: only the PG step is left.
    let mut mid = st.clone();
    mid.apply(&steps[0]);
    assert!(in_enabling_window(&mid, &tgt));
    assert_eq!(plan(&mid, &tgt, &Names::new(), 4), vec![steps[1].clone()]);
    // Never PG first, and the window closes once PG is set.
    mid.apply(&steps[1]);
    assert!(!in_enabling_window(&mid, &tgt));
    assert!(plan(&mid, &tgt, &n(&["a", "b", "c"]), 4).is_empty());
    // Not in the window: S non-empty, q = |V|, or no voters.
    assert!(!in_enabling_window(&st, &tgt));
    let stuck = QuorumState::new(["a", "b", "c"], 3, [] as [&str; 0], 0);
    assert!(!in_enabling_window(&stuck, &tgt));
}

#[test]
fn t7_quorum_to_off_blocks_elections_before_async() {
    let st = QuorumState::new(["a", "b"], 1, ["a", "b"], 1);
    let tgt = QuorumTarget::new::<[&str; 0], _>([], 0);
    let (end, steps) = converge(st, &tgt);
    assert!(end.voters.is_empty() && end.pg_names.is_empty() && end.quorum == 0);
    // The very first step must not leave an electable async window.
    assert_eq!(
        steps[0],
        Step::SetDcs {
            voters: n(&["a", "b"]),
            quorum: 2
        }
    );
}

#[test]
fn async_leave_empties_pg_first_and_never_raises_q() {
    let st = QuorumState::new(["a", "b"], 1, ["a", "b"], 1);
    let tgt = QuorumTarget::new::<[&str; 0], _>([], 0);
    let caught = n(&["a", "b"]);
    let steps = plan_leaving(&st, &tgt, &caught, 8, true);
    // The new PG value starts a new mark: the hand-off waits for the next
    // cycle even though everyone was caught up to the old one.
    assert_eq!(
        steps,
        vec![Step::SetPg {
            names: Names::new(),
            n: 0
        }]
    );
    let mut s = st.clone();
    s.apply(&steps[0]);
    let hand_off = Step::SetDcs {
        voters: Names::new(),
        quorum: 0,
    };
    // Gate: every voter must be caught up to that mark.
    assert_eq!(next_step_leaving(&s, &tgt, &n(&["a"])), None);
    assert_eq!(next_step_leaving(&s, &tgt, &Names::new()), None);
    assert_eq!(next_step_leaving(&s, &tgt, &caught), Some(hand_off.clone()));
    let steps = vec![steps[0].clone(), hand_off];
    let mut s = st;
    for step in &steps {
        if let Step::SetDcs { voters, quorum } = step
            && !voters.is_empty()
        {
            assert!(quorum < &voters.len());
        }
        s.apply(step);
        assert!(s.voters.is_empty() || s.quorum < s.voters.len());
    }
}

#[test]
fn sync_leave_fuses_voter_removal_with_relax() {
    // V={a,b,c,d} q=2 (n=2); target V*={a,b} n=1 (q*=1). Removing c,d with
    // q unchanged would give q=2=|V*|.
    let st = QuorumState::new(["a", "b", "c", "d"], 2, ["a", "b"], 1);
    let tgt = QuorumTarget::new(["a", "b"], 1);
    let caught = n(&["a", "b"]);
    let step = next_step_leaving(&st, &tgt, &caught);
    assert_eq!(
        step,
        Some(Step::SetDcs {
            voters: n(&["a", "b"]),
            quorum: 1
        })
    );
    // Nobody caught up: q' = 2 = |V*|, so wait.
    assert_eq!(next_step_leaving(&st, &tgt, &Names::new()), None);
    // Steady quorum keeps the old two writes.
    assert_eq!(
        next_step(&st, &tgt, &caught),
        Some(Step::SetDcs {
            voters: n(&["a", "b"]),
            quorum: 2
        })
    );
}

#[test]
fn t8_priority_special_case_converges_to_quorum_target() {
    // Priority FIRST 2 (a,b) == V={a,b}, q=0, n=2. Add c, keep n=2.
    let st = QuorumState::new(["a", "b"], 0, ["a", "b"], 2);
    let tgt = QuorumTarget::new(["a", "b", "c"], 2);
    let (end, _) = converge(st, &tgt);
    assert_eq!(
        end,
        QuorumState::new(["a", "b", "c"], 1, ["a", "b", "c"], 2)
    );
}

#[test]
fn t11_strict_unsatisfiable_target() {
    // strict, M=2 < N=3: list of 2, n=3, q*=0.
    let st = QuorumState::new(["a", "b"], 0, ["a", "b"], 2);
    let tgt = QuorumTarget::new(["a", "b"], 3);
    assert_eq!(tgt.quorum(), 0);
    let (end, _) = converge(st, &tgt);
    assert_eq!(end.pg_n, 3);
    assert_eq!(end.quorum, 0);
}

#[test]
fn converged_state_has_no_steps() {
    let st = QuorumState::new(["a", "b", "c"], 1, ["a", "b", "c"], 2);
    let tgt = QuorumTarget::new(["a", "b", "c"], 2);
    assert!(plan(&st, &tgt, &n(&["a", "b", "c"]), 16).is_empty());
}

#[test]
fn target_from_selection() {
    let sel = SyncSelection::Voters {
        names: vec!["R2".into(), "r1".into(), "r3".into()],
        count: 2,
    };
    let t = QuorumTarget::from_selection(&sel);
    assert_eq!(t.voters, n(&["r1", "r2", "r3"]));
    assert_eq!(t.quorum(), 1);
    let none = QuorumTarget::from_selection(&SyncSelection::NoEligible { strict: true });
    assert!(none.voters.is_empty() && none.n == 0 && none.quorum() == 0);
}

// ---- promotion state (T10) --------------------------------------------

#[test]
fn promotion_swaps_seats_and_keeps_q() {
    let st = QuorumState::new(["b", "c"], 1, ["b", "c"], 1);
    let post = post_promotion_state(&st, "b", "a").unwrap();
    assert_eq!(post, QuorumState::new(["a", "c"], 1, ["a", "c"], 1));
    assert!(post.si1_holds());
    // Pre-promote window: new PG list, old DCS, leader b still in V.
    let window = QuorumState {
        voters: st.voters.clone(),
        quorum: 1,
        ..post.clone()
    };
    assert!(window.si1_holds_excluding("b"));
    assert!(!window.si1_holds());
}

#[test]
fn promotion_refused_for_non_voter_or_unelectable_q() {
    let st = QuorumState::new(["b", "c"], 1, ["b", "c"], 1);
    assert!(post_promotion_state(&st, "x", "a").is_none());
    let st = QuorumState::new(["b", "c"], 2, ["b", "c"], 1);
    assert!(post_promotion_state(&st, "b", "a").is_none());
}

// ---- vote decision -----------------------------------------------------

#[test]
fn vote_granted_with_enough_equal_or_lower_voters() {
    let v = n(&["a", "b", "c"]);
    let d = quorum_vote_decision(
        &pos("a", 1, 100),
        &v,
        2,
        &[pos("b", 1, 100), pos("c", 1, 90)],
    );
    assert_eq!(d, VoteDecision::Granted { votes: 2 });
}

#[test]
fn vote_refused_when_not_a_voter() {
    let v = n(&["b", "c"]);
    let d = quorum_vote_decision(&pos("a", 1, 100), &v, 0, &[]);
    assert_eq!(d, VoteDecision::Refused(VoteRefusal::NotVoter));
}

#[test]
fn vote_refused_when_not_enough_votes() {
    let v = n(&["a", "b", "c"]);
    let d = quorum_vote_decision(&pos("a", 1, 100), &v, 2, &[pos("b", 1, 100)]);
    assert_eq!(
        d,
        VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: 1, need: 2 })
    );
}

#[test]
fn vote_refused_when_behind_any_voter() {
    let v = n(&["a", "b", "c"]);
    let d = quorum_vote_decision(
        &pos("a", 1, 100),
        &v,
        1,
        &[pos("b", 1, 100), pos("c", 1, 101)],
    );
    assert_eq!(
        d,
        VoteDecision::Refused(VoteRefusal::BehindPeer { peer: "c".into() })
    );
}

#[test]
fn vote_timeline_rules() {
    let v = n(&["a", "b", "c"]);
    // Higher timeline: refuse.
    assert_eq!(
        quorum_vote_decision(&pos("a", 1, 100), &v, 1, &[pos("b", 2, 5)]),
        VoteDecision::Refused(VoteRefusal::HigherTimeline { peer: "b".into() })
    );
    // Lower timeline: not counted, even with a bigger LSN.
    assert_eq!(
        quorum_vote_decision(&pos("a", 2, 100), &v, 1, &[pos("b", 1, 999)]),
        VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: 0, need: 1 })
    );
}

#[test]
fn vote_refused_when_a_primary_is_alive() {
    let v = n(&["a", "b"]);
    let mut p = pos("b", 1, 100);
    p.in_recovery = false;
    assert_eq!(
        quorum_vote_decision(&pos("a", 1, 100), &v, 0, &[p.clone()]),
        VoteDecision::Refused(VoteRefusal::PrimaryAlive { peer: "b".into() })
    );
    // A non-voter reporting a writable primary refuses too.
    p.name = "z".into();
    assert!(matches!(
        quorum_vote_decision(&pos("a", 1, 100), &v, 0, &[p]),
        VoteDecision::Refused(VoteRefusal::PrimaryAlive { .. })
    ));
}

#[test]
fn vote_ignores_non_voters_self_and_duplicates() {
    let v = n(&["a", "b", "c"]);
    let d = quorum_vote_decision(
        &pos("a", 1, 100),
        &v,
        2,
        &[
            pos("A", 1, 5000), // the candidate itself (case-folded): ignored
            pos("z", 1, 5000), // non-voter: ignored
            pos("b", 1, 100),
            pos("B", 1, 100), // duplicate answer counts once
        ],
    );
    assert_eq!(
        d,
        VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: 1, need: 2 })
    );
}

// ── timeline prefix rule ──
/// The PG 18 3-node scenario 8 values measured on a PG 18 3-node cluster:
/// candidate node2 on timeline 3, `00000003.history` = 1 0/5000060,
/// 2 0/5037050; voter node3 on timeline 2 at exactly 0/5037050.
const S1: u64 = 0x5000060;
const S2: u64 = 0x5037050;
fn r2_history() -> Vec<AncestorEnd> {
    vec![
        AncestorEnd {
            timeline: 1,
            switchpoint: S1,
        },
        AncestorEnd {
            timeline: 2,
            switchpoint: S2,
        },
    ]
}
fn gap_history() -> Vec<AncestorEnd> {
    // Timeline 4 whose history skips 2 (2 was abandoned).
    vec![
        AncestorEnd {
            timeline: 1,
            switchpoint: 0x100,
        },
        AncestorEnd {
            timeline: 3,
            switchpoint: 0x300,
        },
    ]
}
fn no_switchpoint_check(p: &WalPosition, a: &[AncestorEnd]) -> bool {
    a.iter().any(|a| a.timeline == p.timeline)
}
fn one_past_switchpoint(p: &WalPosition, a: &[AncestorEnd]) -> bool {
    a.iter()
        .any(|a| a.timeline == p.timeline && p.lsn <= a.switchpoint + 1)
}
fn any_older_timeline(p: &WalPosition, a: &[AncestorEnd]) -> bool {
    a.iter().any(|a| p.lsn <= a.switchpoint)
}
/// (label, candidate, quorum, peers, history, granted)
type PrefixRow = (
    &'static str,
    WalPosition,
    usize,
    Vec<WalPosition>,
    Vec<AncestorEnd>,
    bool,
);
fn prefix_table() -> Vec<PrefixRow> {
    let c3 = pos("node2", 3, 0x50370E0);
    vec![
        (
            "r2: voter at the switchpoint counts",
            c3.clone(),
            1,
            vec![pos("node3", 2, S2)],
            r2_history(),
            true,
        ),
        (
            "voter below the switchpoint counts",
            c3.clone(),
            1,
            vec![pos("node3", 2, S2 - 0x10)],
            r2_history(),
            true,
        ),
        (
            "grandparent timeline below its end counts",
            c3.clone(),
            1,
            vec![pos("node3", 1, S1)],
            r2_history(),
            true,
        ),
        (
            "one byte past the switchpoint is not counted",
            c3.clone(),
            1,
            vec![pos("node3", 2, S2 + 1)],
            r2_history(),
            false,
        ),
        (
            "far past the switchpoint is not counted",
            c3.clone(),
            1,
            vec![pos("node3", 2, S2 + 0x1000)],
            r2_history(),
            false,
        ),
        (
            "grandparent past its end is not counted",
            c3.clone(),
            1,
            vec![pos("node3", 1, S1 + 1)],
            r2_history(),
            false,
        ),
        (
            "under-reported (really on 3, publishes 2) past S",
            c3.clone(),
            1,
            vec![pos("node3", 2, 0x5037100)],
            r2_history(),
            false,
        ),
        (
            "no history: fail closed",
            c3.clone(),
            1,
            vec![pos("node3", 2, S2)],
            vec![],
            false,
        ),
        (
            "timeline not in the history",
            pos("c", 4, 0x400),
            1,
            vec![pos("node3", 2, 0x200)],
            gap_history(),
            false,
        ),
        (
            "both kinds of votes add up",
            c3.clone(),
            2,
            vec![pos("node3", 2, S2), pos("node4", 3, 0x5037090)],
            r2_history(),
            true,
        ),
    ]
}
fn voters_of(c: &WalPosition, peers: &[WalPosition]) -> Names {
    let mut names: Vec<&str> = peers.iter().map(|p| p.name.as_str()).collect();
    names.push(c.name.as_str());
    n(&names)
}
#[test]
fn prefix_rule_table() {
    for (label, c, q, peers, hist, granted) in prefix_table() {
        let d = quorum_vote_decision_with_history(&c, &voters_of(&c, &peers), q, &peers, &hist);
        assert_eq!(
            matches!(d, VoteDecision::Granted { .. }),
            granted,
            "{label}: {d:?}"
        );
    }
}
#[test]
fn prefix_rule_keeps_every_other_refusal() {
    let c3 = pos("node2", 3, 0x50370E0);
    let v = n(&["node2", "node3", "node4"]);
    let hist = r2_history();
    // A higher timeline still refuses, even next to a prefix voter.
    let d = quorum_vote_decision_with_history(
        &c3,
        &v,
        1,
        &[pos("node3", 2, S2), pos("node4", 4, 1)],
        &hist,
    );
    assert_eq!(
        d,
        VoteDecision::Refused(VoteRefusal::HigherTimeline {
            peer: "node4".into()
        })
    );
    // A same-timeline voter ahead still refuses.
    let d = quorum_vote_decision_with_history(
        &c3,
        &v,
        1,
        &[pos("node3", 2, S2), pos("node4", 3, 0x5037200)],
        &hist,
    );
    assert_eq!(
        d,
        VoteDecision::Refused(VoteRefusal::BehindPeer {
            peer: "node4".into()
        })
    );
    // A writable primary still refuses.
    let mut primary = pos("node4", 2, S2);
    primary.in_recovery = false;
    let d = quorum_vote_decision_with_history(&c3, &v, 1, &[pos("node3", 2, S2), primary], &hist);
    assert!(matches!(
        d,
        VoteDecision::Refused(VoteRefusal::PrimaryAlive { .. })
    ));
    // A non-voter on an ancestor timeline is not counted.
    let d = quorum_vote_decision_with_history(
        &c3,
        &n(&["node2", "node4"]),
        1,
        &[pos("node3", 2, S2)],
        &hist,
    );
    assert_eq!(
        d,
        VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: 0, need: 1 })
    );
    // Without history the old rule is unchanged.
    assert_eq!(
        quorum_vote_decision(&c3, &v, 1, &[pos("node3", 2, S2)]),
        VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: 0, need: 1 })
    );
}
/// Each mutation of the older-timeline test grants a row the real rule
/// refuses: the table would catch it.
#[test]
fn prefix_rule_mutations_are_caught() {
    let mutants: [(&str, PrefixTest); 3] = [
        ("no switchpoint check", no_switchpoint_check),
        ("LSN past the switchpoint counted", one_past_switchpoint),
        ("non-ancestor timeline counted", any_older_timeline),
    ];
    for (what, m) in mutants {
        let caught = prefix_table()
            .into_iter()
            .any(|(_, c, q, peers, hist, granted)| {
                let d = decide(&c, &voters_of(&c, &peers), q, &peers, &hist, m);
                matches!(d, VoteDecision::Granted { .. }) != granted
            });
        assert!(caught, "mutation not caught: {what}");
    }
    // And the real test passes the same table through the same seam.
    for (label, c, q, peers, hist, granted) in prefix_table() {
        let d = decide(&c, &voters_of(&c, &peers), q, &peers, &hist, holds_a_prefix);
        assert_eq!(
            matches!(d, VoteDecision::Granted { .. }),
            granted,
            "{label}"
        );
    }
}
#[test]
fn recovery_vote_table() {
    use VoteRefusal::*;
    let v = n(&["a", "b", "c", "d", "e"]);
    let lost = n(&["d", "e"]);
    let a = pos("a", 2, 100);
    let ok = [pos("b", 2, 100), pos("c", 2, 90)];
    assert_eq!(
        recovery_vote_decision(&a, &v, &lost, &ok, &[]),
        VoteDecision::Granted { votes: 2 }
    );
    // candidate named lost, or not a voter
    assert_eq!(
        recovery_vote_decision(&a, &v, &n(&["a"]), &ok, &[]),
        VoteDecision::Refused(NotVoter)
    );
    assert_eq!(
        recovery_vote_decision(&pos("z", 2, 1), &v, &lost, &ok, &[]),
        VoteDecision::Refused(NotVoter)
    );
    // `lost` names a non-voter
    assert_eq!(
        recovery_vote_decision(&a, &v, &n(&["d", "x"]), &ok, &[]),
        VoteDecision::Refused(NotVoter)
    );
    // a writable primary refuses, named or not, voter or not
    for who in ["b", "d", "z"] {
        let mut p = ok.to_vec();
        p.push(WalPosition {
            in_recovery: false,
            ..pos(who, 2, 100)
        });
        assert_eq!(
            recovery_vote_decision(&a, &v, &lost, &p, &[]),
            VoteDecision::Refused(PrimaryAlive { peer: who.into() }),
            "{who}"
        );
    }
    // higher timeline refuses, named or not
    for who in ["b", "d"] {
        let mut p = ok.to_vec();
        p.push(pos(who, 3, 1));
        assert_eq!(
            recovery_vote_decision(&a, &v, &lost, &p, &[]),
            VoteDecision::Refused(HigherTimeline { peer: who.into() }),
            "{who}"
        );
    }
    // ahead on the same timeline refuses, also a returned named voter
    for who in ["c", "e"] {
        let mut p = ok.to_vec();
        p.push(pos(who, 2, 101));
        assert_eq!(
            recovery_vote_decision(&a, &v, &lost, &p, &[]),
            VoteDecision::Refused(BehindPeer { peer: who.into() }),
            "{who}"
        );
    }
    // a named voter that answers level or lower is ignored
    let mut p = ok.to_vec();
    p.extend([pos("d", 2, 100), pos("e", 1, 5)]);
    assert_eq!(
        recovery_vote_decision(&a, &v, &lost, &p, &[]),
        VoteDecision::Granted { votes: 2 }
    );
    // a missing non-named voter refuses and nothing from the named
    // voters stands in for it
    assert_eq!(
        recovery_vote_decision(&a, &v, &lost, &[pos("b", 2, 100), pos("d", 2, 100)], &[]),
        VoteDecision::Refused(InsufficientVotes { got: 1, need: 2 })
    );
    // a non-named voter on an older timeline is not counted
    assert_eq!(
        recovery_vote_decision(&a, &v, &lost, &[pos("b", 2, 100), pos("c", 1, 90)], &[]),
        VoteDecision::Refused(InsufficientVotes { got: 1, need: 2 })
    );
    // the candidate's own answer is ignored, answers from non-voters too
    let mut p = ok.to_vec();
    p.extend([pos("a", 9, 9), pos("z", 9, 999)]);
    assert_eq!(
        recovery_vote_decision(&a, &v, &lost, &p, &[]),
        VoteDecision::Granted { votes: 2 }
    );
}
#[test]
fn recovery_vote_with_empty_lost_needs_every_other_voter() {
    let v = n(&["a", "b", "c"]);
    let a = pos("a", 1, 10);
    assert_eq!(
        recovery_vote_decision(&a, &v, &n(&[]), &[pos("b", 1, 10)], &[]),
        VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: 1, need: 2 })
    );
    assert_eq!(
        recovery_vote_decision(&a, &v, &n(&[]), &[pos("b", 1, 10), pos("c", 1, 1)], &[]),
        VoteDecision::Granted { votes: 2 }
    );
}
#[test]
fn recovery_vote_with_everyone_else_lost_needs_no_peer() {
    let v = n(&["a", "b", "c"]);
    assert_eq!(
        recovery_vote_decision(&pos("a", 1, 10), &v, &n(&["b", "c"]), &[], &[]),
        VoteDecision::Granted { votes: 0 }
    );
}
/// The recovery vote counts an older-timeline voter by the
/// same prefix rule as the normal vote (before it never counted one).
#[test]
fn recovery_vote_applies_the_prefix_rule_like_the_vote() {
    let v = n(&["a", "b", "c", "d"]);
    let anc = [AncestorEnd {
        timeline: 1,
        switchpoint: 100,
    }];
    let a = pos("a", 2, 150);
    let lost = n(&["d"]);
    for (lsn, counts) in [(99, true), (100, true), (101, false)] {
        let peers = [pos("b", 2, 120), pos("c", 1, lsn), pos("d", 1, 100)];
        let granted = matches!(
            recovery_vote_decision(&a, &v, &lost, &peers, &anc),
            VoteDecision::Granted { votes: 2 }
        );
        assert_eq!(granted, counts, "c at {lsn}");
        assert_eq!(
            standing(&a, &v, &peers[1], &anc, holds_a_prefix) == Standing::Counts,
            counts
        );
        // Without the history file: not counted, fail closed.
        assert!(!matches!(
            recovery_vote_decision(&a, &v, &lost, &peers, &[]),
            VoteDecision::Granted { .. }
        ));
    }
    // A named voter that is a prefix neither blocks nor counts.
    let peers = [pos("b", 2, 120), pos("c", 2, 1), pos("d", 1, 50)];
    assert_eq!(
        recovery_vote_decision(&a, &v, &lost, &peers, &anc),
        VoteDecision::Granted { votes: 2 }
    );
}
#[test]
fn vote_with_zero_quorum_needs_no_peers() {
    let v = n(&["a", "b"]);
    assert_eq!(
        quorum_vote_decision(&pos("a", 1, 1), &v, 0, &[]),
        VoteDecision::Granted { votes: 0 }
    );
}
// ---- former-leader re-campaign (S6 (8)) ---------------------------------

/// The soak shape: candidate `x` (the former leader, not a voter) on the
/// latest timeline 43, voters `n1` (older timeline, diverged by a few bytes)
/// and `n3` (equal).
fn rc_candidate() -> WalPosition {
    pos("x", 43, 0x5BE0468)
}
fn rc_voters() -> Names {
    n(&["n1", "n3"])
}
fn rc_decide(peers: &[WalPosition]) -> VoteDecision {
    recampaign_vote_decision(&rc_candidate(), &rc_voters(), &rc_voters(), peers)
}
fn rc_decide_with(rule: RecampaignRule, peers: &[WalPosition]) -> VoteDecision {
    recampaign_decide(&rc_candidate(), &rc_voters(), &rc_voters(), peers, rule)
}
fn writable(mut p: WalPosition) -> WalPosition {
    p.in_recovery = false;
    p
}
/// (label, answers, granted). The `expected` set is `rc_voters()`.
fn rc_table() -> Vec<(&'static str, Vec<WalPosition>, bool)> {
    vec![
        (
            "everyone equal",
            vec![pos("n1", 43, 0x5BE0468), pos("n3", 43, 0x5BE0468)],
            true,
        ),
        (
            "a standby behind",
            vec![pos("n1", 43, 0x5BE0000), pos("n3", 43, 0x5BE0468)],
            true,
        ),
        (
            "a voter ahead on the same timeline",
            vec![pos("n1", 43, 0x5BE0469), pos("n3", 43, 0x5BE0468)],
            false,
        ),
        (
            "a voter on a newer timeline",
            vec![pos("n1", 44, 1), pos("n3", 43, 0x5BE0468)],
            false,
        ),
        (
            "an older timeline past the switchpoint (the soak's n1)",
            vec![pos("n1", 42, 0x5BD7300), pos("n3", 43, 0x5BE0468)],
            true,
        ),
        (
            "an older timeline within the switchpoint",
            vec![pos("n1", 42, 0x5BD72C8), pos("n3", 43, 0x5BE0468)],
            true,
        ),
        (
            "a voter that is a writable primary",
            vec![writable(pos("n1", 43, 1)), pos("n3", 43, 0x5BE0468)],
            false,
        ),
        (
            "an expected voter is silent",
            vec![pos("n3", 43, 0x5BE0468)],
            false,
        ),
        ("no answer at all", vec![], false),
        (
            "the candidate's own answer is ignored",
            vec![pos("x", 43, 0x9999999), pos("n1", 43, 1), pos("n3", 43, 1)],
            true,
        ),
        (
            "a non-voter that is a writable primary",
            vec![
                pos("n1", 43, 1),
                pos("n3", 43, 1),
                writable(pos("other", 43, 1)),
            ],
            false,
        ),
        (
            "a non-voter standby is ignored",
            vec![pos("n1", 43, 1), pos("n3", 43, 1), pos("other", 44, 9)],
            true,
        ),
    ]
}
#[test]
fn recampaign_vote_table() {
    for (label, peers, granted) in rc_table() {
        let d = rc_decide(&peers);
        assert_eq!(
            matches!(d, VoteDecision::Granted { .. }),
            granted,
            "{label}: {d:?}"
        );
    }
}
#[test]
fn recampaign_vote_refusals_carry_the_evidence() {
    assert_eq!(
        rc_decide(&[pos("n1", 43, 0x5BE0469), pos("n3", 43, 1)]),
        VoteDecision::Refused(VoteRefusal::BehindPeer { peer: "n1".into() })
    );
    assert_eq!(
        rc_decide(&[pos("n1", 44, 1), pos("n3", 43, 1)]),
        VoteDecision::Refused(VoteRefusal::HigherTimeline { peer: "n1".into() })
    );
    assert_eq!(
        rc_decide(&[pos("n3", 43, 1)]),
        VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: 1, need: 2 })
    );
}
#[test]
fn recampaign_with_no_voters_online_is_granted() {
    // `expected` is empty: every voter is offline, nobody to fence.
    let d = recampaign_vote_decision(&rc_candidate(), &rc_voters(), &Names::new(), &[]);
    assert!(matches!(d, VoteDecision::Granted { .. }), "{d:?}");
    // V = {}: nothing to ask at all.
    let d = recampaign_vote_decision(&rc_candidate(), &Names::new(), &Names::new(), &[]);
    assert!(matches!(d, VoteDecision::Granted { .. }), "{d:?}");
}
#[test]
fn recampaign_expected_is_a_subset_of_the_voters() {
    // Only n3 is online: n1 is not expected to answer.
    let d = recampaign_vote_decision(
        &rc_candidate(),
        &rc_voters(),
        &n(&["n3"]),
        &[pos("n3", 43, 1)],
    );
    assert!(matches!(d, VoteDecision::Granted { .. }), "{d:?}");
}
#[test]
fn recampaign_candidate_timeline_below_latest_is_the_callers_to_fix() {
    // A reported (lower-bound) timeline 42 meets a voter on 43: refused. The
    // caller raises the candidate to the latest known timeline first.
    let low = pos("x", 42, 0x5BE0468);
    let peers = [pos("n1", 43, 1), pos("n3", 43, 1)];
    assert!(matches!(
        recampaign_vote_decision(&low, &rc_voters(), &rc_voters(), &peers),
        VoteDecision::Refused(VoteRefusal::HigherTimeline { .. })
    ));
    assert!(matches!(
        recampaign_vote_decision(&rc_candidate(), &rc_voters(), &rc_voters(), &peers),
        VoteDecision::Granted { .. }
    ));
}
/// Each mutation of the rule grants a row the real rule refuses: the table
/// catches it.
#[test]
fn recampaign_rule_mutations_are_caught() {
    let mutants: [(&str, RecampaignRule); 3] = [
        (
            "a voter ahead is ignored",
            RecampaignRule {
                behind_peer: false,
                ..RecampaignRule::REAL
            },
        ),
        (
            "a writable primary is ignored",
            RecampaignRule {
                primary_alive: false,
                ..RecampaignRule::REAL
            },
        ),
        (
            "a silent voter is ignored",
            RecampaignRule {
                require_all: false,
                ..RecampaignRule::REAL
            },
        ),
    ];
    for (what, m) in mutants {
        let caught = rc_table().into_iter().any(|(_, peers, granted)| {
            matches!(rc_decide_with(m, &peers), VoteDecision::Granted { .. }) != granted
        });
        assert!(caught, "mutation not caught: {what}");
    }
    for (label, peers, granted) in rc_table() {
        assert_eq!(
            matches!(
                rc_decide_with(RecampaignRule::REAL, &peers),
                VoteDecision::Granted { .. }
            ),
            granted,
            "{label}"
        );
    }
}
