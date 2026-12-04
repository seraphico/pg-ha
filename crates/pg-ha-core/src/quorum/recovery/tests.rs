use super::*;
use crate::cluster::{TimelineId, TimelineRecord};

/// The `outcome` tag is the lowercase snake_case spelling.
#[test]
fn outcome_tag_is_pinned_lowercase_snake_case() {
    let risk: Risk = serde_json::from_value(serde_json::json!({
        "possible": false, "pre_timeline_safe": true, "timeline_loss": false
    }))
    .unwrap();
    let outcomes = [
        (Outcome::NothingToDo { reason: "r".into() }, "nothing_to_do"),
        (Outcome::Blocked { reason: "r".into() }, "blocked"),
        (
            Outcome::WillHeal {
                candidate: "node2".into(),
                reason: "r".into(),
            },
            "will_heal",
        ),
        (
            Outcome::NeedsAcceptance {
                candidate: "node2".into(),
                lost: vec!["node1".into()],
                risk,
                digest: "d".into(),
            },
            "needs_acceptance",
        ),
    ];
    for (outcome, text) in outcomes {
        let v = serde_json::to_value(&outcome).unwrap();
        assert_eq!(v["outcome"], text);
        assert!(!text.chars().any(|c| c.is_uppercase()));
    }
}

fn sync(voters: &str, q: u32) -> SyncState {
    SyncState {
        leader: "node1".into(),
        sync_standby: Some(voters.into()),
        quorum: q,
        kind: SyncKind::Quorum,
    }
}
fn tl(timeline: u64, begin: u64) -> ClusterTimeline {
    ClusterTimeline::Record {
        record: TimelineRecord {
            timeline,
            begin,
            primary: "node1".into(),
            generation: 0,
            pending: None,
        },
        version: 7,
    }
}
fn pos(name: &str, timeline: u64, lsn: u64) -> WalPosition {
    WalPosition {
        name: name.into(),
        in_recovery: true,
        timeline,
        lsn,
    }
}
fn eligible(names: &[&str]) -> BTreeMap<String, VoterInfo> {
    names
        .iter()
        .map(|n| {
            (
                n.to_string(),
                VoterInfo {
                    campaign: Campaign::Eligible,
                    failover_priority: 1,
                },
            )
        })
        .collect()
}
struct Case {
    lock: Option<&'static str>,
    sync: Option<SyncState>,
    timeline: ClusterTimeline,
    readings: Vec<WalPosition>,
    voters: BTreeMap<String, VoterInfo>,
    ancestors: BTreeMap<String, Vec<AncestorEnd>>,
    blocked: Option<String>,
}
impl Case {
    /// 5 voters node2..node6, q = 2 (n = 3): node1 (the leader) is dead.
    fn five() -> Case {
        Case {
            lock: None,
            sync: Some(sync("node2,node3,node4,node5,node6", 2)),
            timeline: tl(2, 100),
            readings: vec![pos("node2", 2, 500), pos("node3", 2, 400)],
            voters: eligible(&["node2", "node3", "node4", "node5", "node6"]),
            ancestors: BTreeMap::new(),
            blocked: None,
        }
    }
    /// Through the public `assess` (the production rule).
    fn run(&self) -> Assessment {
        self.run_inner(None)
    }
    /// Through `assess_with` and a mutated older-timeline test.
    fn run_with(&self, prefix: PrefixTest) -> Assessment {
        self.run_inner(Some(prefix))
    }
    fn run_inner(&self, prefix: Option<PrefixTest>) -> Assessment {
        let unreachable = BTreeMap::new();
        let ancestors = self.ancestors.clone();
        let inputs = Inputs {
            lock_holder: self.lock,
            sync: self.sync.as_ref(),
            timeline: &self.timeline,
            readings: &self.readings,
            unreachable: &unreachable,
            voters: &self.voters,
            ancestors: &ancestors,
            blocked: self.blocked.clone(),
        };
        match prefix {
            None => assess(&inputs),
            Some(p) => assess_with(&inputs, p),
        }
    }
}
fn blocked(a: &Assessment) -> &str {
    match &a.outcome {
        Outcome::Blocked { reason } => reason,
        other => panic!("expected Blocked, got {other:?}"),
    }
}

#[test]
fn lock_held_or_not_quorum_is_nothing_to_do() {
    let mut c = Case::five();
    c.lock = Some("node2");
    assert!(matches!(c.run().outcome, Outcome::NothingToDo { .. }));
    assert_eq!(c.run().outcome.exit_code(), 0);
    let mut c = Case::five();
    c.sync = Some(SyncState {
        kind: SyncKind::Priority,
        ..sync("node2,node3", 1)
    });
    assert!(matches!(c.run().outcome, Outcome::NothingToDo { .. }));
    c.sync = None;
    assert!(matches!(c.run().outcome, Outcome::NothingToDo { .. }));
    c.sync = Some(sync("", 0));
    assert!(matches!(c.run().outcome, Outcome::NothingToDo { .. }));
}

#[test]
fn caller_conditions_block() {
    for why in [
        "pause mode",
        "invalid /config",
        "graceful shutdown in progress",
    ] {
        let mut c = Case::five();
        c.blocked = Some(why.into());
        let a = c.run();
        assert_eq!(blocked(&a), why);
        assert_eq!(a.outcome.exit_code(), 4);
    }
}

#[test]
fn writable_primary_blocks() {
    let mut c = Case::five();
    c.readings.push(WalPosition {
        in_recovery: false,
        ..pos("node4", 2, 900)
    });
    assert!(blocked(&c.run()).contains("node4 is a writable primary"));
    // A non-voter too.
    let mut c = Case::five();
    c.readings.push(WalPosition {
        in_recovery: false,
        ..pos("node9", 1, 1)
    });
    assert!(blocked(&c.run()).contains("node9"));
}

#[test]
fn normal_vote_passing_will_heal() {
    let mut c = Case::five();
    c.readings.push(pos("node4", 2, 300));
    let a = c.run();
    match &a.outcome {
        Outcome::WillHeal { candidate, .. } => assert_eq!(candidate, "node2"),
        other => panic!("{other:?}"),
    }
    assert_eq!(a.outcome.exit_code(), 3);
}

/// A voter on the parent timeline at or below the switchpoint counts in
/// the normal vote (prefix rule), so the cluster heals by itself.
#[test]
fn prefix_voter_makes_it_heal() {
    let mut c = Case::five();
    c.readings.push(pos("node4", 1, 90));
    assert!(matches!(c.run().outcome, Outcome::NeedsAcceptance { .. }));
    // Another node's history does not stand in for the candidate's.
    c.ancestors.insert(
        "node3".into(),
        vec![AncestorEnd {
            timeline: 1,
            switchpoint: 100,
        }],
    );
    assert!(matches!(c.run().outcome, Outcome::NeedsAcceptance { .. }));
    c.ancestors.insert(
        "node2".into(),
        vec![AncestorEnd {
            timeline: 1,
            switchpoint: 100,
        }],
    );
    assert!(matches!(c.run().outcome, Outcome::WillHeal { .. }));
}

#[test]
fn needs_acceptance_names_every_uncounted_voter() {
    let mut c = Case::five();
    // node4 answers on an older timeline (X2 residual): not counted.
    c.readings.push(pos("node4", 1, 999));
    let a = c.run();
    match &a.outcome {
        Outcome::NeedsAcceptance {
            candidate,
            lost,
            risk,
            digest,
        } => {
            assert_eq!(candidate, "node2");
            assert_eq!(lost, &["node4", "node5", "node6"]);
            // k = 3 >= |V| - q = 3
            assert!(risk.possible);
            assert!(risk.pre_timeline_safe);
            assert!(!risk.timeline_loss);
            assert!(is_digest(digest));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(a.outcome.exit_code(), 4);
    let status: Vec<&str> = a.voters.iter().map(|v| v.status.as_str()).collect();
    assert_eq!(status[0], "candidate");
    assert_eq!(status[1], "counted");
    assert!(status[2].contains("below the candidate's 2"), "{status:?}");
    assert!(status[3].starts_with("unreachable"), "{status:?}");
}

/// When the normal vote fails for lack of votes, `k` uncounted voters
/// satisfy `|V| - 1 - k < q`, i.e. `k >= |V| - q`: a loss is always
/// possible. (`k <= |V| - q - 1` is exactly the case the vote passes.)
#[test]
fn a_needed_acceptance_always_carries_a_possible_loss() {
    for (q, answering) in [(1u32, 0usize), (2, 1), (3, 2), (4, 3)] {
        let mut c = Case::five();
        c.sync = Some(sync("node2,node3,node4,node5,node6", q));
        c.readings = std::iter::once(pos("node2", 2, 500))
            .chain(
                ["node3", "node4", "node5"]
                    .iter()
                    .take(answering)
                    .map(|n| pos(n, 2, 400)),
            )
            .collect();
        match c.run().outcome {
            Outcome::NeedsAcceptance { lost, risk, .. } => {
                assert_eq!(lost.len(), 4 - answering, "q={q}");
                assert!(risk.possible, "q={q}");
            }
            other => panic!("q={q}: {other:?}"),
        }
    }
}

#[test]
fn candidate_is_the_best_answering_eligible_voter() {
    let mut c = Case::five();
    c.readings = vec![pos("node3", 2, 500), pos("node2", 2, 500)];
    c.voters.get_mut("node3").unwrap().failover_priority = 2;
    match c.run().outcome {
        Outcome::NeedsAcceptance { candidate, .. } => assert_eq!(candidate, "node3"),
        other => panic!("{other:?}"),
    }
    // Equal priority: the lower name.
    c.voters.get_mut("node3").unwrap().failover_priority = 1;
    match c.run().outcome {
        Outcome::NeedsAcceptance { candidate, .. } => assert_eq!(candidate, "node2"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn voter_ahead_that_may_not_campaign_blocks() {
    let mut c = Case::five();
    c.voters.get_mut("node3").unwrap().campaign = Campaign::No("nofailover".into());
    c.readings = vec![pos("node2", 2, 500), pos("node3", 2, 600)];
    let a = c.run();
    assert!(blocked(&a).contains("node3 is ahead"), "{a:?}");
    assert!(a.voters[1].status.contains("may not campaign: nofailover"));
}

#[test]
fn nobody_may_campaign_blocks() {
    let mut c = Case::five();
    for v in c.voters.values_mut() {
        v.campaign = Campaign::No("failover_priority 0".into());
    }
    assert!(blocked(&c.run()).contains("no answering voter"));
    // Eligible voters exist but none answers.
    let mut c = Case::five();
    c.readings.clear();
    assert!(blocked(&c.run()).contains("no answering voter"));
}

#[test]
fn timeline_loss_only_without_an_eligible_candidate() {
    let mut c = Case::five();
    c.voters.get_mut("node2").unwrap().campaign =
        Campaign::TimelineLoss("on timeline 1, latest is 2".into());
    c.readings = vec![pos("node2", 1, 900), pos("node3", 2, 400)];
    match c.run().outcome {
        Outcome::NeedsAcceptance {
            candidate, risk, ..
        } => {
            assert_eq!(candidate, "node3", "an eligible voter wins");
            assert!(!risk.timeline_loss);
        }
        other => panic!("{other:?}"),
    }
    let mut c = Case::five();
    for v in c.voters.values_mut() {
        v.campaign = Campaign::TimelineLoss("behind".into());
    }
    c.readings = vec![pos("node2", 1, 900)];
    match c.run().outcome {
        Outcome::NeedsAcceptance {
            candidate, risk, ..
        } => {
            assert_eq!(candidate, "node2");
            assert!(risk.timeline_loss);
            assert!(!risk.pre_timeline_safe);
        }
        other => panic!("{other:?}"),
    }
}

/// When every voter answers and `q >= |V|`, the vote can
/// never pass. The lowest ONLINE voter is proposed as given up.
#[test]
fn everyone_answers_and_q_too_high_names_the_lowest_online_voter() {
    let mut c = Case::five();
    c.sync = Some(sync("node2,node3,node4", 3));
    c.voters = eligible(&["node2", "node3", "node4"]);
    c.readings = vec![
        pos("node2", 2, 500),
        pos("node3", 2, 400),
        pos("node4", 2, 450),
    ];
    let a = c.run();
    match &a.outcome {
        Outcome::NeedsAcceptance {
            candidate,
            lost,
            risk,
            digest,
        } => {
            assert_eq!(candidate, "node2");
            assert_eq!(lost, &["node3"], "the lowest voter, online");
            assert!(risk.named_online);
            assert!(risk.possible, "q=|V|: k >= |V|-q");
            assert!(risk.pre_timeline_safe && !risk.timeline_loss);
            assert!(is_digest(digest));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(a.outcome.exit_code(), 4);
    assert!(a.voters[1].status.contains("given up while online"));
    assert!(!a.voters[2].status.contains("given up"));
    // The digest covers the class: the same names with named_online off
    // (voters really lost) is another digest.
    let (d, snap) = match &a.outcome {
        Outcome::NeedsAcceptance { digest, risk, .. } => (
            digest.clone(),
            (
                risk.clone(),
                RecoverySnapshot::of(c.sync.as_ref().unwrap(), &c.timeline),
            ),
        ),
        _ => unreachable!(),
    };
    let off = Risk {
        named_online: false,
        ..snap.0
    };
    assert_ne!(d, digest(&snap.1, "node2", &["node3".into()], &off));
    // Ties: the lower position first, then the greater name (the mirror
    // of the candidate order).
    c.readings = vec![
        pos("node2", 2, 500),
        pos("node3", 2, 400),
        pos("node4", 2, 400),
    ];
    match c.run().outcome {
        Outcome::NeedsAcceptance { lost, .. } => assert_eq!(lost, &["node4"]),
        other => panic!("{other:?}"),
    }
    // Two voters (the candidate and one more), q = 2.
    let mut c = Case::five();
    c.sync = Some(sync("node2,node3", 2));
    c.voters = eligible(&["node2", "node3"]);
    c.readings = vec![pos("node2", 2, 500), pos("node3", 2, 400)];
    match c.run().outcome {
        Outcome::NeedsAcceptance { lost, risk, .. } => {
            assert_eq!(lost, &["node3"]);
            assert!(risk.named_online);
        }
        other => panic!("{other:?}"),
    }
}

/// The same state, but a voter is ahead of the best campaigner: nothing
/// to accept, whoever is named.
#[test]
fn stuck_q_with_a_voter_ahead_that_may_not_campaign_blocks() {
    let mut c = Case::five();
    c.sync = Some(sync("node2,node3,node4", 3));
    c.voters = eligible(&["node2", "node3", "node4"]);
    c.voters.get_mut("node4").unwrap().campaign = Campaign::No("nofailover".into());
    c.readings = vec![
        pos("node2", 2, 500),
        pos("node3", 2, 400),
        pos("node4", 2, 600),
    ];
    assert!(
        blocked(&c.run()).contains("node4 is ahead"),
        "{:?}",
        c.run()
    );
    // On a newer timeline too.
    c.readings[2] = pos("node4", 3, 1);
    assert!(
        blocked(&c.run()).contains("node4 is ahead"),
        "{:?}",
        c.run()
    );
}

/// `q < |V|` with every voter answering and the vote failing can only be
/// a voter ahead; a lone voter has nobody to name.
#[test]
fn online_voter_is_named_only_when_q_can_never_be_met() {
    let mut c = Case::five();
    c.sync = Some(sync("node2,node3,node4", 2));
    c.voters = eligible(&["node2", "node3", "node4"]);
    c.voters.get_mut("node4").unwrap().campaign = Campaign::No("nofailover".into());
    c.readings = vec![
        pos("node2", 2, 500),
        pos("node3", 2, 400),
        pos("node4", 2, 600),
    ];
    assert!(blocked(&c.run()).contains("node4 is ahead"));
    c.sync = Some(sync("node2", 1));
    c.voters = eligible(&["node2"]);
    c.readings = vec![pos("node2", 2, 500)];
    assert!(blocked(&c.run()).contains("no other voter to name"));
}

#[test]
fn digest_is_stable_and_covers_the_decision() {
    let s = RecoverySnapshot::of(&sync("node3,node2", 1), &tl(2, 100));
    let s2 = RecoverySnapshot::of(&sync("NODE2,node3", 1), &tl(2, 100));
    assert_eq!(s, s2);
    let risk = Risk {
        possible: true,
        pre_timeline_safe: true,
        timeline_loss: false,
        named_online: false,
    };
    let d = digest(&s, "node2", &["node3".into()], &risk);
    assert!(is_digest(&d));
    assert_eq!(d, digest(&s2, "NODE2", &["Node3".into()], &risk));
    assert_ne!(d, digest(&s, "node2", &["node4".into()], &risk));
    assert_ne!(d, digest(&s, "node3", &["node3".into()], &risk));
    assert_ne!(
        d,
        digest(
            &s,
            "node2",
            &["node3".into()],
            &Risk {
                timeline_loss: true,
                ..risk.clone()
            }
        )
    );
    let other_tl = RecoverySnapshot::of(&sync("node3,node2", 1), &tl(3, 100));
    assert_ne!(d, digest(&other_tl, "node2", &["node3".into()], &risk));
    let other_q = RecoverySnapshot::of(&sync("node3,node2", 2), &tl(2, 100));
    assert_ne!(d, digest(&other_q, "node2", &["node3".into()], &risk));
    // Known answer: the canonical bytes are pinned.
    assert_eq!(
        d,
        digest(
            &RecoverySnapshot {
                sync_leader: "node1".into(),
                voters: vec!["node2".into(), "node3".into()],
                quorum: 1,
                timeline: Some(TimelineId {
                    timeline: 2,
                    begin: 100
                }),
                timeline_version: Some(7),
            },
            "node2",
            &["node3".into()],
            &risk
        )
    );
}

#[test]
fn is_digest_checks_length_and_hex() {
    assert!(is_digest(&"a".repeat(64)));
    assert!(is_digest(&"0F".repeat(32)));
    assert!(!is_digest(&"a".repeat(63)));
    assert!(!is_digest(&"g".repeat(64)));
    assert!(!is_digest(""));
}

/// A state measured on a PG 18.7 5-node cluster: a
/// switchover node2 -> node1, node1 killed while /sync was V={node2..5},
/// q=4. node2 (the demoted old primary) answers on timeline 2 at
/// 117671168; node3..5 answer on timeline 1 at 0/70383C0 = 117670848,
/// exactly where node2's 00000002.history says timeline 2 began.
fn online_stuck_q() -> Case {
    let s = 117_670_848;
    Case {
        lock: None,
        sync: Some(SyncState {
            leader: "node1".into(),
            ..sync("node2,node3,node4,node5", 4)
        }),
        timeline: tl(2, s),
        readings: vec![
            pos("node2", 2, 117_671_168),
            pos("node3", 1, s),
            pos("node4", 1, s),
            pos("node5", 1, s),
        ],
        voters: eligible(&["node2", "node3", "node4", "node5"]),
        ancestors: BTreeMap::from([(
            "node2".to_string(),
            vec![AncestorEnd {
                timeline: 1,
                switchpoint: s,
            }],
        )]),
        blocked: None,
    }
}

#[test]
fn online_stuck_q_with_prefix_voters_names_one_online_voter() {
    let a = online_stuck_q().run();
    match &a.outcome {
        Outcome::NeedsAcceptance {
            candidate,
            lost,
            risk,
            ..
        } => {
            assert_eq!(candidate, "node2");
            // Equal positions: the tie rule takes the greater name.
            assert_eq!(lost, &["node5"]);
            assert!(risk.named_online);
        }
        other => panic!("{other:?}"),
    }
    let status: Vec<&str> = a.voters.iter().map(|v| v.status.as_str()).collect();
    assert!(
        status[1].starts_with("counted: on timeline 1"),
        "{status:?}"
    );
    assert!(
        status[3].contains("named as given up while online"),
        "{status:?}"
    );
    // Without the history file (unreadable, D6 override) they are not
    // counted and the old answer stands: all three named.
    let mut c = online_stuck_q();
    c.ancestors.clear();
    match c.run().outcome {
        Outcome::NeedsAcceptance { lost, risk, .. } => {
            assert_eq!(lost, ["node3", "node4", "node5"]);
            assert!(!risk.named_online);
        }
        other => panic!("{other:?}"),
    }
    // One byte past the switchpoint: forked off, not counted.
    let mut c = online_stuck_q();
    c.readings[1].lsn += 1;
    match c.run().outcome {
        Outcome::NeedsAcceptance { lost, risk, .. } => {
            assert_eq!(lost, ["node3"]);
            assert!(!risk.named_online);
        }
        other => panic!("{other:?}"),
    }
}

/// Mutation: an assessment that ignores the prefix rule is caught.
#[test]
fn assess_ignoring_the_prefix_rule_is_caught() {
    fn never(_: &WalPosition, _: &[AncestorEnd]) -> bool {
        false
    }
    let a = online_stuck_q().run_with(never);
    assert!(
        !matches!(&a.outcome, Outcome::NeedsAcceptance { lost, risk, .. } if lost == &["node5"] && risk.named_online),
        "the mutant gives the same answer: {:?}",
        a.outcome
    );
}

/// The explain and the vote count the same voters: over the prefix
/// cases, a voter is reported "counted" exactly when `standing` (the
/// vote's rule) counts it, it is in `lost` exactly when it is not, and a
/// grant on that `lost` passes the recovery vote with the same history.
#[test]
fn assess_and_vote_agree_on_which_voters_count() {
    let s = 1000u64;
    let anc = vec![AncestorEnd {
        timeline: 1,
        switchpoint: s,
    }];
    let cases: Vec<(u64, u64)> = vec![(1, s - 1), (1, s), (1, s + 1), (0, s), (2, 900), (2, 1200)];
    for (tl_v, lsn_v) in cases {
        for history in [true, false] {
            let mut c = Case {
                lock: None,
                sync: Some(sync("node2,node3,node4", 2)),
                timeline: tl(2, s),
                readings: vec![
                    pos("node2", 2, 1200),
                    pos("node3", 2, 1100),
                    pos("node4", tl_v, lsn_v),
                ],
                voters: eligible(&["node2", "node3", "node4"]),
                ancestors: BTreeMap::new(),
                blocked: None,
            };
            if history {
                c.ancestors.insert("node2".into(), anc.clone());
            }
            let used: &[AncestorEnd] = if history { &anc } else { &[] };
            let voters: Names = ["node2", "node3", "node4"]
                .iter()
                .map(|v| v.to_string())
                .collect();
            let counts = standing(
                &c.readings[0],
                &voters,
                &c.readings[2],
                used,
                holds_a_prefix,
            ) == Standing::Counts;
            let a = c.run();
            let label = format!("node4 tl {tl_v} lsn {lsn_v} history {history}");
            let status = &a.voters[2].status;
            assert_eq!(status.starts_with("counted"), counts, "{label}: {status}");
            let vote = decide(
                &c.readings[0],
                &voters,
                2,
                &c.readings,
                used,
                holds_a_prefix,
            );
            match (&a.outcome, &vote) {
                (Outcome::WillHeal { .. }, VoteDecision::Granted { .. }) => {
                    assert!(counts, "{label}")
                }
                (Outcome::NeedsAcceptance { lost, .. }, VoteDecision::Refused(_)) => {
                    assert_eq!(lost.contains(&"node4".to_string()), !counts, "{label}");
                    let lost: Names = lost.iter().cloned().collect();
                    assert!(
                        matches!(
                            recovery_decide(
                                &c.readings[0],
                                &voters,
                                &lost,
                                &c.readings,
                                used,
                                holds_a_prefix
                            ),
                            VoteDecision::Granted { .. }
                        ),
                        "{label}: the grant must pass the recovery vote"
                    );
                }
                (o, v) => panic!("{label}: explain {o:?} vs vote {v:?}"),
            }
        }
    }
}
