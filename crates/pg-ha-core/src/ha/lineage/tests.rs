use super::*;
use crate::cluster::{Lineage, MemberRole};

const B6: u64 = 0x600;
const B7: u64 = 0x700;

fn id(timeline: u64, begin: u64) -> TimelineId {
    TimelineId { timeline, begin }
}

fn record(timeline: u64, begin: u64, pending: Option<PendingPromote>) -> ClusterTimeline {
    ClusterTimeline::Record {
        record: TimelineRecord {
            timeline,
            begin,
            primary: "p".into(),
            generation: 0,
            pending,
        },
        version: 1,
    }
}

fn pending(node: &str, base: TimelineId, start: &str) -> PendingPromote {
    PendingPromote {
        node: node.into(),
        base_timeline: base.timeline,
        base_begin: base.begin,
        generation: 0,
        postmaster_start: Some(start.into()),
    }
}

/// Member on `tl` (published timeline, begin) whose newest history is
/// `hist` (with WAL).
fn member(name: &str, tl: Option<u64>, tl_begin: Option<u64>, hist: TimelineId) -> Member {
    Member {
        name: name.into(),
        conn_url: String::new(),
        api_url: String::new(),
        state: MemberState::Running,
        role: MemberRole::Replica,
        wal_position: Some(100),
        timeline: tl,
        tags: Default::default(),
        version: None,
        rewind_check: false,
        lineage: Some(Lineage {
            timeline_begin: tl_begin,
            history: Some(HistoryEvidence {
                timeline: hist.timeline,
                begin: hist.begin,
                wal: true,
            }),
            postmaster_start: Some("run1".into()),
            generation: 0,
        }),
        watchdog_failed: false,
        node_id: None,
        quorum_settled: None,
        parameter_overrides: Vec::new(),
    }
}

fn on(name: &str, t: TimelineId) -> Member {
    member(name, Some(t.timeline), Some(t.begin), t)
}

fn known(t: TimelineId) -> Latest {
    Latest::Known {
        id: t,
        generation: 0,
        via: LatestVia::Record,
    }
}

// ── resolve_latest ──

#[test]
fn record_without_pending_is_the_latest() {
    let l = resolve_latest(&record(6, B6, None), &[], None);
    assert_eq!(l, known(id(6, B6)));
}

#[test]
fn pending_promote_seen_by_members_establishes_the_new_timeline() {
    let p = pending("r", id(6, B6), "run1");
    let members = [on("r", id(7, B7)), on("f", id(7, B7)), on("x", id(6, B6))];
    let l = resolve_latest(&record(6, B6, Some(p)), &members, Some(3));
    assert_eq!(
        l,
        Latest::Known {
            id: id(7, B7),
            generation: 0,
            via: LatestVia::PendingCreated { node: "r".into() }
        }
    );
}

#[test]
fn history_file_alone_is_evidence_that_the_timeline_was_created() {
    // PostgreSQL writes the history file before switching: the promoter
    // restarted as a standby still has it.
    let p = pending("r", id(6, B6), "run1");
    let r = member("r", Some(6), Some(B6), id(7, B7));
    let l = resolve_latest(&record(6, B6, Some(p)), &[r], None);
    assert!(matches!(l, Latest::Known { id: i, .. } if i == id(7, B7)));
}

#[test]
fn two_histories_above_the_base_conflict() {
    let p = pending("r", id(6, B6), "run1");
    let members = [on("r", id(7, B7)), on("f", id(7, 0x999))];
    let l = resolve_latest(&record(6, B6, Some(p)), &members, None);
    assert!(matches!(l, Latest::Unknown(UnknownReason::Conflict { .. })));
}

#[test]
fn pending_is_void_after_the_promoter_restarted_without_a_new_timeline() {
    let p = pending("r", id(6, B6), "run0");
    let r = on("r", id(6, B6)); // postmaster_start run1 != run0
    let l = resolve_latest(&record(6, B6, Some(p)), &[r], None);
    assert_eq!(
        l,
        Latest::Known {
            id: id(6, B6),
            generation: 0,
            via: LatestVia::PendingVoid { node: "r".into() }
        }
    );
}

#[test]
fn pending_is_void_while_the_promoter_postgres_is_stopped() {
    let p = pending("r", id(6, B6), "run1");
    let mut r = on("r", id(6, B6));
    r.state = MemberState::Stopped;
    r.timeline = None;
    let l = resolve_latest(&record(6, B6, Some(p)), &[r], None);
    assert!(matches!(
        l,
        Latest::Known {
            via: LatestVia::PendingVoid { .. },
            ..
        }
    ));
}

#[test]
fn pending_stays_unresolved_while_a_promote_may_still_complete() {
    let p = pending("r", id(6, B6), "run1");
    // Same server run, still running: the promote may be in flight.
    let r = on("r", id(6, B6));
    let l = resolve_latest(
        &record(6, B6, Some(p.clone())),
        std::slice::from_ref(&r),
        None,
    );
    assert_eq!(l, Latest::PendingUnresolved { pending: p.clone() });

    // State Unknown (a query failed) is not "stopped".
    let mut unknown = r;
    unknown.state = MemberState::Unknown;
    let l = resolve_latest(&record(6, B6, Some(p.clone())), &[unknown], None);
    assert!(matches!(l, Latest::PendingUnresolved { .. }));

    // Promoter gone: unresolved.
    let l = resolve_latest(&record(6, B6, Some(p)), &[on("x", id(6, B6))], None);
    assert!(matches!(l, Latest::PendingUnresolved { .. }));
}

#[test]
fn override_pending_only_counts_members_of_the_new_generation() {
    // Override by x (behind, on 4) in generation 1; old-generation
    // members on 6 are not evidence that x created anything.
    let mut p = pending("x", id(4, 0x400), "run1");
    p.generation = 1;
    let old = on("old", id(6, B6));
    let x = on("x", id(4, 0x400));
    let l = resolve_latest(&record(6, B6, Some(p.clone())), &[old.clone(), x], None);
    assert!(matches!(l, Latest::PendingUnresolved { .. }));

    let mut x5 = on("x", id(5, 0x450));
    x5.lineage.as_mut().unwrap().generation = 1;
    let l = resolve_latest(&record(6, B6, Some(p)), &[old, x5], None);
    assert_eq!(
        l,
        Latest::Known {
            id: id(5, 0x450),
            generation: 1,
            via: LatestVia::PendingCreated { node: "x".into() }
        }
    );
}

#[test]
fn legacy_key_is_inferred_only_when_every_node_reported() {
    // The 2026-10-26 docker cluster: key 17, histories 14, 14, 13.
    let legacy = ClusterTimeline::Legacy {
        value: 17,
        version: 9,
    };
    let t14 = id(14, 0x404E4B0);
    let members = [
        on("node1", t14),
        on("node3", t14),
        on("node2", id(13, 0x404E398)),
    ];
    assert_eq!(
        resolve_latest(&legacy, &members, Some(3)),
        Latest::Known {
            id: t14,
            generation: 0,
            via: LatestVia::Inferred
        }
    );
    assert!(matches!(
        resolve_latest(&legacy, &members[..2], Some(3)),
        Latest::Unknown(UnknownReason::Incomplete { reported: 2, .. })
    ));
    assert!(matches!(
        resolve_latest(&legacy, &members, None),
        Latest::Unknown(UnknownReason::Incomplete { .. })
    ));
    let mut old = members.to_vec();
    old[2].lineage = None; // older version
    assert!(matches!(
        resolve_latest(&ClusterTimeline::Absent, &old, Some(3)),
        Latest::Unknown(UnknownReason::Incomplete { .. })
    ));
}

#[test]
fn node_count_includes_learners_so_a_learner_cannot_stand_in_for_a_voter() {
    // Two voters (a, b) and a learner (l) make three nodes. b is missing and
    // l is on the newest timeline: counting only voters (two) would call the
    // two reports complete and pick l's timeline without b's evidence.
    let t13 = id(13, 0x13);
    let t14 = id(14, 0x14);
    let reported = [on("a", t13), on("l", t14)];
    assert!(matches!(
        resolve_latest(&ClusterTimeline::Absent, &reported, Some(3)),
        Latest::Unknown(UnknownReason::Incomplete {
            reported: 2,
            nodes: Some(3)
        })
    ));
    // Everyone reported: the learner's timeline counts.
    let all = [on("a", t13), on("b", t13), on("l", t14)];
    assert_eq!(
        resolve_latest(&ClusterTimeline::Absent, &all, Some(3)),
        Latest::Known {
            id: t14,
            generation: 0,
            via: LatestVia::Inferred
        }
    );
}
#[test]
fn legacy_conflicting_histories_or_generations_are_unknown() {
    let members = [on("a", id(14, 1)), on("b", id(14, 2))];
    assert!(matches!(
        resolve_latest(&ClusterTimeline::Absent, &members, Some(2)),
        Latest::Unknown(UnknownReason::Conflict { .. })
    ));
    let mut members = [on("a", id(14, 1)), on("b", id(14, 1))];
    members[1].lineage.as_mut().unwrap().generation = 1;
    assert!(matches!(
        resolve_latest(&ClusterTimeline::Absent, &members, Some(2)),
        Latest::Unknown(UnknownReason::MixedGenerations)
    ));
}

// ── eligibility ──

#[test]
fn member_on_the_latest_timeline_is_eligible_marked_or_not() {
    let l = known(id(6, B6));
    assert_eq!(eligibility(&on("a", id(6, B6)), &l), Ok(()));
    let mut marked = on("a", id(6, B6));
    marked.rewind_check = true;
    assert_eq!(eligibility(&marked, &l), Ok(()));
}

#[test]
fn behind_member_is_not_eligible_even_without_a_marker() {
    let l = known(id(6, B6));
    assert_eq!(
        eligibility(&on("a", id(5, 0x500)), &l),
        Err(Ineligible::Behind {
            own: Some(5),
            latest: id(6, B6)
        })
    );
}

#[test]
fn fetched_history_without_wal_does_not_make_a_member_eligible() {
    // A diverged node fetched 6.history while trying to follow.
    let mut m = member("d", Some(5), Some(0x500), id(6, B6));
    m.lineage.as_mut().unwrap().history.as_mut().unwrap().wal = false;
    assert!(matches!(
        eligibility(&m, &known(id(6, B6))),
        Err(Ineligible::Behind { .. })
    ));
}

#[test]
fn wal_on_the_latest_history_counts_with_a_lagging_checkpoint_timeline() {
    // Primary fenced before its first checkpoint on 6.
    let m = member("p", Some(5), Some(0x500), id(6, B6));
    assert_eq!(eligibility(&m, &known(id(6, B6))), Ok(()));
}

#[test]
fn same_number_with_another_begin_is_a_different_history() {
    let l = known(id(11, 0x1100));
    let m = on("a", id(11, 0x2200));
    assert!(matches!(
        eligibility(&m, &l),
        Err(Ineligible::DifferentHistory { .. })
    ));
}

#[test]
fn unrecorded_newer_history_is_not_eligible() {
    let m = member("a", Some(6), Some(B6), id(7, B7));
    assert!(matches!(
        eligibility(&m, &known(id(6, B6))),
        Err(Ineligible::UnrecordedNewer { .. })
    ));
}

#[test]
fn missing_begin_or_lineage_is_no_evidence() {
    let l = known(id(6, B6));
    let mut m = on("a", id(6, B6));
    m.lineage.as_mut().unwrap().timeline_begin = None;
    m.lineage.as_mut().unwrap().history.as_mut().unwrap().wal = false;
    assert_eq!(eligibility(&m, &l), Err(Ineligible::NoEvidence));
    m.lineage = None;
    assert_eq!(eligibility(&m, &l), Err(Ineligible::NoEvidence));
}

#[test]
fn older_generation_is_never_eligible() {
    let l = Latest::Known {
        id: id(6, B6),
        generation: 1,
        via: LatestVia::Record,
    };
    assert_eq!(
        eligibility(&on("a", id(6, B6)), &l),
        Err(Ineligible::Generation { own: 0, cluster: 1 })
    );
}

#[test]
fn unresolved_pending_admits_only_the_promoter() {
    let l = Latest::PendingUnresolved {
        pending: pending("r", id(6, B6), "run1"),
    };
    assert_eq!(eligibility(&on("r", id(6, B6)), &l), Ok(()));
    assert!(matches!(
        eligibility(&on("x", id(6, B6)), &l),
        Err(Ineligible::Pending { .. })
    ));
    assert!(matches!(
        eligibility(
            &on("x", id(6, B6)),
            &Latest::Unknown(UnknownReason::MixedGenerations)
        ),
        Err(Ineligible::LatestUnknown(_))
    ));
}

// ── promote planning, confirmation, Hold ──

fn local(t: TimelineId) -> HistoryEvidence {
    HistoryEvidence {
        timeline: t.timeline,
        begin: t.begin,
        wal: true,
    }
}

#[test]
fn promote_from_the_latest_records_it_as_the_base() {
    let p = plan_promote("r", &known(id(6, B6)), 0, local(id(6, B6)), false, None).unwrap();
    assert_eq!(
        (p.node.as_str(), p.base(), p.generation),
        ("r", id(6, B6), 0)
    );
}

#[test]
fn promote_with_another_newest_history_is_refused() {
    // Would reuse a timeline number (I1).
    for l in [id(5, 0x500), id(7, B7), id(6, 0x999)] {
        assert!(plan_promote("r", &known(id(6, B6)), 0, local(l), false, None).is_err());
    }
}

#[test]
fn promoter_retries_its_own_unresolved_pending() {
    let p = pending("r", id(6, B6), "run1");
    let l = Latest::PendingUnresolved { pending: p };
    let again = plan_promote("r", &l, 0, local(id(7, B7)), false, None).unwrap();
    assert_eq!(again.base(), id(7, B7));
    assert!(plan_promote("x", &l, 0, local(id(6, B6)), false, None).is_err());
    assert!(
        plan_promote(
            "r",
            &Latest::Unknown(UnknownReason::MixedGenerations),
            0,
            local(id(6, B6)),
            false,
            None
        )
        .is_err()
    );
}

#[test]
fn override_promote_starts_a_new_generation_from_local_history() {
    let p = plan_promote(
        "x",
        &Latest::Unknown(UnknownReason::MixedGenerations),
        2,
        local(id(4, 0x400)),
        true,
        Some("run1".into()),
    )
    .unwrap();
    assert_eq!((p.base(), p.generation), (id(4, 0x400), 3));
}

#[test]
fn confirmed_record_requires_a_timeline_above_the_base() {
    let p = pending("r", id(6, B6), "run1");
    let r = confirmed_record("r", &p, id(7, B7)).unwrap();
    assert_eq!(
        (r.id(), r.pending.is_none(), r.primary.as_str()),
        (id(7, B7), true, "r")
    );
    assert!(confirmed_record("r", &p, id(6, B6)).is_err());
}

#[test]
fn hold_writes_missing_legacy_or_lower_records() {
    for tl in [
        ClusterTimeline::Absent,
        ClusterTimeline::Legacy {
            value: 17,
            version: 1,
        },
        ClusterTimeline::Unreadable { version: 1 },
        record(5, 0x500, None),
    ] {
        assert!(matches!(
            hold_action("r", &tl, &[], None, id(6, B6), 0),
            HoldAction::Write(_)
        ));
    }
    assert_eq!(
        hold_action("r", &record(6, B6, None), &[], None, id(6, B6), 0),
        HoldAction::UpToDate
    );
}

#[test]
fn hold_clears_its_own_pending_and_a_resolved_one() {
    let own = record(6, B6, Some(pending("r", id(6, B6), "run1")));
    assert!(matches!(
        hold_action("r", &own, &[], None, id(7, B7), 0),
        HoldAction::Write(_)
    ));
    // Another node's void pending.
    let mut x = on("x", id(6, B6));
    x.state = MemberState::Stopped;
    let other = record(6, B6, Some(pending("x", id(6, B6), "run1")));
    assert!(matches!(
        hold_action("r", &other, &[x], None, id(7, B7), 0),
        HoldAction::Write(_)
    ));
}

#[test]
fn hold_never_lowers_or_overwrites_another_history() {
    assert!(matches!(
        hold_action("r", &record(7, B7, None), &[], None, id(6, B6), 0),
        HoldAction::Conflict(_)
    ));
    assert!(matches!(
        hold_action("r", &record(6, 0x999, None), &[], None, id(6, B6), 0),
        HoldAction::Conflict(_)
    ));
    let unresolved = record(6, B6, Some(pending("x", id(6, B6), "run1")));
    assert!(matches!(
        hold_action("r", &unresolved, &[on("x", id(6, B6))], None, id(6, B6), 0),
        HoldAction::Conflict(_)
    ));
    let mut gen1 = record(6, B6, None);
    if let ClusterTimeline::Record { record, .. } = &mut gen1 {
        record.generation = 1;
    }
    assert!(matches!(
        hold_action("r", &gen1, &[], None, id(6, B6), 0),
        HoldAction::Conflict(_)
    ));
    // A primary in a newer generation without its own override pending.
    assert!(matches!(
        hold_action("r", &record(6, B6, None), &[], None, id(7, B7), 1),
        HoldAction::Conflict(_)
    ));
}

#[test]
fn hold_does_not_record_an_override_without_the_new_generation_on_disk() {
    let mut p = pending("x", id(4, 0x400), "run1");
    p.generation = 1;
    let tl = record(6, B6, Some(p));
    assert!(matches!(
        hold_action("x", &tl, &[], None, id(5, 0x450), 0),
        HoldAction::Conflict(_)
    ));
}

#[test]
fn hold_completes_its_own_override() {
    let mut p = pending("x", id(4, 0x400), "run1");
    p.generation = 1;
    let tl = record(6, B6, Some(p));
    assert_eq!(
        hold_action("x", &tl, &[], None, id(5, 0x450), 1),
        HoldAction::Write(TimelineRecord {
            timeline: 5,
            begin: 0x450,
            primary: "x".into(),
            generation: 1,
            pending: None,
        })
    );
}

#[test]
fn legacy_values_parse_as_upper_bounds_not_identities() {
    assert_eq!(
        ClusterTimeline::parse(" 17\n", 4),
        ClusterTimeline::Legacy {
            value: 17,
            version: 4
        }
    );
    assert_eq!(
        ClusterTimeline::parse("junk", 4),
        ClusterTimeline::Unreadable { version: 4 }
    );
    let r = TimelineRecord {
        timeline: 6,
        begin: B6,
        primary: "p".into(),
        generation: 0,
        pending: Some(pending("r", id(6, B6), "run1")),
    };
    let json = serde_json::to_string(&r).unwrap();
    assert_eq!(
        ClusterTimeline::parse(&json, 2),
        ClusterTimeline::Record {
            record: r,
            version: 2
        }
    );
}
