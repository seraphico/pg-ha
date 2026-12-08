//! The gate of the former-leader re-campaign (S6 (8)): `/sync` and
//! `/timeline` rules, the `synchronous_commit` check, and the mutation
//! checks. The live vote is in `quorum_vote_tests.rs` and `quorum/tests.rs`.
use super::*;
use crate::cluster::{PendingPromote, SyncKind};
use crate::ha::helpers::OwnEligibility;
use crate::ha::lineage::Ineligible;
use crate::ha::recampaign::{
    GateRule, recampaign_gate, recampaign_state, synchronous_commit_is_off, writer_proof,
};
fn sync(leader: &str, voters: Option<&str>, q: u32, kind: SyncKind) -> SyncState {
    SyncState {
        leader: leader.into(),
        sync_standby: voters.map(Into::into),
        quorum: q,
        kind,
    }
}
/// A record of timeline 2 confirmed by `primary`, with an optional pending
/// promote `(node, base timeline)`.
fn record_on(primary: &str, pending: Option<(&str, u64)>) -> ClusterTimeline {
    ClusterTimeline::Record {
        record: TimelineRecord {
            primary: primary.into(),
            pending: pending.map(|(node, base)| PendingPromote {
                node: node.into(),
                base_timeline: base,
                base_begin: 0,
                generation: 0,
                postmaster_start: None,
            }),
            ..test_record(2)
        },
        version: 1,
    }
}
fn record(primary: &str, pending: Option<&str>) -> ClusterTimeline {
    record_on(primary, pending.map(|n| (n, 2)))
}
fn state(s: &SyncState, mode: SynchronousMode) -> bool {
    recampaign_state(Some(s), mode, "x", true)
}
#[test]
fn r1_names_the_former_leader_of_a_window_nobody_can_win() {
    use SynchronousMode::{Async, Quorum, Sync};
    let q = SyncKind::Quorum;
    // q = |V| and q > |V|, and the empty V of the operations guide.
    assert!(state(&sync("x", Some("a,b"), 2, q), Quorum));
    assert!(state(&sync("x", Some("a,b"), 3, q), Quorum));
    assert!(state(&sync("x", Some("a"), 1, q), Quorum));
    assert!(state(&sync("x", Some(""), 0, q), Quorum));
    assert!(state(&sync("x", None, 0, q), Quorum));
    // the name is compared without case and trimmed
    assert!(state(&sync(" X ", Some("a,b"), 2, q), Quorum));
    // not yet a window: the normal vote can still be won
    assert!(!state(&sync("x", Some("a,b"), 1, q), Quorum));
    assert!(!state(&sync("x", Some("a,b,c"), 2, q), Quorum));
    // another node leads /sync, or nobody
    assert!(!state(&sync("y", Some("a,b"), 2, q), Quorum));
    assert!(!state(&sync("", Some("a,b"), 2, q), Quorum));
    // the leader among the voters is an abnormal /sync: fail closed
    assert!(!state(&sync("x", Some("x,a"), 2, q), Quorum));
    assert!(!state(&sync("x", Some("a,X"), 2, q), Quorum));
    // Priority semantics: the field means something else
    assert!(!state(
        &sync("x", Some("a,b"), 2, SyncKind::Priority),
        Quorum
    ));
    assert!(!state(&sync("x", Some("a,b"), 2, SyncKind::Priority), Sync));
    // async mode: only while /sync still names voters (leaving quorum)
    assert!(state(&sync("x", Some("a,b"), 2, q), Async));
    assert!(!state(&sync("x", Some(""), 0, q), Async));
    assert!(!state(&sync("x", None, 0, q), Async));
    // no /sync at all
    assert!(!recampaign_state(None, Quorum, "x", true));
}
#[test]
fn r2_the_timeline_record_names_the_writer() {
    let proof = |t: &ClusterTimeline, created: Option<&str>| writer_proof(t, created, "x");
    assert!(proof(&record("x", None), None));
    assert!(proof(&record("X", None), None));
    // another node confirmed it, or has a promote pending
    assert!(!proof(&record("y", None), None));
    assert!(!proof(&record("x", Some("y")), None));
    assert!(!proof(&record("x", Some("y")), Some("y")));
    // own promote created the latest timeline, whoever confirmed the one before
    assert!(proof(&record("y", Some("x")), Some("x")));
    assert!(proof(&record("", Some("x")), Some("X")));
    // own promote pending, not (yet) created, planned on the timeline it
    // confirmed itself: still the last writer
    assert!(proof(&record_on("x", Some(("x", 2))), None));
    // own promote pending, not created, planned on a timeline another node
    // created after this node's confirm (that node wrote on it): no
    assert!(!proof(&record_on("x", Some(("x", 3))), None));
    assert!(!proof(&record_on("y", Some(("x", 2))), None));
    // old format writes: fails closed
    assert!(!proof(&record("", None), None));
    assert!(!proof(&ClusterTimeline::Absent, None));
    assert!(!proof(
        &ClusterTimeline::Legacy {
            value: 2,
            version: 1
        },
        None
    ));
    assert!(!proof(&ClusterTimeline::Unreadable { version: 1 }, None));
}
fn why() -> Ineligible {
    Ineligible::NoEvidence
}
/// (label, `/sync`, `/timeline`, eligibility, opens)
fn gate_table() -> Vec<(
    &'static str,
    SyncState,
    ClusterTimeline,
    OwnEligibility,
    bool,
)> {
    let q = SyncKind::Quorum;
    let ok_sync = || sync("x", Some("a,b"), 2, q);
    vec![
        (
            "the soak shape",
            ok_sync(),
            record("x", None),
            OwnEligibility::Eligible,
            true,
        ),
        (
            "another node confirmed the latest timeline",
            ok_sync(),
            record("y", None),
            OwnEligibility::Eligible,
            false,
        ),
        (
            "another node's promote is pending",
            ok_sync(),
            record("x", Some("y")),
            OwnEligibility::Eligible,
            false,
        ),
        (
            "a late write left /sync naming a fenced leader",
            sync("x", Some("a,b"), 2, q),
            record("y", None),
            OwnEligibility::Eligible,
            false,
        ),
        (
            "the leader is also a voter",
            sync("x", Some("x,a"), 2, q),
            record("x", None),
            OwnEligibility::Eligible,
            false,
        ),
        (
            "the timeline check was overridden",
            ok_sync(),
            record("x", None),
            OwnEligibility::Override(why()),
            false,
        ),
        (
            "the override is ignored",
            ok_sync(),
            record("x", None),
            OwnEligibility::OverrideIgnored {
                why: why(),
                eligible: "y".into(),
            },
            false,
        ),
        (
            "not on the latest timeline",
            ok_sync(),
            record("x", None),
            OwnEligibility::Ineligible(why()),
            false,
        ),
    ]
}
fn open(rule: GateRule, row: &(&str, SyncState, ClusterTimeline, OwnEligibility, bool)) -> bool {
    recampaign_gate(
        rule,
        Some(&row.1),
        SynchronousMode::Quorum,
        &row.2,
        None,
        &row.3,
        "x",
    )
}
#[test]
fn the_gate_opens_only_for_the_proven_writer() {
    for row in gate_table() {
        assert_eq!(open(GateRule::REAL, &row), row.4, "{}", row.0);
    }
}
/// Each mutation of the gate opens a row the real rule keeps closed.
#[test]
fn gate_mutations_are_caught() {
    let mutants: [(&str, GateRule); 3] = [
        (
            "no writer proof",
            GateRule {
                writer_proof: false,
                ..GateRule::REAL
            },
        ),
        (
            "a leader that is a voter is accepted",
            GateRule {
                leader_outside_voters: false,
                ..GateRule::REAL
            },
        ),
        (
            "an overridden timeline check is accepted",
            GateRule {
                strict_eligibility: false,
                ..GateRule::REAL
            },
        ),
    ];
    for (what, m) in mutants {
        let caught = gate_table().iter().any(|row| open(m, row) != row.4);
        assert!(caught, "mutation not caught: {what}");
    }
}
fn params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}
#[test]
fn synchronous_commit_off_is_detected_from_local_information() {
    let none = params(&[]);
    assert!(!synchronous_commit_is_off(&none, None));
    for v in ["off", "OFF", "'off'", "\"off\"", " false ", "no", "0"] {
        assert!(
            synchronous_commit_is_off(&params(&[("synchronous_commit", v)]), None),
            "{v}"
        );
    }
    for v in ["on", "remote_write", "remote_apply", "local"] {
        assert!(
            !synchronous_commit_is_off(&params(&[("synchronous_commit", v)]), None),
            "{v}"
        );
    }
    // the dynamic /config value wins, either way
    let off = params(&[("synchronous_commit", "off")]);
    let on = params(&[("synchronous_commit", "on")]);
    assert!(!synchronous_commit_is_off(&off, Some(&on)));
    assert!(synchronous_commit_is_off(&on, Some(&off)));
    // a dynamic section without the key leaves the local one
    assert!(synchronous_commit_is_off(&off, Some(&none)));
}
