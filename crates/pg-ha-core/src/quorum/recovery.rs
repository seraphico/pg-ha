//! The read-only assessment behind `GET /recovery` and
//! `pg-ha-ctl recover` (design 7.2, 7.6), and the digest the operator
//! confirms with.
//!
//! Pure: the caller (`ha::commands`) reads the voters' live positions with
//! `GET /wal` (never `POST /vote`, which fences a voter) and passes them in.
//! The function never decides safety for the election: the candidate's HA
//! loop applies [`super::recovery_vote_decision`] again with fresh votes. Its
//! job is to tell the operator, from the same rule, whether there is anything
//! to accept at all, and if so exactly what.
//!
//! The order of the answers:
//!
//! | State | Outcome | `pg-ha-ctl` exit |
//! |---|---|---|
//! | lock held, or `/sync` is not a quorum one with voters | `NothingToDo` | 0 |
//! | pause, `/config` unresolved, shutdown (caller's `blocked`) | `Blocked` | 4 |
//! | a node answers `in_recovery = false` | `Blocked` | 4 |
//! | no voter may campaign | `Blocked` | 4 |
//! | the normal vote passes for the best candidate | `WillHeal` | 3 |
//! | every voter answers, the vote fails (`q >= |V|`) | `NeedsAcceptance` naming the lowest ONLINE voter (`risk.named_online`) | 4 |
//! | every voter answers, `q < |V|`, a voter ahead or no one to name | `Blocked` | 4 |
//! | the recovery rule refuses (a voter ahead that may not campaign) | `Blocked` | 4 |
//! | otherwise | `NeedsAcceptance` with the digest | 4 |
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{
    AncestorEnd, Names, PrefixTest, Standing, VoteDecision, VoteRefusal, WalPosition, decide,
    holds_a_prefix, recovery_decide, standing,
};
use crate::cluster::{ClusterTimeline, RecoverySnapshot, SyncKind, SyncState};

/// May this voter be the recovery candidate?
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Campaign {
    /// It may campaign today (D6 eligible, failover allowed, running).
    Eligible,
    /// Only by abandoning the newer recorded history (D6 `Behind`): the grant
    /// then carries `timeline_loss`.
    TimelineLoss(String),
    /// Never (nofailover, priority 0, not running, other D6 refusals).
    No(String),
}

/// What the caller knows about one voter besides its live reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoterInfo {
    pub campaign: Campaign,
    pub failover_priority: u32,
}

/// Everything [`assess`] looks at.
#[derive(Debug, Clone)]
pub struct Inputs<'a> {
    /// Current leader lock holder.
    pub lock_holder: Option<&'a str>,
    pub sync: Option<&'a SyncState>,
    pub timeline: &'a ClusterTimeline,
    /// Live `GET /wal` answers, the serving node's own reading included.
    pub readings: &'a [WalPosition],
    /// Voters that gave no answer, with the reason (lower-cased names).
    pub unreachable: &'a BTreeMap<String, String>,
    /// Per voter in `/sync` (lower-cased names).
    pub voters: &'a BTreeMap<String, VoterInfo>,
    /// Each answering node's own history file for the timeline it reports
    /// (lower-cased names): the serving node's from its pg_wal, a peer's from
    /// its `GET /wal` answer. The candidate's entry is exactly what its own
    /// vote uses for the prefix rule, so the explain does not depend on
    /// which node serves it. A missing entry: the plain rule (fail closed).
    pub ancestors: &'a BTreeMap<String, Vec<AncestorEnd>>,
    /// A condition of the serving node that stops every recovery (pause,
    /// unresolved `/config`, shutdown).
    pub blocked: Option<String>,
}

/// The loss an acceptance may cause.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Risk {
    /// Commits held only by the named voters may exist (`k >= |V| - q`).
    /// False means nothing acknowledged under quorum can be lost.
    pub possible: bool,
    /// The candidate is on the recorded timeline at or past its begin, so
    /// everything acknowledged before that timeline began is on it.
    pub pre_timeline_safe: bool,
    /// The candidate is below the recorded timeline: the newer history is
    /// abandoned.
    pub timeline_loss: bool,
    /// The only voter(s) named are ONLINE ones: every voter answers, `q >=
    /// |V|` and the vote can never pass. The named voter answers on the
    /// candidate's timeline and is not ahead (the vote checks that again), so
    /// no acknowledged commit that a voter holds is given up; what the grant
    /// gives away is only the voter's place in the new synchronous set.
    #[serde(default)]
    pub named_online: bool,
}

/// The verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    NothingToDo {
        reason: String,
    },
    Blocked {
        reason: String,
    },
    WillHeal {
        candidate: String,
        reason: String,
    },
    NeedsAcceptance {
        candidate: String,
        lost: Vec<String>,
        risk: Risk,
        digest: String,
    },
}

impl Outcome {
    /// `pg-ha-ctl recover` exit code: 0 nothing to do, 3 will heal by
    /// itself, 4 refused or needs acceptance.
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::NothingToDo { .. } => 0,
            Self::WillHeal { .. } => 3,
            Self::Blocked { .. } | Self::NeedsAcceptance { .. } => 4,
        }
    }
}

/// One voter as the explain shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoterReport {
    pub name: String,
    pub timeline: Option<u64>,
    pub lsn: Option<u64>,
    /// What this voter is for the decision.
    pub status: String,
}

/// An existing grant, as the explain shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantView {
    pub candidate: String,
    pub lost: Vec<String>,
    pub expires_in_ms: Option<u64>,
    /// The live `/sync` and `/timeline` still equal the grant's snapshot
    /// (false: the grant is ignored and only waits for its TTL).
    pub current: bool,
}

/// [`assess`]'s answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assessment {
    #[serde(flatten)]
    pub outcome: Outcome,
    pub voters: Vec<VoterReport>,
    pub quorum: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant: Option<GrantView>,
}

/// The digest an operator confirms: SHA-256 over canonical JSON of the
/// snapshot, the candidate, the named voters and the loss classes. LSNs are
/// deliberately left out (they move while standbys replay; the vote reads
/// them again).
pub fn digest(
    snapshot: &RecoverySnapshot,
    candidate: &str,
    lost: &[String],
    risk: &Risk,
) -> String {
    // Fields in alphabetical order; serde writes them in declaration order.
    #[derive(Serialize)]
    struct Canonical<'a> {
        candidate: String,
        lost: Vec<String>,
        named_online: bool,
        possible: bool,
        pre_timeline_safe: bool,
        quorum: u32,
        sync_leader: &'a str,
        timeline: Option<(u64, u64)>,
        timeline_loss: bool,
        timeline_version: Option<u64>,
        voters: Vec<String>,
    }
    let mut lost: Vec<String> = lost.iter().map(|n| n.to_ascii_lowercase()).collect();
    lost.sort();
    lost.dedup();
    let mut voters = snapshot.voters.clone();
    voters.sort();
    let canonical = Canonical {
        candidate: candidate.to_ascii_lowercase(),
        lost,
        named_online: risk.named_online,
        possible: risk.possible,
        pre_timeline_safe: risk.pre_timeline_safe,
        quorum: snapshot.quorum,
        sync_leader: &snapshot.sync_leader,
        timeline: snapshot.timeline.map(|t| (t.timeline, t.begin)),
        timeline_loss: risk.timeline_loss,
        timeline_version: snapshot.timeline_version,
        voters,
    };
    let bytes = serde_json::to_vec(&canonical).expect("plain data serializes");
    let hash = ring::digest::digest(&ring::digest::SHA256, &bytes);
    hash.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Is `digest` a well-formed digest (64 hex characters)?
pub fn is_digest(digest: &str) -> bool {
    digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())
}

fn refusal_reason(cname: &str, why: VoteRefusal) -> String {
    match why {
        VoteRefusal::BehindPeer { peer } | VoteRefusal::HigherTimeline { peer } => format!(
            "voter {peer} is ahead of the best candidate {cname} but may not campaign; promoting {cname} would discard WAL that is still reachable"
        ),
        other => format!("the recovery vote would refuse {cname}: {other:?}"),
    }
}

fn quorum_sync(sync: Option<&SyncState>) -> Option<&SyncState> {
    sync.filter(|s| s.kind == SyncKind::Quorum && !s.sync_standby_names().is_empty())
}

/// The assessment (module docs for the order).
pub fn assess(input: &Inputs<'_>) -> Assessment {
    assess_with(input, holds_a_prefix)
}

/// [`assess`] with the older-timeline test as a parameter: the vote's own
/// rule in production; mutated versions in the tests. Every count below goes
/// through [`standing`] / [`decide`] / [`recovery_decide`] with it, so the
/// explain counts exactly the voters the vote counts.
pub(crate) fn assess_with(input: &Inputs<'_>, prefix: PrefixTest) -> Assessment {
    let done = |outcome: Outcome, voters: Vec<VoterReport>, quorum: Option<u32>| Assessment {
        outcome,
        voters,
        quorum,
        grant: None,
    };
    if let Some(holder) = input.lock_holder {
        return done(
            Outcome::NothingToDo {
                reason: format!("the leader lock is held by {holder}"),
            },
            Vec::new(),
            None,
        );
    }
    let Some(sync) = quorum_sync(input.sync) else {
        return done(
            Outcome::NothingToDo {
                reason: "/sync is not a quorum one with voters: quorum recovery does not apply"
                    .into(),
            },
            Vec::new(),
            None,
        );
    };
    let voters: Names = sync
        .sync_standby_names()
        .into_iter()
        .map(str::to_ascii_lowercase)
        .collect();
    let q = sync.quorum;
    let reading = |name: &str| {
        input
            .readings
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(name))
    };
    let info = |name: &str| input.voters.get(name);
    let reports = |candidate: Option<&WalPosition>,
                   ancestors: &[AncestorEnd]|
     -> Vec<VoterReport> {
        voters
            .iter()
            .map(|v| {
                let r = reading(v);
                let mut status = match (r, candidate) {
                    (None, _) => format!(
                        "unreachable: {}",
                        input
                            .unreachable
                            .get(v)
                            .map(String::as_str)
                            .unwrap_or("no member record with an API address")
                    ),
                    (Some(p), _) if !p.in_recovery => "writable primary".to_string(),
                    (Some(p), Some(c)) if p.name.eq_ignore_ascii_case(&c.name) => {
                        "candidate".to_string()
                    }
                    (Some(p), Some(c)) if p.timeline < c.timeline => {
                        // The vote's own rule (`standing`): counted when its
                        // WAL is a prefix of the candidate's.
                        if standing(c, &voters, p, ancestors, prefix) == Standing::Counts {
                            format!(
                                "counted: on timeline {} below the candidate's {}, at or before the point where the candidate's history left it",
                                p.timeline, c.timeline
                            )
                        } else {
                            format!(
                                "on timeline {} below the candidate's {}: not counted",
                                p.timeline, c.timeline
                            )
                        }
                    }
                    (Some(p), Some(c)) if p.timeline > c.timeline || p.lsn > c.lsn => {
                        "ahead of the candidate".to_string()
                    }
                    (Some(_), Some(_)) => "counted".to_string(),
                    (Some(_), None) => "answered".to_string(),
                };
                match info(v).map(|i| &i.campaign) {
                    Some(Campaign::No(why)) => {
                        status.push_str(&format!("; may not campaign: {why}"))
                    }
                    Some(Campaign::TimelineLoss(why)) => status.push_str(&format!(
                        "; may campaign only by abandoning newer history: {why}"
                    )),
                    _ => {}
                }
                VoterReport {
                    name: v.clone(),
                    timeline: r.map(|p| p.timeline),
                    lsn: r.map(|p| p.lsn),
                    status,
                }
            })
            .collect()
    };
    if let Some(why) = &input.blocked {
        return done(
            Outcome::Blocked {
                reason: why.clone(),
            },
            reports(None, &[]),
            Some(q),
        );
    }
    if let Some(p) = input.readings.iter().find(|p| !p.in_recovery) {
        return done(
            Outcome::Blocked {
                reason: format!(
                    "node {} is a writable primary without the leader lock; it must be stopped or take the lock, nothing is accepted while it runs",
                    p.name
                ),
            },
            reports(None, &[]),
            Some(q),
        );
    }
    // The candidate: the best answering voter that may campaign; one that
    // abandons history only when no voter may campaign without that.
    let pick = |want_loss: bool| {
        voters
            .iter()
            .filter_map(|v| {
                let i = info(v)?;
                let ok = match i.campaign {
                    Campaign::Eligible => !want_loss,
                    Campaign::TimelineLoss(_) => want_loss,
                    Campaign::No(_) => false,
                };
                ok.then(|| reading(v).map(|p| (p, i.failover_priority)))
                    .flatten()
            })
            .max_by(|(a, pa), (b, pb)| {
                (a.timeline, a.lsn, *pa)
                    .cmp(&(b.timeline, b.lsn, *pb))
                    .then_with(|| b.name.cmp(&a.name))
            })
            .map(|(p, _)| p.clone())
    };
    let (candidate, timeline_loss) = match pick(false) {
        Some(c) => (c, false),
        None => match pick(true) {
            Some(c) => (c, true),
            None => {
                return done(
                    Outcome::Blocked {
                        reason: "no answering voter may be promoted (see the voters)".into(),
                    },
                    reports(None, &[]),
                    Some(q),
                );
            }
        },
    };
    let cname = candidate.name.to_ascii_lowercase();
    // The vote passes no history to a candidate under the timeline-loss
    // override; neither does this.
    let ancestors = if timeline_loss {
        &[][..]
    } else {
        input
            .ancestors
            .get(&candidate.name.to_ascii_lowercase())
            .map_or(&[][..], Vec::as_slice)
    };
    let report = reports(Some(&candidate), ancestors);
    if let VoteDecision::Granted { votes } = decide(
        &candidate,
        &voters,
        q as usize,
        input.readings,
        ancestors,
        prefix,
    ) {
        return done(
            Outcome::WillHeal {
                candidate: cname.clone(),
                reason: format!(
                    "the normal quorum vote can pass now ({votes} of q={q} votes): {cname} takes the leader lock by itself; nothing to accept"
                ),
            },
            report,
            Some(q),
        );
    }
    // Not counted by the vote's own rule (`standing`, prefix rule included):
    // no answer, or an older timeline the candidate's history does not
    // cover. A voter that refuses is left to the vote check below.
    let mut lost: Names = voters
        .iter()
        .filter(|v| **v != cname)
        .filter(|v| {
            reading(v).is_none_or(|p| {
                standing(&candidate, &voters, p, ancestors, prefix) == Standing::NotCounted
            })
        })
        .cloned()
        .collect();
    // Every other voter answers on the candidate's timeline (or ahead) and
    // the vote still fails. The count `q` can then never be met (`q >= |V|`:
    // the candidate needs `q` OTHER voters), whatever the voters hold: the
    // dead leader is the only one that can relax `q`. The operator may give
    // up one ONLINE voter to get out (a maintainer decision). It is the
    // lowest one, so the claim is the smallest true one: the vote below
    // refuses when any voter is ahead of the candidate, named or not, and a
    // voter level with or behind the candidate holds nothing the candidate
    // lacks.
    let mut named_online = false;
    if lost.is_empty() {
        let stuck = (q as usize) >= voters.len();
        let given_up = voters
            .iter()
            .filter(|v| **v != cname)
            .filter_map(|v| reading(v))
            .min_by(|a, b| {
                (a.timeline, a.lsn)
                    .cmp(&(b.timeline, b.lsn))
                    .then_with(|| b.name.cmp(&a.name))
            })
            .map(|p| p.name.to_ascii_lowercase());
        match given_up.filter(|_| stuck) {
            Some(name) => {
                named_online = true;
                lost.insert(name);
            }
            None => {
                // `q < |V|`: only a voter ahead that may not campaign can
                // refuse the vote (the check below says which); a single
                // voter has nobody to name.
                if let VoteDecision::Refused(why) = recovery_decide(
                    &candidate,
                    &voters,
                    &lost,
                    input.readings,
                    ancestors,
                    prefix,
                ) {
                    return done(
                        Outcome::Blocked {
                            reason: refusal_reason(&cname, why),
                        },
                        report,
                        Some(q),
                    );
                }
                return done(
                    Outcome::Blocked {
                        reason: format!(
                            "the vote fails although every voter answers (q={q} of {} voters) and there is no other voter to name",
                            voters.len()
                        ),
                    },
                    report,
                    Some(q),
                );
            }
        }
    }
    if let VoteDecision::Refused(why) = recovery_decide(
        &candidate,
        &voters,
        &lost,
        input.readings,
        ancestors,
        prefix,
    ) {
        return done(
            Outcome::Blocked {
                reason: refusal_reason(&cname, why),
            },
            report,
            Some(q),
        );
    }
    let k = lost.len();
    let risk = Risk {
        named_online,
        possible: k >= voters.len().saturating_sub(q as usize),
        pre_timeline_safe: input
            .timeline
            .record()
            .is_some_and(|r| r.timeline == candidate.timeline && candidate.lsn >= r.begin),
        timeline_loss,
    };
    let lost: Vec<String> = lost.into_iter().collect();
    let report = if named_online {
        report
            .into_iter()
            .map(|mut r| {
                if lost.contains(&r.name.to_ascii_lowercase()) {
                    r.status.push_str(
                        "; named as given up while online (holds nothing the candidate lacks)",
                    );
                }
                r
            })
            .collect()
    } else {
        report
    };
    let snapshot = RecoverySnapshot::of(sync, input.timeline);
    let digest = digest(&snapshot, &cname, &lost, &risk);
    done(
        Outcome::NeedsAcceptance {
            candidate: cname,
            lost,
            risk,
            digest,
        },
        report,
        Some(q),
    )
}

#[cfg(test)]
mod tests;
