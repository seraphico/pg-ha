//! D6: which timeline is the latest, and who may campaign on it.
//!
//! Invariants (docs/invariants.md 1a "D6"):
//! - I1: each timeline number pg-ha manages names one history.
//! - I2: `/timeline` records the identity (number + begin LSN) of the latest
//!   confirmed timeline, plus a `pending` promote while one may be creating a
//!   newer timeline. Every timeline that exists is at or below the record, or
//!   is the one that pending promote created.
//! - I3: only a node on the latest timeline may campaign, marked or not.
//!
//! I1 follows: a node on the latest timeline L has L as its newest history
//! file, so PostgreSQL names its next timeline L + 1, which no node has while
//! no promote is pending.
//!
//! Every function here is pure and uses only what members published, so all
//! nodes reach the same verdict about the same member (A9).

use crate::cluster::{
    ClusterTimeline, HistoryEvidence, Member, MemberState, PendingPromote, TimelineId,
    TimelineRecord,
};

/// How the latest timeline was established.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LatestVia {
    /// The record, no promote pending.
    Record,
    /// A pending promote by `node` created it (members publish it).
    PendingCreated { node: String },
    /// The pending promote by `node` cannot have created a timeline.
    PendingVoid { node: String },
    /// No current-format record; every node published its newest history.
    Inferred,
}

/// Why the latest timeline cannot be established.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UnknownReason {
    /// Two members publish different histories for the newest timeline.
    Conflict { a: TimelineId, b: TimelineId },
    /// No current-format record and not every node published evidence.
    Incomplete {
        reported: usize,
        voters: Option<usize>,
    },
    /// No current-format record and members are in different generations.
    MixedGenerations,
}

/// The latest timeline (I2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Latest {
    Known {
        id: TimelineId,
        generation: u64,
        via: LatestVia,
    },
    /// `node`'s promote may have created a newer timeline and nobody
    /// publishes it: only `node` may campaign.
    PendingUnresolved { pending: PendingPromote },
    /// Nobody may campaign until this changes or an operator acts.
    Unknown(UnknownReason),
}

impl std::fmt::Display for TimelineId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "timeline {} (begins at {})",
            self.timeline,
            crate::postgresql::format_lsn(self.begin)
        )
    }
}

impl std::fmt::Display for UnknownReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict { a, b } => write!(
                f,
                "members publish two different histories for the newest timeline: {a} and {b}"
            ),
            Self::Incomplete { reported, voters } => match voters {
                Some(v) => write!(
                    f,
                    "no /timeline record and only {reported} of {v} nodes published their timeline history"
                ),
                None => write!(f, "no /timeline record and the number of nodes is unknown"),
            },
            Self::MixedGenerations => write!(
                f,
                "no /timeline record and members are in different history generations"
            ),
        }
    }
}

fn history_of(m: &Member) -> Option<&HistoryEvidence> {
    m.lineage.as_ref().and_then(|l| l.history.as_ref())
}

/// The latest timeline from the record and what members published.
pub(crate) fn resolve_latest(
    timeline: &ClusterTimeline,
    members: &[Member],
    voters: Option<usize>,
) -> Latest {
    match timeline {
        ClusterTimeline::Record { record, .. } => match &record.pending {
            None => Latest::Known {
                id: record.id(),
                generation: record.generation,
                via: LatestVia::Record,
            },
            Some(p) => resolve_pending(record, p, members),
        },
        ClusterTimeline::Absent
        | ClusterTimeline::Legacy { .. }
        | ClusterTimeline::Unreadable { .. } => infer_latest(members, voters),
    }
}

fn resolve_pending(record: &TimelineRecord, p: &PendingPromote, members: &[Member]) -> Latest {
    // Created: a member of the promote's generation knows a timeline above
    // its base. Only the lock holder that wrote `p` can have created one.
    let mut created: Option<TimelineId> = None;
    for m in members {
        let Some(l) = &m.lineage else { continue };
        if l.generation != p.generation {
            continue;
        }
        let Some(h) = &l.history else { continue };
        if h.timeline <= p.base_timeline {
            continue;
        }
        match created {
            None => created = Some(h.id()),
            Some(c) if c == h.id() => {}
            Some(c) => return Latest::Unknown(UnknownReason::Conflict { a: c, b: h.id() }),
        }
    }
    if let Some(id) = created {
        return Latest::Known {
            id,
            generation: p.generation,
            via: LatestVia::PendingCreated {
                node: p.node.clone(),
            },
        };
    }

    // Void: the promoter has no newer history and its PostgreSQL is stopped
    // or has restarted since (postmaster removes promote signal files at
    // startup), so the promote cannot still complete.
    let void = members.iter().find(|m| m.name == p.node).is_some_and(|m| {
        let Some(l) = &m.lineage else { return false };
        let no_newer = l.history.is_some_and(|h| h.timeline <= p.base_timeline);
        let stopped = matches!(m.state, MemberState::Stopped | MemberState::Crashed);
        let restarted = l.postmaster_start.is_some() && l.postmaster_start != p.postmaster_start;
        no_newer && (stopped || restarted)
    });
    if void {
        return Latest::Known {
            id: record.id(),
            generation: record.generation,
            via: LatestVia::PendingVoid {
                node: p.node.clone(),
            },
        };
    }
    Latest::PendingUnresolved { pending: p.clone() }
}

/// No current-format record (upgrade, or a legacy number that may exceed
/// every real timeline). Safe only when every node reported: then the
/// highest history any node knows is the highest that exists.
fn infer_latest(members: &[Member], voters: Option<usize>) -> Latest {
    let histories: Vec<(&Member, &HistoryEvidence)> = members
        .iter()
        .filter_map(|m| history_of(m).map(|h| (m, h)))
        .collect();
    let complete = voters.is_some_and(|v| histories.len() >= v && histories.len() == members.len());
    if !complete {
        return Latest::Unknown(UnknownReason::Incomplete {
            reported: histories.len(),
            voters,
        });
    }
    let generation = histories[0].0.lineage.as_ref().map_or(0, |l| l.generation);
    if histories
        .iter()
        .any(|(m, _)| m.lineage.as_ref().map_or(0, |l| l.generation) != generation)
    {
        return Latest::Unknown(UnknownReason::MixedGenerations);
    }
    let newest = histories.iter().map(|(_, h)| h.timeline).max().unwrap_or(1);
    let mut id: Option<TimelineId> = None;
    for (_, h) in histories.iter().filter(|(_, h)| h.timeline == newest) {
        match id {
            None => id = Some(h.id()),
            Some(i) if i == h.id() => {}
            Some(i) => return Latest::Unknown(UnknownReason::Conflict { a: i, b: h.id() }),
        }
    }
    match id {
        Some(id) => Latest::Known {
            id,
            generation,
            via: LatestVia::Inferred,
        },
        None => Latest::Unknown(UnknownReason::Incomplete {
            reported: histories.len(),
            voters,
        }),
    }
}

/// Why a member may not campaign.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ineligible {
    /// Older version, or nothing published yet.
    NoEvidence,
    /// Data of another history generation: must be cloned again.
    Generation {
        own: u64,
        cluster: u64,
    },
    /// Not shown to be on the latest timeline.
    Behind {
        own: Option<u64>,
        latest: TimelineId,
    },
    /// Same timeline number, different history (created outside I1).
    DifferentHistory {
        own: TimelineId,
        latest: TimelineId,
    },
    /// Knows a timeline above the latest that no record covers.
    UnrecordedNewer {
        own: TimelineId,
        latest: TimelineId,
    },
    /// A promote by another node is unresolved.
    Pending {
        node: String,
    },
    LatestUnknown(UnknownReason),
    /// W2: `required` watchdog that cannot be armed on that node.
    WatchdogUnavailable,
}

impl std::fmt::Display for Ineligible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoEvidence => write!(f, "no timeline evidence published"),
            Self::Generation { own, cluster } => write!(
                f,
                "its data is history generation {own}, the cluster is in generation {cluster}; it must be reinitialized"
            ),
            Self::Behind { own, latest } => match own {
                Some(t) => write!(f, "timeline {t} is not shown to be the latest {latest}"),
                None => write!(f, "timeline unknown, the latest is {latest}"),
            },
            Self::DifferentHistory { own, latest } => write!(
                f,
                "its {own} is a different history than the cluster's {latest}"
            ),
            Self::UnrecordedNewer { own, latest } => {
                write!(f, "it knows {own}, above the recorded latest {latest}")
            }
            Self::Pending { node } => write!(
                f,
                "a promote by {node} may have created a newer timeline and is not resolved"
            ),
            Self::LatestUnknown(r) => write!(f, "the latest timeline is unknown: {r}"),
            Self::WatchdogUnavailable => {
                write!(
                    f,
                    "the watchdog is required but cannot be used on this node"
                )
            }
        }
    }
}

/// I3: may `m` campaign? Judged only from what `m` published.
pub(crate) fn eligibility(m: &Member, latest: &Latest) -> Result<(), Ineligible> {
    let (id, generation) = match latest {
        Latest::Known { id, generation, .. } => (*id, *generation),
        Latest::PendingUnresolved { pending } => {
            return if m.name == pending.node {
                Ok(())
            } else {
                Err(Ineligible::Pending {
                    node: pending.node.clone(),
                })
            };
        }
        Latest::Unknown(r) => return Err(Ineligible::LatestUnknown(r.clone())),
    };
    let Some(l) = &m.lineage else {
        return Err(Ineligible::NoEvidence);
    };
    if l.generation != generation {
        return Err(Ineligible::Generation {
            own: l.generation,
            cluster: generation,
        });
    }
    if let Some(h) = &l.history
        && h.timeline > id.timeline
    {
        return Err(Ineligible::UnrecordedNewer {
            own: h.id(),
            latest: id,
        });
    }
    // The published timeline (exact, or a lower bound: a lower bound equal
    // to L means the true one is >= L, and nothing above L exists) ...
    let mut on_latest = false;
    if m.timeline == Some(id.timeline) {
        match l.timeline_begin {
            Some(b) if b == id.begin => on_latest = true,
            Some(b) => {
                return Err(Ineligible::DifferentHistory {
                    own: TimelineId {
                        timeline: id.timeline,
                        begin: b,
                    },
                    latest: id,
                });
            }
            None => {}
        }
    }
    // ... or WAL on L's newest history (a primary fenced before its first
    // checkpoint on L still has a checkpoint timeline below L).
    if let Some(h) = &l.history
        && h.timeline == id.timeline
        && h.wal
    {
        if h.begin != id.begin {
            return Err(Ineligible::DifferentHistory {
                own: h.id(),
                latest: id,
            });
        }
        on_latest = true;
    }
    if on_latest {
        Ok(())
    } else if m.timeline == Some(id.timeline) {
        Err(Ineligible::NoEvidence)
    } else {
        Err(Ineligible::Behind {
            own: m.timeline,
            latest: id,
        })
    }
}

/// What the lock holder records before `pg_ctl promote`.
pub(crate) fn plan_promote(
    me: &str,
    latest: &Latest,
    record_generation: u64,
    local: HistoryEvidence,
    accept_loss: bool,
    postmaster_start: Option<String>,
) -> Result<PendingPromote, String> {
    let pending = |base: TimelineId, generation: u64| PendingPromote {
        node: me.to_string(),
        base_timeline: base.timeline,
        base_begin: base.begin,
        generation,
        postmaster_start: postmaster_start.clone(),
    };
    if accept_loss {
        // Override: whatever this node has becomes the new history, in a new
        // generation, so older data cannot be rewound onto it.
        return Ok(pending(local.id(), record_generation + 1));
    }
    match latest {
        Latest::Known { id, generation, .. } if local.id() == *id => Ok(pending(*id, *generation)),
        Latest::Known { id, .. } => Err(format!(
            "this node's newest history is {}, not the latest {id}; promoting would reuse a timeline number",
            local.id()
        )),
        Latest::PendingUnresolved { pending: p } if p.node == me => {
            if local.timeline < p.base_timeline {
                return Err(format!(
                    "this node's newest history {} is below the base of its own pending promote (timeline {})",
                    local.id(),
                    p.base_timeline
                ));
            }
            Ok(pending(local.id(), p.generation))
        }
        Latest::PendingUnresolved { pending: p } => {
            Err(format!("a promote by {} is not resolved", p.node))
        }
        Latest::Unknown(r) => Err(format!("the latest timeline is unknown: {r}")),
    }
}

/// The record to write after a confirmed promote.
pub(crate) fn confirmed_record(
    me: &str,
    pending: &PendingPromote,
    new: TimelineId,
) -> Result<TimelineRecord, String> {
    if new.timeline <= pending.base_timeline {
        return Err(format!(
            "PostgreSQL reports {new} after promote, not above the base timeline {}",
            pending.base_timeline
        ));
    }
    Ok(TimelineRecord {
        timeline: new.timeline,
        begin: new.begin,
        primary: me.to_string(),
        generation: pending.generation,
        pending: None,
    })
}

/// What a lock-holding primary does with `/timeline` each cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HoldAction {
    UpToDate,
    Write(TimelineRecord),
    /// Do not write; log this as an error.
    Conflict(String),
}

pub(crate) fn hold_action(
    me: &str,
    timeline: &ClusterTimeline,
    members: &[Member],
    voters: Option<usize>,
    own: TimelineId,
    own_generation: u64,
) -> HoldAction {
    let write = || {
        HoldAction::Write(TimelineRecord {
            timeline: own.timeline,
            begin: own.begin,
            primary: me.to_string(),
            generation: own_generation,
            pending: None,
        })
    };
    let Some(r) = timeline.record() else {
        // Absent / legacy / unreadable: the lock-holding primary is the
        // current writer, so its timeline is the latest.
        return write();
    };
    // A generation changes only through this node's own override promote,
    // and only once its data directory is in the new generation.
    if let Some(p) = &r.pending
        && p.node == me
        && p.generation != own_generation
    {
        return HoldAction::Conflict(format!(
            "this node's pending promote is in history generation {} but its data directory in {own_generation}",
            p.generation
        ));
    }
    let own_override = r
        .pending
        .as_ref()
        .is_some_and(|p| p.node == me && p.generation == own_generation);
    if r.generation != own_generation && !own_override {
        return HoldAction::Conflict(format!(
            "/timeline is in history generation {} and this primary's data in {own_generation}",
            r.generation
        ));
    }
    if let Some(p) = &r.pending
        && p.node != me
        && let Latest::PendingUnresolved { .. } = resolve_latest(timeline, members, voters)
    {
        return HoldAction::Conflict(format!(
            "a promote by {} is not resolved; not clearing it",
            p.node
        ));
    }
    if r.pending.is_none() && r.generation == own_generation {
        if r.id() == own {
            return HoldAction::UpToDate;
        }
        if r.timeline > own.timeline {
            return HoldAction::Conflict(format!(
                "/timeline records {}, above this primary's {own}; never lowered",
                r.id()
            ));
        }
        if r.timeline == own.timeline {
            return HoldAction::Conflict(format!(
                "/timeline records {}, a different history than this primary's {own}",
                r.id()
            ));
        }
    }
    write()
}

#[cfg(test)]
mod tests;
