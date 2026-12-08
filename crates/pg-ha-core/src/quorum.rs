//! Pure quorum synchronous-replication logic.
//!
//! Nothing here is wired into the HA loop: no I/O, no async, no network.
//! Every function takes plain values and returns plain values, so the
//! safety argument can be machine-checked by the model in `model_tests`.
//!
//! # Vocabulary
//!
//! * `V` — the voter set published in DCS `/sync` (standbys only, never the
//!   leader) and `q` — the DCS `quorum`.
//! * `S` — the names in PostgreSQL's `synchronous_standby_names` and `n` — the
//!   `ANY n` number. An empty `S` means asynchronous, so `n` counts as 0.
//!
//! # Safety invariants (design section 1.2)
//!
//! * **SI-1** `q + n >= |V ∪ S|` (the leader is excluded from both sets). Every
//!   state the planner can produce, and every single step, satisfies it.
//! * **SI-2** the election rule ([`quorum_vote_decision`]).
//! * **SI-3** the votes are read after the old leader can no longer acknowledge
//!   (a caller obligation, not checkable here).
//! * **SI-4** lowering `q` is only allowed after enough voters are known to
//!   hold everything acknowledged under an older configuration.
//!
//! # How SI-4 is expressed here
//!
//! The caller supplies `caught_up`: the standbys whose flush position has
//! reached the `mark`, the primary's flush LSN recorded when
//! `synchronous_standby_names` last changed. Every commit acknowledged under an
//! older configuration is at or below the mark, so each of those standbys holds
//! it. `q` may drop to `q'` only if `|V ∖ caught_up| <= q'`; a commit
//! acknowledged after the mark is covered by SI-1 on the current `(S, n)`.
//! This is the same condition as the design's "at least `n` voters are past the
//! mark" in steady state, but it also stays correct while `V` and `S` differ.
//! With no known mark the caller must pass an empty `caught_up` (or take a fresh
//! mark at the current primary flush LSN, which is always safe).

use std::collections::BTreeSet;

use crate::sync::SyncSelection;

/// A case-folded set of member names (as DCS `/sync` sets are compared).
pub type Names = BTreeSet<String>;

fn fold<I, S>(names: I) -> Names
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    names
        .into_iter()
        .map(|n| n.as_ref().to_ascii_lowercase())
        .collect()
}

/// The configuration actually in force: DCS `(V, q)` plus PostgreSQL `(S, n)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumState {
    /// DCS `/sync.sync_standby` as a set (voters, leader excluded).
    pub voters: Names,
    /// DCS `/sync.quorum`.
    pub quorum: usize,
    /// Names in the effective `synchronous_standby_names`.
    pub pg_names: Names,
    /// The `n` of the effective `ANY n (...)`.
    pub pg_n: usize,
}

impl QuorumState {
    pub fn new<A, B, S1, S2>(voters: A, quorum: usize, pg_names: B, pg_n: usize) -> Self
    where
        A: IntoIterator<Item = S1>,
        B: IntoIterator<Item = S2>,
        S1: AsRef<str>,
        S2: AsRef<str>,
    {
        Self {
            voters: fold(voters),
            quorum,
            pg_names: fold(pg_names),
            pg_n,
        }
    }

    /// `n` as PostgreSQL enforces it: an empty list is asynchronous.
    pub fn effective_n(&self) -> usize {
        if self.pg_names.is_empty() {
            0
        } else {
            self.pg_n
        }
    }

    /// SI-1: `q + n >= |V ∪ S|`.
    pub fn si1_holds(&self) -> bool {
        self.quorum + self.effective_n() >= self.voters.union(&self.pg_names).count()
    }

    /// SI-1 with one node that can never be read as a voter removed from the
    /// union. Used for the short window around a promotion, where the new
    /// leader is still listed in the old `V` but is the node doing the writing.
    pub fn si1_holds_excluding(&self, leader: &str) -> bool {
        let leader = leader.to_ascii_lowercase();
        let u = self
            .voters
            .union(&self.pg_names)
            .filter(|n| **n != leader)
            .count();
        self.quorum + self.effective_n() >= u
    }

    /// Apply one step to this state.
    pub fn apply(&mut self, step: &Step) {
        match step {
            Step::SetDcs { voters, quorum } => {
                self.voters = voters.clone();
                self.quorum = *quorum;
            }
            Step::SetPg { names, n } => {
                self.pg_names = names.clone();
                self.pg_n = *n;
            }
        }
    }
}

/// What the cluster should converge to, derived from the standby selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuorumTarget {
    /// Desired voter set `V*`.
    pub voters: Names,
    /// Desired `n*` (0 only when `voters` is empty).
    pub n: usize,
}

impl QuorumTarget {
    pub fn new<A, S>(voters: A, n: usize) -> Self
    where
        A: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self {
            voters: fold(voters),
            n,
        }
    }

    /// Build the target from a [`SyncSelection`] made in `Quorum` mode.
    pub fn from_selection(selection: &SyncSelection) -> Self {
        Self::new(selection.voters(), selection.confirmations())
    }

    /// `q* = |V*| - n*`, or 0 when the list cannot satisfy `n*`.
    pub fn quorum(&self) -> usize {
        self.voters.len().saturating_sub(self.n)
    }
}

/// One atomic write. A cycle may run several; a crash may stop between any two.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// One CAS write of DCS `/sync` `(sync_standby = voters, quorum)`.
    SetDcs { voters: Names, quorum: usize },
    /// One `ALTER SYSTEM synchronous_standby_names` + reload to `ANY n (names)`
    /// (an empty `names` means asynchronous).
    SetPg { names: Names, n: usize },
}

/// The next single step toward `target`, or `None` when converged or waiting
/// on the SI-4 gate.
///
/// Order (design section 3.2): grow `V` (and `q` with it) first, then grow `S`,
/// then tighten `n`; when `n` must drop, raise `q` first; shrink `S` before
/// `V`; relax `q` last and only behind the SI-4 gate. Every step keeps SI-1.
pub fn next_step(state: &QuorumState, target: &QuorumTarget, caught_up: &Names) -> Option<Step> {
    next_step_with(state, target, caught_up, true, false)
}
/// [`next_step`] for `synchronous_mode` leaving quorum: no step
/// publishes `q >= |V|`.
///
/// * Nobody eligible: PostgreSQL goes asynchronous first with `/sync` as it is
///   (`q = |V| - n < |V|`, the vote still passes); the hand-off write
///   `(V = {}, q = 0)` follows, only once every voter is in `caught_up`
///   (`None` until then). `q` is not raised to `|U|` in between.
/// * Removing voters: steps F and G are one write
///   `(V*, min(q, max(q*, |V* ∖ caught_up|)))`, made only when that `q` is
///   below `|V*|`; otherwise it waits with `/sync` unchanged.
pub fn next_step_leaving(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
) -> Option<Step> {
    next_step_with(state, target, caught_up, true, true)
}
/// [`next_step_leaving`] without the enabling rule (see
/// [`plan_without_enabling`]).
pub(crate) fn next_step_leaving_legacy(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
) -> Option<Step> {
    next_step_with(state, target, caught_up, false, true)
}
/// The planner without the enabling rule (the behavior before the enabling rule existed); see
/// [`plan_without_enabling`].
pub(crate) fn next_step_legacy(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
) -> Option<Step> {
    next_step_with(state, target, caught_up, false, false)
}
/// Enabling rule. From an empty `S` (asynchronous) with voters to
/// enable: write DCS `(V*, q*)` first, with `q* = |V*| - n*`, and only then
/// `ANY n* (V*)` in PostgreSQL, so a primary lost right after the switch
/// still leaves a quorum that can win the vote. After a crash between the two
/// writes only the PG step is left.
pub fn enabling_step(state: &QuorumState, target: &QuorumTarget) -> Option<Step> {
    if !state.pg_names.is_empty() || target.voters.is_empty() {
        return None;
    }
    let quorum = target.quorum();
    if state.voters != target.voters || state.quorum != quorum {
        return Some(Step::SetDcs {
            voters: target.voters.clone(),
            quorum,
        });
    }
    Some(Step::SetPg {
        names: target.voters.clone(),
        n: target.n,
    })
}
/// `S` empty, `/sync` already `(V*, q*)` with `q* < |V|`: the state between the
/// two enabling writes. SI-1 does not hold here by design (nothing in PG yet).
pub fn in_enabling_window(state: &QuorumState, target: &QuorumTarget) -> bool {
    state.pg_names.is_empty()
        && !target.voters.is_empty()
        && state.voters == target.voters
        && state.quorum == target.quorum()
        && state.quorum < state.voters.len()
}
fn next_step_with(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
    enabling: bool,
    leaving: bool,
) -> Option<Step> {
    let union_len = state.voters.union(&state.pg_names).count();

    if target.voters.is_empty() {
        // Nobody eligible: drop to asynchronous with no voters. While `S` is
        // non-empty make `q >= |U|` first so nobody can be elected during the
        // async window, then empty `S`, then empty `V`.
        if !state.pg_names.is_empty() {
            if !leaving && state.quorum < union_len {
                return Some(Step::SetDcs {
                    voters: state.voters.clone(),
                    quorum: union_len,
                });
            }
            return Some(Step::SetPg {
                names: Names::new(),
                n: 0,
            });
        }
        if !state.voters.is_empty() || state.quorum != 0 {
            // Leaving quorum: the hand-off ends the vote, so it waits until
            // every voter has reached the mark taken after PG went async.
            // Acknowledged commits are then on all of them.
            if leaving && !state.voters.is_subset(caught_up) {
                return None;
            }
            return Some(Step::SetDcs {
                voters: Names::new(),
                quorum: 0,
            });
        }
        return None;
    }

    if enabling && let Some(step) = enabling_step(state, target) {
        return Some(step);
    }
    // A. Add voters: V grows and q grows with it (T1: DCS first).
    let to_add: Vec<&String> = target.voters.difference(&state.voters).collect();
    if !to_add.is_empty() {
        let mut voters = state.voters.clone();
        voters.extend(target.voters.iter().cloned());
        return Some(Step::SetDcs {
            voters,
            quorum: state.quorum + to_add.len(),
        });
    }

    // B. Add to S (every new name is already in V, so |U| is unchanged).
    if !target.voters.is_subset(&state.pg_names) {
        let mut names = state.pg_names.clone();
        names.extend(target.voters.iter().cloned());
        let n = if state.pg_names.is_empty() {
            target.n
        } else {
            state.pg_n
        };
        return Some(Step::SetPg { names, n });
    }

    // C. n too small: tighten.
    if state.pg_n < target.n {
        return Some(Step::SetPg {
            names: state.pg_names.clone(),
            n: target.n,
        });
    }

    // D. n too large: raise q first (T5), then lower n.
    if state.pg_n > target.n {
        let needed_q = union_len.saturating_sub(target.n);
        if state.quorum < needed_q {
            return Some(Step::SetDcs {
                voters: state.voters.clone(),
                quorum: needed_q,
            });
        }
        return Some(Step::SetPg {
            names: state.pg_names.clone(),
            n: target.n,
        });
    }

    // E. Remove from S before V (T2).
    if !state.pg_names.is_subset(&target.voters) {
        return Some(Step::SetPg {
            names: state
                .pg_names
                .intersection(&target.voters)
                .cloned()
                .collect(),
            n: state.pg_n,
        });
    }

    // F. Remove from V with q unchanged (this never weakens any guarantee).
    if !state.voters.is_subset(&target.voters) {
        if leaving {
            // F and G in one write: with q unchanged, `q >= |V*|` is possible
            // (`|V| >= 2n`) and nobody could win the vote.
            let voters: Names = state.voters.intersection(&target.voters).cloned().collect();
            let missing = voters.difference(caught_up).count();
            let quorum = state.quorum.min(target.quorum().max(missing));
            return (quorum < voters.len()).then_some(Step::SetDcs { voters, quorum });
        }
        return Some(Step::SetDcs {
            voters: state.voters.intersection(&target.voters).cloned().collect(),
            quorum: state.quorum,
        });
    }

    // G. Relax q, last, behind the SI-4 gate: `|V ∖ caught_up| <= q'`.
    let target_q = target.quorum();
    if state.quorum > target_q {
        let missing = state.voters.difference(caught_up).count();
        let new_q = target_q.max(missing);
        if new_q < state.quorum {
            return Some(Step::SetDcs {
                voters: state.voters.clone(),
                quorum: new_q,
            });
        }
    }
    None
}

/// Steps to run in one HA cycle, in order. Stops at a gate (nothing more
/// to do until standbys catch up) or after `max_steps`.
///
/// A [`Step::SetPg`] starts a new mark, so the remaining plan assumes nobody
/// has caught up to it yet; any relaxation that needs it waits for a later
/// cycle.
pub fn plan(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
    max_steps: usize,
) -> Vec<Step> {
    plan_with(state, target, caught_up, max_steps, next_step)
}
fn plan_with(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
    max_steps: usize,
    next: fn(&QuorumState, &QuorumTarget, &Names) -> Option<Step>,
) -> Vec<Step> {
    let mut state = state.clone();
    let mut caught_up = caught_up.clone();
    let mut steps = Vec::new();
    while steps.len() < max_steps {
        let Some(step) = next(&state, target, &caught_up) else {
            break;
        };
        state.apply(&step);
        if matches!(step, Step::SetPg { .. }) {
            caught_up.clear();
        }
        steps.push(step);
    }
    steps
}

/// [`plan`] for `synchronous_mode` leaving quorum; see [`next_step_leaving`].
/// `enabling` is false for a PostgreSQL value that is not really asynchronous.
pub fn plan_leaving(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
    max_steps: usize,
    enabling: bool,
) -> Vec<Step> {
    let next = if enabling {
        next_step_leaving
    } else {
        next_step_leaving_legacy
    };
    plan_with(state, target, caught_up, max_steps, next)
}

/// [`plan`] without the enabling rule: used for a PostgreSQL value that is
/// not really asynchronous although it reads as `S = {}` (a wildcard), and by
/// the model tests to pin the old world.
pub(crate) fn plan_without_enabling(
    state: &QuorumState,
    target: &QuorumTarget,
    caught_up: &Names,
    max_steps: usize,
) -> Vec<Step> {
    plan_with(state, target, caught_up, max_steps, next_step_legacy)
}
/// The state a node must install BEFORE `pg_ctl promote` (design T10, section
/// 1.3): the old leader takes the promoted node's seat, and `q` is kept.
///
/// `V' = (V ∖ {new_leader}) ∪ {old_leader}`, `S' = V'`, `n' = |V| - q`. Lowering
/// `q` here would be unsafe, so it is not done. Returns `None` when
/// `new_leader` is not a voter, or when `q >= |V|` (then no election could have
/// granted the vote, so there is nothing to install).
pub fn post_promotion_state(
    state: &QuorumState,
    new_leader: &str,
    old_leader: &str,
) -> Option<QuorumState> {
    let new_leader = new_leader.to_ascii_lowercase();
    let old_leader = old_leader.to_ascii_lowercase();
    if !state.voters.contains(&new_leader) || state.quorum >= state.voters.len() {
        return None;
    }
    let mut voters = state.voters.clone();
    voters.remove(&new_leader);
    voters.insert(old_leader);
    Some(QuorumState {
        pg_names: voters.clone(),
        pg_n: state.voters.len() - state.quorum,
        voters,
        quorum: state.quorum,
    })
}

/// A node's live WAL position as read at election time (design section 5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalPosition {
    pub name: String,
    /// `false` means this node is a writable primary.
    pub in_recovery: bool,
    pub timeline: u64,
    pub lsn: u64,
}

/// Why a candidate was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VoteRefusal {
    /// The candidate is not in `V`.
    NotVoter,
    /// A peer reports `in_recovery = false`: a writable primary exists.
    PrimaryAlive { peer: String },
    /// A voter is on a newer timeline.
    HigherTimeline { peer: String },
    /// A voter on the same timeline is ahead of the candidate.
    BehindPeer { peer: String },
    /// Fewer than `quorum` voters could be counted.
    InsufficientVotes { got: usize, need: usize },
}

/// Outcome of [`quorum_vote_decision`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VoteDecision {
    Granted { votes: usize },
    Refused(VoteRefusal),
}

/// One line of the candidate's own timeline history file: the
/// ancestor `timeline` ended at `switchpoint` (the next timeline of the
/// candidate's history began there).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AncestorEnd {
    pub timeline: u64,
    pub switchpoint: u64,
}

/// SI-2: may `candidate` be promoted?
///
/// * the candidate must be a voter;
/// * any responder that is not in recovery means a primary is alive: refuse;
/// * a voter on a newer timeline: refuse;
/// * a same-timeline voter with a higher LSN: refuse; otherwise it counts as
///   one vote;
/// * a voter on an older timeline counts only under the prefix rule below;
///   otherwise it is not counted (LSNs of different timelines are not
///   comparable);
/// * at least `quorum` voters other than the candidate must count. Fewer
///   means refuse (no leader rather than a lost commit).
///
/// Equivalent to [`quorum_vote_decision_with_history`] with no history.
///
/// `peers` holds the live answers actually received (unreachable nodes are
/// simply absent). Answers from non-voters and from the candidate itself are
/// ignored, except that a non-voter reporting a writable primary still refuses.
pub fn quorum_vote_decision(
    candidate: &WalPosition,
    voters: &Names,
    quorum: usize,
    peers: &[WalPosition],
) -> VoteDecision {
    quorum_vote_decision_with_history(candidate, voters, quorum, peers, &[])
}

/// [`quorum_vote_decision`] plus the timeline prefix rule. `ancestors` is the
/// candidate's own history file for `candidate.timeline` (empty: the rule
/// does not apply, which is also what a caller passes when the file cannot be
/// read: fail closed).
///
/// Prefix rule: a voter that reports timeline `T_v < candidate.timeline`
/// counts as a vote when `ancestors` names `T_v` with switchpoint `S` and the
/// voter's LSN is `<= S`. Its WAL is then a prefix of the candidate's: the
/// candidate has all of timeline `T_v` up to `S`. A voter beyond `S`, or on a
/// timeline that is not in the candidate's history, is not counted.
///
/// A published timeline is a lower bound (a voter may under-report). That is
/// still safe while every candidate is on the latest recorded timeline (D6,
/// so timelines form one chain and each one began exactly at its parent's
/// switchpoint): a voter that really is on a later timeline than `T_v` has
/// WAL at or past `S` (where `T_v + 1` began), so its LSN is `> S`. Callers
/// pass no history when the candidate campaigns under the D6 override.
pub fn quorum_vote_decision_with_history(
    candidate: &WalPosition,
    voters: &Names,
    quorum: usize,
    peers: &[WalPosition],
    ancestors: &[AncestorEnd],
) -> VoteDecision {
    decide(candidate, voters, quorum, peers, ancestors, holds_a_prefix)
}

/// The rule with the older-timeline test as a parameter (the tests run
/// mutated versions of it through the same code).
pub(crate) type PrefixTest = fn(&WalPosition, &[AncestorEnd]) -> bool;

pub(crate) fn decide(
    candidate: &WalPosition,
    voters: &Names,
    quorum: usize,
    peers: &[WalPosition],
    ancestors: &[AncestorEnd],
    prefix: PrefixTest,
) -> VoteDecision {
    let me = candidate.name.to_ascii_lowercase();
    if !voters.contains(&me) {
        return VoteDecision::Refused(VoteRefusal::NotVoter);
    }
    let votes = match counted_voters(candidate, voters, peers, ancestors, prefix) {
        Ok(v) => v,
        Err(refusal) => return VoteDecision::Refused(refusal),
    };
    if votes.len() < quorum {
        return VoteDecision::Refused(VoteRefusal::InsufficientVotes {
            got: votes.len(),
            need: quorum,
        });
    }
    VoteDecision::Granted { votes: votes.len() }
}

/// How one answer stands against the candidate. The only place the
/// counting rule lives; the vote, the recovery vote and the recovery
/// assessment all use it (through [`counted_voters`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Standing {
    /// The answer refuses the vote.
    Refuses(VoteRefusal),
    /// A voter whose WAL is a prefix of the candidate's: same timeline and
    /// not ahead, or an older timeline under the prefix rule.
    Counts,
    /// Not counted: a non-voter, the candidate itself, or an older-timeline
    /// voter the prefix rule does not cover (LSNs not comparable).
    NotCounted,
}

pub(crate) fn standing(
    candidate: &WalPosition,
    voters: &Names,
    peer: &WalPosition,
    ancestors: &[AncestorEnd],
    prefix: PrefixTest,
) -> Standing {
    let name = peer.name.to_ascii_lowercase();
    if name == candidate.name.to_ascii_lowercase() {
        return Standing::NotCounted;
    }
    if !peer.in_recovery {
        return Standing::Refuses(VoteRefusal::PrimaryAlive {
            peer: peer.name.clone(),
        });
    }
    if !voters.contains(&name) {
        return Standing::NotCounted;
    }
    if peer.timeline > candidate.timeline {
        return Standing::Refuses(VoteRefusal::HigherTimeline {
            peer: peer.name.clone(),
        });
    }
    if peer.timeline < candidate.timeline {
        return if prefix(peer, ancestors) {
            Standing::Counts
        } else {
            Standing::NotCounted
        };
    }
    if peer.lsn > candidate.lsn {
        return Standing::Refuses(VoteRefusal::BehindPeer {
            peer: peer.name.clone(),
        });
    }
    Standing::Counts
}

/// The voters (lower-case) that count for `candidate`, or the first answer
/// that refuses, in `peers` order.
pub(crate) fn counted_voters(
    candidate: &WalPosition,
    voters: &Names,
    peers: &[WalPosition],
    ancestors: &[AncestorEnd],
    prefix: PrefixTest,
) -> Result<Names, VoteRefusal> {
    let mut votes = Names::new();
    for p in peers {
        match standing(candidate, voters, p, ancestors, prefix) {
            Standing::Refuses(r) => return Err(r),
            Standing::Counts => {
                votes.insert(p.name.to_ascii_lowercase());
            }
            Standing::NotCounted => {}
        }
    }
    Ok(votes)
}

/// Timeline prefix rule for one older-timeline voter.
pub(crate) fn holds_a_prefix(peer: &WalPosition, ancestors: &[AncestorEnd]) -> bool {
    ancestors
        .iter()
        .any(|a| a.timeline == peer.timeline && peer.lsn <= a.switchpoint)
}
/// May `candidate` be promoted under an operator's recovery grant that
/// names the voters `lost`?
///
/// The strict rule of [`quorum_vote_decision`] needs `q` other voters, which a
/// cluster that lost voters for good cannot reach. The grant replaces that
/// count by a named loss: the operator accepts that commits held only by
/// `lost` may be gone, and in exchange every OTHER voter must answer.
///
/// * the candidate must be a voter, and `lost` may name only voters other
///   than the candidate (so `|lost| <= |V| - 1`);
/// * the answers are judged by [`standing`], the rule of the normal vote:
///   any responder that is not in recovery refuses (`PrimaryAlive`), any
///   voter, named or not, on a newer timeline refuses (`HigherTimeline`),
///   one on the same timeline with a higher LSN refuses (`BehindPeer`): a
///   named voter that came back ahead must not be discarded silently;
/// * a voter counts when [`standing`] counts it: same timeline and not ahead,
///   or an older timeline under the prefix rule with `ancestors` (the
///   candidate's own history file; empty under the D6 override or when it is
///   unreadable: fail closed). Previously an older-timeline voter
///   was never counted here, unlike the normal vote;
/// * a named voter that counts or not never stands in for a missing voter;
/// * every voter in `V ∖ lost ∖ {candidate}` must count, otherwise
///   `InsufficientVotes { got, need }` with `need = |V ∖ lost ∖ {candidate}|`.
///
/// `quorum` plays no part: with `k` named voters the commits that can be lost
/// are exactly those held only by `lost`, and none when `k <= |V| - q - 1`
/// (then every acknowledged commit has a holder among the counted voters).
pub fn recovery_vote_decision(
    candidate: &WalPosition,
    voters: &Names,
    lost: &Names,
    peers: &[WalPosition],
    ancestors: &[AncestorEnd],
) -> VoteDecision {
    recovery_decide(candidate, voters, lost, peers, ancestors, holds_a_prefix)
}

pub(crate) fn recovery_decide(
    candidate: &WalPosition,
    voters: &Names,
    lost: &Names,
    peers: &[WalPosition],
    ancestors: &[AncestorEnd],
    prefix: PrefixTest,
) -> VoteDecision {
    let me = candidate.name.to_ascii_lowercase();
    if !voters.contains(&me) || lost.contains(&me) || !lost.is_subset(voters) {
        return VoteDecision::Refused(VoteRefusal::NotVoter);
    }
    let counted = match counted_voters(candidate, voters, peers, ancestors, prefix) {
        Ok(v) => v,
        Err(refusal) => return VoteDecision::Refused(refusal),
    };
    let present = counted.difference(lost).count();
    let need = voters
        .iter()
        .filter(|v| **v != me && !lost.contains(*v))
        .count();
    if present < need {
        return VoteDecision::Refused(VoteRefusal::InsufficientVotes { got: present, need });
    }
    VoteDecision::Granted { votes: present }
}
/// The checks of [`recampaign_decide`] that the mutation tests switch off.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RecampaignRule {
    /// A same-timeline voter ahead of the candidate refuses.
    pub behind_peer: bool,
    /// A responder that is a writable primary refuses.
    pub primary_alive: bool,
    /// Every expected voter must answer (so every one is fenced).
    pub require_all: bool,
}
impl RecampaignRule {
    pub(crate) const REAL: Self = Self {
        behind_peer: true,
        primary_alive: true,
        require_all: true,
    };
}
/// May the former leader named by `/sync` win the election in the window
/// where `q >= |V|` and no voter can (S6 (8))?
///
/// The candidate is the last writer (the caller proves that from `/sync` and
/// `/timeline`), so it holds every acknowledged commit and no voter's vote is
/// needed. The live answers only look for evidence that the premise is wrong,
/// and make sure every voter that is online has been fenced:
///
/// * a responder that is not in recovery refuses (`PrimaryAlive`);
/// * a voter on a newer timeline refuses (`HigherTimeline`);
/// * a voter on the same timeline that is ahead refuses (`BehindPeer`);
/// * a voter on an older timeline, or not ahead, neither counts nor blocks:
///   it is rewound or catches up after the election;
/// * every node in `expected` (the voters that are running members with an
///   API address) must have answered: an answer is the fence of `POST /vote`,
///   so a silent one may still feed a hung old primary acknowledgements.
///   Fewer answers refuse with `InsufficientVotes { got, need }`.
///
/// `candidate.timeline` must already be the latest known timeline when the
/// candidate is shown to be on it. The older-timeline prefix rule is off.
pub fn recampaign_vote_decision(
    candidate: &WalPosition,
    voters: &Names,
    expected: &Names,
    peers: &[WalPosition],
) -> VoteDecision {
    recampaign_decide(candidate, voters, expected, peers, RecampaignRule::REAL)
}
pub(crate) fn recampaign_decide(
    candidate: &WalPosition,
    voters: &Names,
    expected: &Names,
    peers: &[WalPosition],
    rule: RecampaignRule,
) -> VoteDecision {
    let me = candidate.name.to_ascii_lowercase();
    let mut answered = Names::new();
    for p in peers {
        if let Standing::Refuses(r) = standing(candidate, voters, p, &[], |_, _| false) {
            let kept = match r {
                VoteRefusal::BehindPeer { .. } => rule.behind_peer,
                VoteRefusal::PrimaryAlive { .. } => rule.primary_alive,
                _ => true,
            };
            if kept {
                return VoteDecision::Refused(r);
            }
        }
        let name = p.name.to_ascii_lowercase();
        if name != me && expected.contains(&name) {
            answered.insert(name);
        }
    }
    let need = expected.iter().filter(|n| **n != me).count();
    if rule.require_all && answered.len() < need {
        return VoteDecision::Refused(VoteRefusal::InsufficientVotes {
            got: answered.len(),
            need,
        });
    }
    VoteDecision::Granted {
        votes: answered.len(),
    }
}
pub mod derive;
pub mod mark;
pub mod recovery;
pub mod round;

#[cfg(test)]
mod model_tests;

#[cfg(test)]
mod tests;
