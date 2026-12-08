//! The former leader re-campaigns in the quorum window (S6 (8)).
//!
//! After a failover under a quorum `/sync`, `q` stays at `|V|` until the
//! executor relaxes it, and nobody can win the normal vote (it needs `q` other
//! voters). If the new primary is lost in that window, the node `/sync` still
//! names as `leader` is the last writer: every acknowledged commit is in its
//! WAL. This module decides whether this node is that writer. The live vote
//! that follows is [`crate::quorum::recampaign_vote_decision`].
//!
//! Everything here is a pure function of what `/sync` and `/timeline` say; the
//! parts that need a live PostgreSQL are in [`Ha::recampaign_allowed`].
use super::Ha;
use super::helpers::OwnEligibility;
use super::lineage::{Latest, LatestVia};
use crate::cluster::{ClusterTimeline, SyncKind, SyncState};
use crate::synchronous_mode::SynchronousMode;
use std::collections::HashMap;
use tracing::warn;
/// The checks of [`recampaign_gate`] that the mutation tests switch off.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GateRule {
    /// The `/timeline` record shows this node as the latest timeline's writer.
    pub writer_proof: bool,
    /// A leader that is also a voter is an abnormal `/sync`: refuse.
    pub leader_outside_voters: bool,
    /// An override of the timeline check (`accept_timeline_loss`) does not count.
    pub strict_eligibility: bool,
    /// This node's own pending promote proves nothing by itself (see
    /// [`writer_proof`]).
    pub own_pending_needs_proof: bool,
}
impl GateRule {
    pub(crate) const REAL: Self = Self {
        writer_proof: true,
        leader_outside_voters: true,
        strict_eligibility: true,
        own_pending_needs_proof: true,
    };
}
/// R1: does `/sync` name `me` as the leader of a quorum window in which no
/// voter can win (`q >= |V|`, including `V = {}`) and that is still in force?
/// `leader_outside_voters` is the rule itself; false only in mutation tests.
pub(crate) fn recampaign_state(
    sync: Option<&SyncState>,
    mode: SynchronousMode,
    me: &str,
    leader_outside_voters: bool,
) -> bool {
    let Some(s) = sync else {
        return false;
    };
    if s.kind != SyncKind::Quorum {
        return false;
    }
    let leader = s.leader.trim();
    if leader.is_empty() || !leader.eq_ignore_ascii_case(me) {
        return false;
    }
    // The same filter as the live vote: the cluster is in quorum sync mode, or
    // `/sync` still names voters after a switch away from it.
    if !(mode.is_synchronous() || super::election::quorum_sync_in_force(Some(s))) {
        return false;
    }
    if leader_outside_voters && s.matches(me) {
        return false;
    }
    // `q >= |V|`: the normal vote needs `q` voters besides the candidate and
    // there are only `|V|` of them (none when `V` is empty).
    s.quorum as usize >= s.voter_count()
}
/// R2 with the real rules (see [`writer_proof_with`]).
#[cfg(test)]
pub(crate) fn writer_proof(timeline: &ClusterTimeline, created_by: Option<&str>, me: &str) -> bool {
    writer_proof_with(timeline, created_by, me, true)
}
/// R2: the `/timeline` record shows `me` as the writer of the latest
/// timeline. `created_by` is the node whose pending promote created the
/// latest timeline (D6 `PendingCreated`), if that is how it is known.
///
/// * no promote pending: `me` confirmed the recorded timeline (`primary`);
/// * `me`'s own promote is pending: it created the latest timeline, or it
///   has not and was planned on the timeline `me` confirmed (nobody created
///   one in between: a promote writes its pending entry first). An own
///   pending promote planned on a newer timeline that another node created
///   and never confirmed proves nothing: that node wrote on it;
/// * another node's promote is pending: no.
///
/// An empty `primary` (old format) proves nothing; a missing, legacy or
/// unreadable record fails closed. `own_pending_needs_proof` is the rule
/// itself; false only in mutation tests.
fn writer_proof_with(
    timeline: &ClusterTimeline,
    created_by: Option<&str>,
    me: &str,
    own_pending_needs_proof: bool,
) -> bool {
    let Some(r) = timeline.record() else {
        return false;
    };
    let confirmed_by_me = !r.primary.is_empty() && r.primary.eq_ignore_ascii_case(me);
    match &r.pending {
        None => confirmed_by_me,
        Some(p) if !p.node.eq_ignore_ascii_case(me) => false,
        Some(_) if !own_pending_needs_proof => true,
        Some(p) => {
            created_by.is_some_and(|c| c.eq_ignore_ascii_case(me))
                || (confirmed_by_me && p.base_timeline == r.timeline)
        }
    }
}
/// R1 ∧ R2: what `/sync` and `/timeline` say about `me`.
pub(crate) fn recampaign_record_gate(
    rule: GateRule,
    sync: Option<&SyncState>,
    mode: SynchronousMode,
    timeline: &ClusterTimeline,
    created_by: Option<&str>,
    me: &str,
) -> bool {
    recampaign_state(sync, mode, me, rule.leader_outside_voters)
        && (!rule.writer_proof
            || writer_proof_with(timeline, created_by, me, rule.own_pending_needs_proof))
}
/// R1 ∧ R2 ∧ the strict timeline check, without anything that needs I/O.
pub(super) fn recampaign_gate(
    rule: GateRule,
    sync: Option<&SyncState>,
    mode: SynchronousMode,
    timeline: &ClusterTimeline,
    created_by: Option<&str>,
    own: &OwnEligibility,
    me: &str,
) -> bool {
    if !recampaign_record_gate(rule, sync, mode, timeline, created_by, me) {
        return false;
    }
    match own {
        OwnEligibility::Eligible => true,
        OwnEligibility::Override(_) => !rule.strict_eligibility,
        OwnEligibility::OverrideIgnored { .. } | OwnEligibility::Ineligible(_) => false,
    }
}
/// Is `synchronous_commit` effectively `off` in these parameters? The
/// dynamic `/config` value wins over the local one, as when it is applied.
pub(super) fn synchronous_commit_is_off(
    local: &HashMap<String, String>,
    dynamic: Option<&HashMap<String, String>>,
) -> bool {
    let value = dynamic
        .and_then(|d| d.get("synchronous_commit"))
        .or_else(|| local.get("synchronous_commit"));
    value.is_some_and(|v| {
        matches!(
            v.trim()
                .trim_matches(['\'', '"'])
                .to_ascii_lowercase()
                .as_str(),
            "off" | "false" | "no" | "0"
        )
    })
}
impl Ha {
    /// May this node, the former leader named by `/sync`, campaign although
    /// it is not a voter? True only when R1, R2 and R3 hold (see the module
    /// documentation and `docs/invariants.md` S6 (8)). No I/O.
    pub(super) fn recampaign_allowed(&self) -> bool {
        if self.config.tags.nofailover
            || self.config.tags.failover_priority == 0
            || !self.postgresql.is_running()
            || self.sync_config_unresolved()
        {
            return false;
        }
        recampaign_gate(
            GateRule::REAL,
            self.cluster.sync_state.as_ref(),
            self.dynamic_config_state.last_config.sync_mode(),
            &self.cluster.timeline,
            self.latest_created_by().as_deref(),
            &self.own_eligibility(),
            &self.config.name,
        )
    }
    /// The node whose pending promote created the latest timeline (D6).
    fn latest_created_by(&self) -> Option<String> {
        match self.latest_timeline() {
            Latest::Known {
                via: LatestVia::PendingCreated { node },
                ..
            } => Some(node),
            _ => None,
        }
    }
    /// The timeline to compare in the re-campaign vote. A standby reports the
    /// timeline it has replayed, a lower bound: a fenced former primary that
    /// has not yet checkpointed on the latest timeline reports the one before
    /// it. The node is shown to be on the latest timeline (the strict
    /// eligibility check of `recampaign_allowed`), so that one is used.
    pub(super) fn recampaign_timeline(&self, reported: u64) -> u64 {
        match self.latest_timeline() {
            Latest::Known { id, .. } => reported.max(id.timeline),
            _ => reported,
        }
    }
    /// WARN (rate limited) when quorum mode runs with `synchronous_commit =
    /// off`: a commit may be acknowledged before it is flushed, which the
    /// quorum rules (S6) assume it is not. Local information only.
    pub(super) fn warn_if_synchronous_commit_off(&mut self) {
        let dynamic = self
            .dynamic_config_state
            .last_config
            .postgresql
            .as_ref()
            .map(|p| &p.parameters);
        if !synchronous_commit_is_off(&self.config.postgresql.parameters, dynamic) {
            self.commit_off_logged_at = None;
            return;
        }
        let now = std::time::Instant::now();
        if !super::vote::log_due(
            self.commit_off_logged_at,
            now,
            super::SYNCHRONOUS_COMMIT_LOG_INTERVAL,
        ) {
            return;
        }
        self.commit_off_logged_at = Some(now);
        warn!(
            "synchronous_commit is off while synchronous_mode is quorum: a commit can be acknowledged before it is flushed, and the quorum rules (no acknowledged commit is lost on failover) do not hold. Set synchronous_commit to on, remote_write or remote_apply"
        );
    }
}
