//! Election logic: unhealthy cluster processing, healthiest node determination,
//! stale primary detection, and failover key / designated candidate handling.

use tracing::{error, info, warn};

use crate::cluster::{SyncKind, SyncState};
use crate::synchronous_mode::SynchronousMode;

use super::helpers::OwnEligibility;
use super::identity::{self, ElectionStance, PgIdentity, election_stance};
use super::lineage::Ineligible;
use super::vote::VoteGate;
use super::{CycleResult, Ha};
use crate::timeline_files::ACCEPT_TIMELINE_LOSS_FILE;

/// Does `/sync` say that acknowledged commits live only on a voter quorum
/// (`kind: quorum` with at least one voter)? Keyed on the stored state, not on
/// the configured mode: after `quorum -> async` (T7) `/sync` keeps the voters
/// until the executor has taken it back, and a leader lost in that window left
/// commits acknowledged under `ANY n` on some voters only.
pub(crate) fn quorum_sync_in_force(sync_state: Option<&SyncState>) -> bool {
    sync_state.is_some_and(|s| s.kind == SyncKind::Quorum && !s.sync_standby_names().is_empty())
}

/// Whether `name` may acquire the leader lock under current sync settings.
///
/// When sync mode is `async` and `/sync` is not a quorum one with voters,
/// always true. Otherwise only names listed in `/sync.sync_standby` are
/// allowed; missing/empty/`*` means nobody.
pub(crate) fn sync_failover_allowed(
    name: &str,
    mode: SynchronousMode,
    sync_state: Option<&SyncState>,
) -> bool {
    if !mode.is_synchronous() && !quorum_sync_in_force(sync_state) {
        return true;
    }
    let Some(state) = sync_state else {
        return false;
    };
    let Some(raw) = state.sync_standby.as_deref() else {
        return false;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return false;
    }
    state.matches(name)
}

impl Ha {
    /// The stored `/config` is invalid and no valid one was ever applied, so
    /// whether synchronous replication is wanted is unknown. Every
    /// synchronous-replication and election decision waits for a fix.
    pub(super) fn sync_config_unresolved(&self) -> bool {
        self.dynamic_config_state.sync_config_unresolved()
    }

    /// Cluster has no leader — run election
    pub(super) async fn process_unhealthy_cluster(&mut self) -> CycleResult {
        if self.is_paused {
            return CycleResult::Follower("no action in pause mode (cluster has no leader)".into());
        }

        // No valid /config was ever applied and the stored one is invalid:
        // nobody knows whether synchronous replication is wanted, so no
        // election (a promotion without the /sync gate could lose commits).
        if self.sync_config_unresolved() {
            return CycleResult::Follower(
                "invalid /config in DCS and no valid configuration known: not campaigning".into(),
            );
        }
        // D6 / 2A first: data of an older history generation never
        // campaigns, and is never rebuilt by rewinding it (D5 Rebuild).
        if let Some(r) = self.enforce_generation().await {
            return r;
        }
        // D5: a held node never campaigns (and is stopped if started by hand).
        if let Some(r) = self.enforce_rewind_hold().await {
            return r;
        }

        // ─── May this node take part at all? (see `identity`) ───
        let identity = self.pg_identity();
        match election_stance(identity, self.stop_pending) {
            ElectionStance::Participate => {}
            ElectionStance::StandAside => {
                error!(
                    "PostgreSQL is in recovery pg-ha did not create; not taking part in the \
                     election and not rewinding it. Operator action required"
                );
                let _ = self.touch_member().await;
                return CycleResult::Error(
                    "PostgreSQL in unmanaged recovery; not taking part in the election".into(),
                );
            }
            ElectionStance::Fence => {
                warn!(
                    "A previous stop after writing standby.signal failed and PostgreSQL may still \
                     be writable — stopping it again before any election"
                );
                return match self
                    .fence_primary("fast", "stopped again after a failed demotion stop", None)
                    .await
                {
                    Ok(()) => CycleResult::Follower(
                        "stopped PostgreSQL: a demotion stop had failed".into(),
                    ),
                    Err(e) => CycleResult::Error(format!("Fence stop failed: {e}")),
                };
            }
            ElectionStance::Wait => {
                let _ = self.touch_member().await;
                return CycleResult::Follower(format!(
                    "PostgreSQL is {}; not taking part in the election this cycle",
                    identity.describe()
                ));
            }
        }

        // ─── D6 / I3: only a node on the latest timeline campaigns, marked
        // or not. A behind node would reuse a timeline number (I1) and drop
        // the newer history ───
        let stand_aside = match self.own_eligibility() {
            OwnEligibility::Eligible => None,
            OwnEligibility::Override(why) => {
                warn!(
                    "{ACCEPT_TIMELINE_LOSS_FILE} present and no other node may campaign: taking part in the election although {why}"
                );
                None
            }
            OwnEligibility::OverrideIgnored { why, eligible } => {
                warn!(
                    "{ACCEPT_TIMELINE_LOSS_FILE} present but {eligible} is on the latest timeline; ignoring the override"
                );
                Some(why)
            }
            OwnEligibility::Ineligible(why) => Some(why),
        };
        if let Some(why) = stand_aside {
            let message = format!("Not taking part in the election: {why}");
            match &why {
                Ineligible::DifferentHistory { .. }
                | Ineligible::UnrecordedNewer { .. }
                | Ineligible::LatestUnknown(_)
                | Ineligible::WatchdogUnavailable => self.log_timeline_problem(message),
                _ => info!("{message}"),
            }
            let result = format!("not taking part in the election: {why}");
            if identity == PgIdentity::Primary {
                // L5: not eligible while observed writable without the lock.
                // standby.signal + marker first; a failed stop sets
                // stop_pending, so the next cycle fences it again.
                warn!(
                    "Not eligible for the election while PostgreSQL is a primary without the leader lock — stopping PostgreSQL"
                );
                if let Err(e) = self
                    .fence_primary(
                        "fast",
                        "stopped: not eligible for the election while running as a primary",
                        None,
                    )
                    .await
                {
                    return CycleResult::Error(format!(
                        "stop failed for an ineligible primary: {e}"
                    ));
                }
                return CycleResult::Follower(format!("{result}; stopped PostgreSQL"));
            }
            let _ = self.touch_member().await;
            return CycleResult::Follower(result);
        }

        // ─── Stale primary detection ───
        // If PG is observed as a primary AND we're not the healthiest node,
        // this is a former primary that restarted after failover. With no
        // lock holder there is no ready pg_rewind source (A12), so it is only
        // stopped (A22): it starts as a standby (with the rewind-check
        // marker) and is rewound once a leader runs as a primary.
        if identity == PgIdentity::Primary
            && !self.is_healthiest_node()
            && !self.cluster.members.is_empty()
        {
            info!(
                "Stale primary detected (no leader visible, not healthiest) — stopping PostgreSQL; it will start as a standby and be rewound once a leader runs as a primary"
            );
            // No lock holder, so no upstream (D3).
            if let Err(e) = self
                .fence_primary("fast", "stopped as a stale primary", None)
                .await
            {
                return CycleResult::Error(format!("stale primary: stop failed: {e}"));
            }
            let _ = self.touch_member().await;
            return CycleResult::Follower(
                "stale primary: stopped PostgreSQL; it will start as a standby and be rewound once a leader runs as a primary".into(),
            );
        }

        // ─── Normal election logic ───
        // Replicas (with standby.signal) participate normally in elections.
        // They can become the new primary if they are the healthiest node.

        // A designated candidate is the only node that may acquire the lock.
        // A25: one that has the marker and may not campaign is ignored, and
        // the election continues as if no candidate were designated — which
        // still excludes the leader the switchover asked to step down.
        let raw_candidate = self
            .cluster
            .failover
            .as_ref()
            .and_then(|f| f.candidate.clone());
        let designated_candidate = self.honoured_candidate().map(str::to_owned);
        if let Some(c) = raw_candidate.as_deref()
            && designated_candidate.is_none()
        {
            warn!(
                candidate = %c,
                "Designated candidate {c} may not take part in the election (it is not running, is not allowed to fail over, or is not shown to be on the latest timeline); proceeding as if no candidate were designated"
            );
        }

        // A current quorum recovery grant reserves the election for
        // its candidate, like a designated candidate.
        let recovery_candidate = self.current_recovery_candidate().map(str::to_owned);
        let should_attempt = if let Some(candidate) = recovery_candidate.as_deref() {
            if candidate.eq_ignore_ascii_case(&self.config.name) {
                let allowed = !self.config.tags.nofailover
                    && self.config.tags.failover_priority != 0
                    && sync_failover_allowed(
                        &self.config.name,
                        self.dynamic_config_state.last_config.sync_mode(),
                        self.cluster.sync_state.as_ref(),
                    );
                if allowed {
                    warn!(
                        "This node is the candidate of the operator's quorum recovery grant — campaigning with every voter outside the named lost voters"
                    );
                }
                allowed
            } else {
                false
            }
        } else if let Some(candidate) = designated_candidate.as_deref() {
            if candidate == self.config.name {
                let allowed = sync_failover_allowed(
                    &self.config.name,
                    self.dynamic_config_state.last_config.sync_mode(),
                    self.cluster.sync_state.as_ref(),
                );
                if allowed {
                    info!(
                        candidate,
                        "This node is the designated switchover candidate — attempting lock acquisition"
                    );
                    true
                } else {
                    info!(
                        candidate,
                        "Designated candidate is not sync-eligible — not acquiring lock"
                    );
                    false
                }
            } else {
                false
            }
        } else if self.excluded_switchover_leader() == Some(self.config.name.as_str()) {
            info!(
                "Not taking part in the election: this node is the leader switchover asked to step down"
            );
            false
        } else {
            // S6 (8): the former leader `/sync` names may campaign in the window
            // where no voter can win. The live vote decides.
            self.is_healthiest_node() || self.recampaign_allowed()
        };

        // A quorum-sync candidate must win the live vote first. This
        // runs before the lease anchor is read, so a slow vote never shortens
        // the lease. Priority clusters get `NotApplicable` without any I/O.
        let vote = if should_attempt {
            Some(self.quorum_vote().await)
        } else {
            None
        };
        // Two consecutive refusals that waiting does not fix make the
        // election stalled. A node that is not a candidate this cycle, or a
        // vote that is won or not needed, ends the streak.
        self.stuck.observe_vote(
            matches!(&vote, Some(VoteGate::Refuse(why)) if super::stuck::refusal_is_stalling(why)),
        );
        if let Some(VoteGate::Refuse(why)) = vote {
            self.note_unelectable_quorum(&why);
            self.is_leader = false;
            // A refused vote must not let the member record expire: peers
            // count this node as a voter only while the record is fresh.
            let _ = self.touch_member().await;
            return CycleResult::Follower(why);
        }

        if should_attempt {
            let anchor = super::lease::LeaseAnchor::now();
            match self.dcs.attempt_to_acquire_leader().await {
                Ok(true) => {
                    // The grant this lock was won with, for the
                    // promote of this term (read before `is_leader` is set).
                    self.recovery_term = self.live_recovery_grant().cloned();
                    self.is_leader = true;
                    self.extend_leader_lease(anchor);
                    // Memory only: what this election was, before the
                    // failover key is cleared. A Hold cycle appends it.
                    self.note_pending_history();
                    // Clear the failover key after successful acquisition
                    let _ = self.dcs.set_failover_value("").await;
                    // Any acquisition consumes the recovery grant.
                    if self.cluster.recovery.is_some() {
                        let _ = self.dcs.delete_recovery().await;
                    }
                    if let Some(r) = &self.recovery_term {
                        error!(
                            "Quorum recovery: took the leader lock under the operator's grant; promoting accepts the {} (timeline loss: {})",
                            r.loss_text(),
                            if r.timeline_loss { "yes" } else { "no" }
                        );
                    }
                    self.enforce_primary_role().await
                }
                Ok(false) => {
                    self.is_leader = false;
                    CycleResult::Follower("failed to acquire lock, following new leader".into())
                }
                Err(e) => CycleResult::Error(format!("Leader acquisition error: {e}")),
            }
        } else {
            self.is_leader = false;
            // Same reason as the refused vote above: a standby that only
            // waits for another node still has to publish its record.
            let _ = self.touch_member().await;
            if let Some(candidate) = recovery_candidate.as_deref() {
                return CycleResult::Follower(
                    if candidate.eq_ignore_ascii_case(&self.config.name) {
                        "quorum recovery candidate may not fail over (nofailover, failover_priority 0 or not sync-eligible)".into()
                    } else {
                        format!("deferring to the quorum recovery candidate ({candidate})")
                    },
                );
            }
            match designated_candidate.as_deref() {
                Some(candidate) if candidate == self.config.name => CycleResult::Follower(
                    "designated candidate is not sync-eligible — not acquiring lock".into(),
                ),
                Some(candidate) => CycleResult::Follower(format!(
                    "deferring to designated candidate ({candidate})"
                )),
                None => {
                    if self.excluded_switchover_leader() == Some(self.config.name.as_str()) {
                        CycleResult::Follower(
                            "switchover asked this node to step down; not taking part in the election"
                                .into(),
                        )
                    } else {
                        CycleResult::Follower(
                            "not the healthiest node, waiting for election".into(),
                        )
                    }
                }
            }
        }
    }

    /// Designated candidate this node will defer to. `None` when the key has
    /// no candidate, or the candidate may not campaign (nofailover or
    /// failover_priority 0, not Running, or D6 ineligible — A25). A missing
    /// member is still honoured (API already rejected known-bad candidates).
    ///
    /// When the candidate is this node, its own config decides: it never
    /// promotes itself against its own nofailover / failover_priority 0, even
    /// if the request got past the API (stale or unpublished peer view).
    fn honoured_candidate(&self) -> Option<&str> {
        let candidate = self.cluster.failover.as_ref()?.candidate.as_deref()?;
        if candidate == self.config.name
            && (self.config.tags.nofailover || self.config.tags.failover_priority == 0)
        {
            return None;
        }
        if let Some(m) = self.cluster.get_member(candidate)
            && (m.is_nofailover()
                || m.failover_priority() == 0
                || m.state != crate::cluster::MemberState::Running)
        {
            return None;
        }
        let may = self
            .cluster
            .get_member(candidate)
            .map(|m| self.member_eligibility(m).is_ok());
        identity::honour_designated_candidate(candidate == self.config.name, may)
            .then_some(candidate)
    }

    /// Leader a switchover named when this election is not reserved for a
    /// honoured candidate. Peers must not defer to it, and it must not
    /// acquire the lock: its WAL is the highest and its timeline still
    /// matches `/timeline`, so neither the healthiest-node comparison nor
    /// the rewind-check marker keeps it out.
    fn excluded_switchover_leader(&self) -> Option<&str> {
        if self.honoured_candidate().is_some() {
            return None;
        }
        self.cluster
            .failover
            .as_ref()
            .and_then(|f| f.leader.as_deref())
            .filter(|name| !name.is_empty())
    }

    /// Would the election that follows a no-candidate switchover have someone
    /// other than this node who is allowed to campaign? Checked before
    /// demotion: the stepped-down leader is excluded, so "no" means the
    /// cluster would be left with no one who may take the lock.
    ///
    /// Under a quorum `/sync` the successor must also be able to win
    /// the vote (`quorum_win_refusal`), or the demotion would strand the cluster.
    pub(super) fn has_switchover_successor(&self) -> bool {
        self.switchover_successors()
            .any(|member| self.quorum_win_refusal(&member.name).is_none())
    }

    /// Why a no-candidate switchover has no successor, when members would
    /// qualify but none can win the quorum vote. `None` otherwise.
    pub(super) fn switchover_quorum_refusal(&self) -> Option<String> {
        let mut first = None;
        for member in self.switchover_successors() {
            match self.quorum_win_refusal(&member.name) {
                None => return None,
                refusal => first = first.or(refusal),
            }
        }
        first
    }

    /// Members that may campaign after a no-candidate switchover, ignoring the
    /// quorum vote.
    fn switchover_successors(&self) -> impl Iterator<Item = &crate::cluster::Member> {
        let unresolved = self.sync_config_unresolved();
        let sync_mode = self.dynamic_config_state.last_config.sync_mode();
        self.cluster.members.iter().filter(move |member| {
            !unresolved
                && member.name != self.config.name
                && !member.is_nofailover()
                && member.failover_priority() != 0
                && member.state == crate::cluster::MemberState::Running
                && sync_failover_allowed(&member.name, sync_mode, self.cluster.sync_state.as_ref())
                && self.member_eligibility(member).is_ok()
        })
    }

    /// Determine if this node is the healthiest and should attempt promotion.
    ///
    /// A node is "healthiest" if:
    /// - It is not tagged nofailover and failover_priority > 0
    /// - It has PostgreSQL running
    /// - It is not the leader a no-candidate switchover asked to step down
    /// - It may campaign under D6 / I3 (on the latest timeline, or the
    ///   operator override); peers that may not are not compared
    /// - Among eligible nodes, all on the latest timeline: highest WAL
    ///   position, then higher failover_priority, then alphabetical name.
    ///   The stepped-down switchover leader is not compared.
    pub(super) fn is_healthiest_node(&self) -> bool {
        // Self-check first (cheap)
        if self.config.tags.nofailover || self.config.tags.failover_priority == 0 {
            return false;
        }
        if !matches!(
            self.own_eligibility(),
            OwnEligibility::Eligible | OwnEligibility::Override(_)
        ) {
            return false;
        }
        if !self.postgresql.is_running() {
            return false;
        }
        // A standby that cannot replay must not win, even as the only
        // candidate: promoting it ends recovery where replay stopped.
        if self.postgresql.replay_stuck() {
            return false;
        }
        if self.sync_config_unresolved() {
            return false;
        }

        let sync_mode = self.dynamic_config_state.last_config.sync_mode();
        if !sync_failover_allowed(
            &self.config.name,
            sync_mode,
            self.cluster.sync_state.as_ref(),
        ) {
            return false;
        }

        // Owned so the member loop can borrow `self.cluster` afterwards.
        // A switchover with no honoured candidate names this leader so it
        // cannot win on WAL: it was the primary, and its timeline still
        // equals `/timeline`, so the rewind-check marker does not exclude it.
        let excluded_leader = self.excluded_switchover_leader().map(str::to_owned);
        if excluded_leader.as_deref() == Some(self.config.name.as_str()) {
            return false;
        }

        // `maximum_lag_on_failover` ceiling (same accessor used for
        // `synchronous_mode` above). `None` is the off-state and must leave
        // every path below byte-for-byte identical to the behaviour before the lag ceiling existed.
        let max_lag = self
            .dynamic_config_state
            .last_config
            .maximum_lag_on_failover;

        let my_name = &self.config.name;
        let my_member = self.cluster.get_member(my_name);
        let my_wal_opt = my_member.and_then(|m| m.wal_position);
        let my_wal = my_wal_opt.unwrap_or(0);
        let my_priority = self.config.tags.failover_priority;

        // A peer that has passed every other gate (eligibility /
        // running / sync / not-nofailover / failover_priority != 0) is a
        // candidate whose `wal_position` counts toward the reference max.
        let peer_passes_gates = |member: &crate::cluster::Member| {
            member.name != *my_name
                && excluded_leader.as_deref() != Some(member.name.as_str())
                && !member.is_nofailover()
                && member.failover_priority() != 0
                && member.state == crate::cluster::MemberState::Running
                && sync_failover_allowed(&member.name, sync_mode, self.cluster.sync_state.as_ref())
                && self.member_eligibility(member).is_ok()
        };

        // Reference = max(wal_position) over the still-eligible
        // candidates, including self. When no candidate has a known position
        // this is 0; combined with the unknown-own rule in
        // `exceeds_failover_lag`, a lone eligible node with a known position
        // still wins (its lag past itself is 0). Only computed when the
        // feature is on so the `None` path is unchanged.
        let max_wal = if max_lag.is_some() {
            self.cluster
                .members
                .iter()
                .filter(|member| member.name == *my_name || peer_passes_gates(member))
                .filter_map(|member| member.wal_position)
                .max()
                .unwrap_or(0)
        } else {
            0
        };

        // Lag self-gate: if this node lags the candidate max by more than
        // the ceiling, it does not campaign this cycle.
        if super::lag::exceeds_failover_lag(my_wal_opt, max_wal, max_lag) {
            return false;
        }

        // Compare against all other members
        for member in &self.cluster.members {
            if member.name == *my_name {
                continue;
            }
            if excluded_leader.as_deref() == Some(member.name.as_str()) {
                continue;
            }
            // Skip ineligible members
            if member.is_nofailover() || member.failover_priority() == 0 {
                continue;
            }
            // Skip members not running
            if member.state != crate::cluster::MemberState::Running {
                continue;
            }
            if !sync_failover_allowed(&member.name, sync_mode, self.cluster.sync_state.as_ref()) {
                continue;
            }
            // A18 / I3: do not defer to a peer that may not campaign (the
            // same rule it applies to itself).
            if self.member_eligibility(member).is_err() {
                continue;
            }
            // A peer lagging the candidate max by more than the ceiling
            // is not a valid candidate, so it cannot force this node to yield.
            if super::lag::exceeds_failover_lag(member.wal_position, max_wal, max_lag) {
                continue;
            }

            let their_wal = member.wal_position.unwrap_or(0);
            let their_priority = member.failover_priority();

            // Every eligible peer is on the latest timeline, like this node:
            // LSNs are comparable. Higher LSN wins.
            if their_wal > my_wal {
                return false; // Someone else has more data
            }
            if their_wal == my_wal {
                // Tie-break: higher failover_priority wins
                if their_priority > my_priority {
                    return false;
                }
                if their_priority == my_priority {
                    // Tie-break: alphabetical name (lower wins for determinism)
                    if member.name < *my_name {
                        return false;
                    }
                }
            }
        }

        true
    }
}

#[cfg(test)]
mod sync_failover_tests {
    use super::sync_failover_allowed;
    use crate::cluster::SyncState;
    use crate::synchronous_mode::SynchronousMode;

    fn sync(leader: &str, standbys: Option<&str>) -> SyncState {
        SyncState {
            leader: leader.to_string(),
            sync_standby: standbys.map(|s| s.to_string()),
            quorum: 1,
            kind: Default::default(),
        }
    }

    #[test]
    fn sync_off_allows_anyone() {
        assert!(sync_failover_allowed("node3", SynchronousMode::Async, None));
        assert!(sync_failover_allowed(
            "node3",
            SynchronousMode::Async,
            Some(&sync("node1", Some("node2")))
        ));
    }

    fn quorum_sync(standbys: Option<&str>) -> SyncState {
        SyncState {
            kind: crate::cluster::SyncKind::Quorum,
            ..sync("old", standbys)
        }
    }

    /// A `kind: quorum` `/sync` with voters restricts the
    /// election whatever the configured mode says (quorum -> async, T7 not
    /// done; quorum -> sync, T9 not done).
    #[test]
    fn quorum_sync_state_restricts_every_mode() {
        let s = quorum_sync(Some("node2,node3"));
        for mode in [
            SynchronousMode::Async,
            SynchronousMode::Sync,
            SynchronousMode::Quorum,
        ] {
            assert!(sync_failover_allowed("node2", mode, Some(&s)), "{mode}");
            assert!(sync_failover_allowed("NODE3", mode, Some(&s)), "{mode}");
            assert!(!sync_failover_allowed("node4", mode, Some(&s)), "{mode}");
        }
    }

    /// Async clusters are unaffected: no `/sync`, an empty one, or a quorum
    /// one without voters.
    #[test]
    fn async_mode_ignores_a_quorum_sync_state_without_voters() {
        let a = SynchronousMode::Async;
        assert!(sync_failover_allowed("node4", a, None));
        assert!(sync_failover_allowed("node4", a, Some(&quorum_sync(None))));
        assert!(sync_failover_allowed(
            "node4",
            a,
            Some(&quorum_sync(Some("")))
        ));
        assert!(sync_failover_allowed(
            "node4",
            a,
            Some(&quorum_sync(Some(" , ")))
        ));
        // Pinned: a Priority `/sync` that still names a sync standby does not
        // restrict async mode (open item, see the PR4 gap-fix commit).
        assert!(sync_failover_allowed(
            "node4",
            a,
            Some(&sync("old", Some("node2")))
        ));
    }

    /// Enabling window: `/sync` is Quorum with `V` of 3 and the settled
    /// `q = 1` while PostgreSQL is still asynchronous. The election and the
    /// vote read `/sync` as stored, so a voter can win with `q` votes.
    #[test]
    fn enabling_window_sync_state_lets_a_voter_win_with_q_votes() {
        use crate::quorum::{Names, VoteDecision, WalPosition, quorum_vote_decision};
        let s = quorum_sync(Some("node2,node3,node4"));
        assert_eq!(s.quorum, 1);
        for mode in [SynchronousMode::Async, SynchronousMode::Quorum] {
            assert!(sync_failover_allowed("node2", mode, Some(&s)), "{mode}");
            assert!(!sync_failover_allowed("node5", mode, Some(&s)), "{mode}");
        }
        let voters: Names = s
            .sync_standby_names()
            .into_iter()
            .map(str::to_string)
            .collect();
        let pos = |name: &str| WalPosition {
            name: name.to_string(),
            in_recovery: true,
            timeline: 1,
            lsn: 100,
        };
        let one_peer = [pos("node3")];
        assert_eq!(
            quorum_vote_decision(&pos("node2"), &voters, s.quorum as usize, &one_peer),
            VoteDecision::Granted { votes: 1 }
        );
        assert!(matches!(
            quorum_vote_decision(&pos("node2"), &voters, 2, &one_peer),
            VoteDecision::Refused(_)
        ));
    }

    #[test]
    fn sync_on_missing_state_denies() {
        assert!(!sync_failover_allowed("node2", SynchronousMode::Sync, None));
    }

    #[test]
    fn sync_on_empty_standby_denies() {
        assert!(!sync_failover_allowed(
            "node2",
            SynchronousMode::Sync,
            Some(&sync("node1", None))
        ));
        assert!(!sync_failover_allowed(
            "node2",
            SynchronousMode::Sync,
            Some(&sync("node1", Some("")))
        ));
    }

    #[test]
    fn sync_on_star_placeholder_denies_all() {
        assert!(!sync_failover_allowed(
            "node2",
            SynchronousMode::Sync,
            Some(&sync("node1", Some("*")))
        ));
        assert!(!sync_failover_allowed(
            "*",
            SynchronousMode::Sync,
            Some(&sync("node1", Some("*")))
        ));
    }

    #[test]
    fn sync_on_listed_member_allowed() {
        let state = sync("node1", Some("node2,node3"));
        assert!(sync_failover_allowed(
            "node2",
            SynchronousMode::Sync,
            Some(&state)
        ));
        assert!(sync_failover_allowed(
            "NODE3",
            SynchronousMode::Sync,
            Some(&state)
        )); // case-insensitive via matches
        assert!(!sync_failover_allowed(
            "node4",
            SynchronousMode::Sync,
            Some(&state)
        ));
    }
}
