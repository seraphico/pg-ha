//! What PostgreSQL is right now, and what pg-ha may do about it.
//!
//! Every HA decision that depends on "is this node a primary" goes through
//! this module. The identity is derived from two facts only:
//!
//! - the `pg_is_in_recovery()` observation taken this cycle, and
//! - whether `standby.signal` exists (pg-ha writes it for every standby it
//!   configures: clone, rejoin, and every demotion before it stops PostgreSQL).
//!
//! It is never derived from the in-memory role, which only records what pg-ha
//! did earlier. The rule behind the tables below:
//!
//! > pg-ha only promotes a node it configured as a standby. Any recovery state
//! > pg-ha did not create is left to the operator: no promote, no rewind, no
//! > election, and a held leader lock is released.

use crate::cluster::{MemberRole, MemberState};
use crate::postgresql::PgState;
use crate::standby_config::conn_url_has_host;

/// PostgreSQL identity for one HA cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PgIdentity {
    /// Observed out of recovery: a writable primary.
    Primary,
    /// Observed in recovery with `standby.signal`: a standby pg-ha configured.
    ManagedStandby,
    /// Observed in recovery without `standby.signal`: recovery pg-ha did not
    /// create (`recovery.signal` archive / point-in-time recovery, or
    /// `standby.signal` removed while the server was running).
    UnmanagedRecovery,
    /// Recovery state not observed this cycle (not running, query failed or
    /// timed out, or invalidated by a start / stop / promote).
    Unknown { has_standby_signal: bool },
}

impl PgIdentity {
    pub(crate) fn classify(in_recovery: Option<bool>, has_standby_signal: bool) -> Self {
        match in_recovery {
            Some(false) => Self::Primary,
            Some(true) if has_standby_signal => Self::ManagedStandby,
            Some(true) => Self::UnmanagedRecovery,
            None => Self::Unknown { has_standby_signal },
        }
    }

    /// Short description for logs and cycle messages.
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Self::Primary => "a primary (not in recovery)",
            Self::ManagedStandby => "a standby configured by pg-ha",
            Self::UnmanagedRecovery => "in recovery without standby.signal",
            Self::Unknown { .. } => "in an unobserved recovery state",
        }
    }
}

/// What the leader-lock holder does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaderAction {
    /// Already a primary: keep the lock and act as primary.
    Hold,
    /// A standby pg-ha configured, which won the lock: promote, then
    /// re-observe before claiming primary.
    Promote,
    /// Recovery pg-ha did not create: release the lock and leave the node to
    /// the operator (in pause mode: keep the lock, but still never claim
    /// primary).
    Relinquish,
    /// Cannot observe: do nothing this cycle and do not claim primary.
    Wait,
}

pub(crate) fn leader_action(identity: PgIdentity) -> LeaderAction {
    match identity {
        PgIdentity::Primary => LeaderAction::Hold,
        PgIdentity::ManagedStandby => LeaderAction::Promote,
        PgIdentity::UnmanagedRecovery => LeaderAction::Relinquish,
        PgIdentity::Unknown { .. } => LeaderAction::Wait,
    }
}

/// What a node does while another node holds the leader lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FollowerAction {
    /// A primary that lost the lock (old primary, S4): rejoin as a replica.
    Rejoin,
    /// A standby pg-ha configured: keep following the upstream.
    Follow,
    /// A standby pg-ha configured that may hold WAL beyond a fork point
    /// (pg-ha.rewind_check): verify with pg_rewind against the leader before
    /// following it (D4).
    RewindCheck,
    /// Recovery pg-ha did not create: touch nothing, report to the operator.
    HandOff,
    /// Unobserved and no `standby.signal`, so nothing proves it is not a
    /// writable primary while another node holds the lock (L5): stop it.
    /// Stopping destroys no data; the next cycle observes again.
    Fence,
    /// Unobserved but configured as a standby (`standby.signal`), so it cannot
    /// be writable unless promoted outside pg-ha: wait for the next cycle.
    Wait,
}

/// `stop_pending`: a stop after writing standby.signal on a demotion / fence
/// path failed and PostgreSQL was not confirmed stopped since. The signal was
/// written on a server that may be writable, so it no longer proves the
/// server is read-only: an unobserved server is fenced again (A19).
///
/// `has_rewind_marker` (D4) only decides whether a managed standby runs a
/// rewind check before following; it never changes the identity or any other
/// row.
pub(crate) fn follower_action(
    identity: PgIdentity,
    stop_pending: bool,
    has_rewind_marker: bool,
) -> FollowerAction {
    match identity {
        PgIdentity::Primary => FollowerAction::Rejoin,
        PgIdentity::ManagedStandby if has_rewind_marker => FollowerAction::RewindCheck,
        PgIdentity::ManagedStandby => FollowerAction::Follow,
        PgIdentity::UnmanagedRecovery => FollowerAction::HandOff,
        PgIdentity::Unknown {
            has_standby_signal: false,
        } => FollowerAction::Fence,
        PgIdentity::Unknown {
            has_standby_signal: true,
        } => {
            if stop_pending {
                FollowerAction::Fence
            } else {
                FollowerAction::Wait
            }
        }
    }
}

/// Whether a node takes part in an election when no leader lock exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ElectionStance {
    /// Run the normal election logic (stale-primary detection, then the
    /// healthiest-node check).
    Participate,
    /// Recovery pg-ha did not create: never campaign, never rewind.
    StandAside,
    /// Cannot observe: skip this cycle.
    Wait,
    /// A demotion stop failed and PostgreSQL may still be writable (observed
    /// primary, or unobserved): stop it again (L5) and skip the election.
    Fence,
}

/// `stop_pending` as in [`follower_action`]. A primary pg-ha already decided
/// to stop must not campaign: a failed lock acquisition does not stop it.
pub(crate) fn election_stance(identity: PgIdentity, stop_pending: bool) -> ElectionStance {
    match identity {
        PgIdentity::Primary | PgIdentity::Unknown { .. } if stop_pending => ElectionStance::Fence,
        PgIdentity::Primary | PgIdentity::ManagedStandby => ElectionStance::Participate,
        PgIdentity::UnmanagedRecovery => ElectionStance::StandAside,
        PgIdentity::Unknown { .. } => ElectionStance::Wait,
    }
}

/// Graceful shutdown (A27): must the stop go through `fence_primary`? Yes
/// unless PostgreSQL is observed in recovery: if the stop fails or the lease
/// runs out, the lock expires while a primary (or a server pg-ha cannot
/// observe) may still be writable, so standby.signal must already be there.
pub(crate) fn shutdown_needs_fence(identity: PgIdentity) -> bool {
    match identity {
        PgIdentity::Primary | PgIdentity::Unknown { .. } => true,
        PgIdentity::ManagedStandby | PgIdentity::UnmanagedRecovery => false,
    }
}

/// Graceful shutdown: may pg-ha exit when the stop failed (fast and
/// immediate) and PostgreSQL still runs? Only for a standby pg-ha configured
/// (in recovery with `standby.signal`) that does not hold the leader lock:
/// nothing promotes it once pg-ha is gone. A lock holder in recovery may be
/// promoted (pg-ha would promote it, or a promote is in flight), and
/// recovery pg-ha did not create (`recovery.signal`) ends in a promotion of
/// its own, so both keep pg-ha running and stopping it (decision 3).
pub(crate) fn shutdown_may_leave_running(identity: PgIdentity, is_leader: bool) -> bool {
    !is_leader && identity == PgIdentity::ManagedStandby
}

/// D1: does the last recorded cluster state say this data directory last ran
/// as a primary (so it may hold WAL beyond a fork point)? `None` =
/// pg_controldata could not be read. Only the two recovery states say "no";
/// unknown values count as "yes" (A7).
pub(crate) fn last_ran_as_primary(controldata_state: Option<&str>) -> bool {
    !matches!(
        controldata_state.map(str::trim),
        Some("shut down in recovery" | "in archive recovery")
    )
}

/// D1 / A8 / A31: which conn_url to point primary_conninfo at when starting
/// as a standby. None = write standby.signal only and keep the existing
/// primary_conninfo (leader unknown, this node, missing member, or a conn_url
/// without `host=`).
pub(crate) fn standby_start_upstream<'a>(
    leader: Option<&str>,
    self_name: &str,
    leader_conn_url: Option<&'a str>,
) -> Option<&'a str> {
    match (leader, leader_conn_url) {
        (Some(name), Some(url)) if name != self_name && conn_url_has_host(url) => Some(url),
        _ => None,
    }
}

/// A25: should this node honour the designated switchover/failover
/// candidate? `candidate_may_campaign` is None when the candidate is not in
/// this cycle's member list (keep today's behaviour: defer).
pub(crate) fn honour_designated_candidate(
    is_self: bool,
    candidate_may_campaign: Option<bool>,
) -> bool {
    is_self || candidate_may_campaign != Some(false)
}

/// A12, DCS part: the rewind source is this cycle's lock holder and its
/// member record says running primary. Cheap; used where no live probe runs.
pub(crate) fn leader_ready_in_dcs(
    lock_holder: Option<&str>,
    source: &str,
    source_member: Option<&crate::cluster::Member>,
) -> bool {
    lock_holder == Some(source)
        && source_member
            .is_some_and(|m| m.state == MemberState::Running && m.role == MemberRole::Primary)
}

/// A12: ready for pg_rewind = the DCS part AND a live probe of the source
/// answered `pg_is_in_recovery() = false` (`Some(true)`). `None` = probe not
/// run, failed or timed out; `Some(false)` = the source is in recovery.
pub(crate) fn leader_ready_for_rewind(
    lock_holder: Option<&str>,
    source: &str,
    source_member: Option<&crate::cluster::Member>,
    source_answers_as_primary: Option<bool>,
) -> bool {
    leader_ready_in_dcs(lock_holder, source, source_member)
        && source_answers_as_primary == Some(true)
}

/// Why the rewind source is not ready, for logs and cycle messages.
pub(crate) fn rewind_source_not_ready_reason(dcs_ready: bool, probe: Option<bool>) -> &'static str {
    match (dcs_ready, probe) {
        (false, _) => "is not the leader-lock holder running as a primary yet",
        (true, Some(false)) => "does not answer as a primary yet (it is in recovery)",
        (true, None) => "does not answer as a primary yet (connection or query failed)",
        (true, Some(true)) => "",
    }
}

/// Outcome of the start after a successful pg_rewind (A28).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AfterRewindStart {
    /// pg_ctl start -w succeeded.
    Started,
    /// pg_ctl gave up waiting but the postmaster is running (still replaying
    /// to the consistent point): not a failure.
    StillStarting,
    /// PostgreSQL is not running: the start after pg_rewind failed.
    Failed,
}

pub(crate) fn after_rewind_start(start_ok: bool, running_after: bool) -> AfterRewindStart {
    match (start_ok, running_after) {
        (true, _) => AfterRewindStart::Started,
        (false, true) => AfterRewindStart::StillStarting,
        (false, false) => AfterRewindStart::Failed,
    }
}

/// What a node does given the rewind hold (D5, A11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeldNodeAction {
    /// Not held: carry on.
    NotHeld,
    /// Held, rebuilding disabled: keep PostgreSQL stopped and report.
    Hold,
    /// Held, rebuilding enabled, leader ready: rebuild from it.
    Rebuild,
    /// Held, rebuilding enabled, no ready leader: stay stopped and wait.
    WaitForLeader,
}

pub(crate) fn held_node_action(
    hold: bool,
    rebuild_enabled: bool,
    leader_ready: bool,
) -> HeldNodeAction {
    match (hold, rebuild_enabled, leader_ready) {
        (false, _, _) => HeldNodeAction::NotHeld,
        (true, false, _) => HeldNodeAction::Hold,
        (true, true, true) => HeldNodeAction::Rebuild,
        (true, true, false) => HeldNodeAction::WaitForLeader,
    }
}

/// Is the node held? The hold file is the source of truth; the in-memory flag
/// only covers a failed file write (`persisted == false`). Returns (held,
/// operator_removed): `operator_removed` = the file pg-ha wrote is gone, so
/// the in-memory state must be cleared (A11, M2).
pub(crate) fn rewind_hold_state(
    file_exists: bool,
    in_memory: bool,
    persisted: bool,
) -> (bool, bool) {
    match (file_exists, in_memory, persisted) {
        (true, _, _) => (true, false),
        (false, true, false) => (true, false),
        (false, true, true) => (false, true),
        (false, false, _) => (false, false),
    }
}

/// Bring the recorded role in line with the observation.
///
/// A server observed in recovery is not a primary, whatever pg-ha did before.
/// A node that never held a role (`Uninitialized`) but runs as a standby pg-ha
/// configured is a `Replica`: it started that way after a crash or restart.
/// The role is never raised to `Primary` here: only the leader path does that,
/// after observing the server out of recovery.
pub(crate) fn reconcile_role(current: MemberRole, identity: PgIdentity) -> MemberRole {
    match (current, identity) {
        (MemberRole::Uninitialized, PgIdentity::ManagedStandby) => MemberRole::Replica,
        (MemberRole::Primary, PgIdentity::ManagedStandby | PgIdentity::UnmanagedRecovery) => {
            MemberRole::Replica
        }
        (role, _) => role,
    }
}

/// W2: what happens to an armed watchdog at the end of a cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WatchdogAction {
    /// Writable primary under a valid lease: keep it alive.
    Pet,
    /// PostgreSQL may be writable without a valid lease (lease expired, or a
    /// stop failed after losing the lock): stop petting but keep it armed,
    /// so the machine is reset if the fence does not finish in time.
    Hold,
    /// PostgreSQL cannot write (stopped, or observed in recovery), or pause
    /// mode (W1: no automatic fencing): disarm.
    Disarm,
}

/// `lease_valid`: this node holds the lock under an unexpired lease. A
/// server not observed this cycle (`in_recovery == None`) may be writable.
pub(crate) fn watchdog_action(
    pg_running: bool,
    in_recovery: Option<bool>,
    paused: bool,
    lease_valid: bool,
) -> WatchdogAction {
    let cannot_write = !pg_running || in_recovery == Some(true);
    if cannot_write || paused {
        WatchdogAction::Disarm
    } else if lease_valid {
        WatchdogAction::Pet
    } else {
        WatchdogAction::Hold
    }
}

/// Member state this node advertises in DCS and in its REST API.
///
/// `Running` means "running, and pg-ha can vouch for its role". Other nodes
/// only count `Running` members as election candidates, sync standbys or
/// switchover targets, and `/replica` requires it, so a server pg-ha cannot
/// vouch for is advertised as `Unknown` even though its process is alive.
pub(crate) fn advertised_state(
    is_running: bool,
    pg_state: PgState,
    identity: PgIdentity,
) -> MemberState {
    if !is_running {
        return if pg_state == PgState::Crashed {
            MemberState::Crashed
        } else {
            MemberState::Stopped
        };
    }
    match identity {
        PgIdentity::Primary | PgIdentity::ManagedStandby => MemberState::Running,
        PgIdentity::UnmanagedRecovery | PgIdentity::Unknown { .. } => MemberState::Unknown,
    }
}

#[cfg(test)]
mod tests;
