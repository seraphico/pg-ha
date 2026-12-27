//! HA Decision Engine
//!
//! The core control loop that monitors cluster state and takes corrective actions:
//! - Leader lock renewal (primary)
//! - Failover detection and leader election (replica)
//! - PostgreSQL lifecycle management (start/stop/promote/follow)
//! - Pause mode handling
//!
//! Equivalent to Patroni's `Ha` class and its `_run_cycle()` method.

use std::sync::Arc;

use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::bootstrap::{Bootstrap, BootstrapResult};
use crate::cluster::{Cluster, MemberRole, SyncState};
use crate::commands::{CommandResponse, ManagementCommand};
use crate::config::Config;
use crate::dcs::DcsAdapter;
use crate::dynamic_config::{DynamicConfigState, GlobalConfig};
use crate::live_wal::LiveWalProbe;
use crate::postgresql::Postgresql;
use crate::quorum::round::PeerWalProbe;
use crate::standby_cluster::StandbyCluster;
use crate::sync::{SyncManager, SyncMode};
use crate::synchronous_mode::SynchronousMode;

mod commands;
pub(crate) mod election;
mod follow;
mod helpers;
mod history_log;
pub(crate) mod identity;
mod lag;
mod lease;
mod lineage;
pub(crate) mod quorum_sync;
pub(crate) mod recampaign;
mod recovery;
mod shutdown;
mod stuck;
mod vote;

use identity::{LeaderAction, PgIdentity};
use lease::{LeaderLease, LeaseAnchor};
pub use shutdown::ShutdownOutcome;

/// Rewind-check marker reason written by the lease-expiry fence.
const LEASE_EXPIRED_REASON: &str = "leader lease expired before renewal";

/// Result of a single HA cycle, used for logging
#[derive(Debug)]
pub enum CycleResult {
    Leader(String),
    Follower(String),
    Acquiring(String),
    Error(String),
}

impl std::fmt::Display for CycleResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Leader(msg) => write!(f, "Leader: {msg}"),
            Self::Follower(msg) => write!(f, "Follower: {msg}"),
            Self::Acquiring(msg) => write!(f, "Acquiring: {msg}"),
            Self::Error(msg) => write!(f, "Error: {msg}"),
        }
    }
}

/// The HA state the REST API serves about this node (H1/H2 inputs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiSnapshot {
    pub role: MemberRole,
    pub state: crate::cluster::MemberState,
    pub pg_running: bool,
    pub pg_in_recovery: Option<bool>,
    pub is_leader: bool,
    pub is_paused: bool,
    pub pending_restart: bool,
    /// Graceful shutdown in progress (`/primary` is 503 from the signal on).
    pub shutting_down: bool,
    /// `pg-ha.rewind_check` present: may hold forked WAL; `/replica` is 503 (H2).
    pub rewind_check: bool,
    /// PostgreSQL timeline from this cycle's `wal_status`. None while
    /// PostgreSQL is not running or the query failed (unknown, not 0).
    pub timeline: Option<u64>,
    /// This node's WAL position, the value `touch_member` publishes
    /// (primary: current write LSN; replica: max(receive, replay)). None when unknown.
    pub wal_position: Option<u64>,
    /// Bytes behind the leader's last published position (see
    /// `lag::replication_lag_bytes`). 0 on a primary, None when unknown.
    pub replication_lag: Option<u64>,
    /// `n` of `synchronous_standby_names` as the quorum executor last
    /// read it with SHOW. Only while this node leads and the executor runs;
    /// None otherwise.
    pub quorum_n: Option<usize>,
    /// No leader for a whole lock ttl, two consecutive refused votes
    /// on this node, or a DCS unreadable for a whole ttl. `/replica` is 503
    /// while it is set (an ordinary failover never sets it).
    pub leaderless_stuck: bool,
    /// This node's last two quorum votes were both refused.
    pub election_stalled: bool,
    /// Replay is stuck behind received WAL (`Postgresql::replay_stuck`): no
    /// WAL position is published, the node is advertised `unknown`, and
    /// `/replica` is 503 with reason `replay_stuck`.
    pub replay_stuck: bool,
    /// Parameters the running standby was started with at a higher value than
    /// configured (PostgreSQL required more). Empty when none.
    pub parameter_overrides: Vec<crate::postgresql::ParameterOverride>,
    /// `pg_controldata` of this standby no longer requires more than the
    /// configured value for any override (a restart would clear them). `None`
    /// without overrides or before the first reading.
    pub overrides_replayed: Option<bool>,
    /// PostgreSQL is down because this standby's parameter is lower than the
    /// primary's and no start could raise it. Not an ordinary start failure.
    pub insufficient_parameters: Option<crate::postgresql::InsufficientParameter>,
}

/// Hook that writes an [`ApiSnapshot`] into the REST API state. The HA engine
/// awaits it on demotion / fence paths, so the HTTP plane stops advertising
/// primary before PostgreSQL stops and before any post-stop DCS write.
pub type StatePublisher = Arc<
    dyn Fn(ApiSnapshot) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

/// The HA decision engine
pub struct Ha {
    config: Config,
    dcs: Arc<dyn DcsAdapter>,
    postgresql: Postgresql,

    // ─── State ───
    cluster: Cluster,
    is_leader: bool,
    is_paused: bool,

    // ─── Dynamic configuration ───
    dynamic_config_state: DynamicConfigState,
    /// `ttl`, `loop_wait` and `retry_timeout` from the node's own
    /// configuration file: what a key removed from `/config` goes back to.
    static_timing: crate::config::LeaseTiming,
    /// The `/config` `postgresql.parameters` this process has put into
    /// PostgreSQL (`None` before the first apply). The next apply sends only
    /// the difference to the desired parameters.
    applied_pg_params: Option<std::collections::HashMap<String, String>>,

    // ─── Command channel ───
    cmd_rx: mpsc::Receiver<(ManagementCommand, mpsc::Sender<CommandResponse>)>,
    pending_switchover: Option<ManagementCommand>,

    // ─── Start failure tracking ───
    start_fail_count: u32,
    /// The last start was refused for a parameter lower than the primary's
    /// (see `Postgresql::start`). Cleared by the next successful start.
    insufficient_parameters: Option<crate::postgresql::InsufficientParameter>,

    /// Last successfully applied `synchronous_standby_names` value.
    /// Used to skip redundant ALTER SYSTEM + reload every HA cycle.
    applied_sync_standby_names: Option<String>,

    /// The primary's flush LSN captured the last time the PG
    /// `synchronous_standby_names` list changed. A freshly ADDED standby is
    /// only published into DCS `/sync` once its `flush_lsn` has caught up to
    /// this mark (within `maximum_lag_on_syncnode`), so `/sync` never names a
    /// standby PostgreSQL has not actually synced to. Cleared by
    /// `reset_sync_cache` alongside `applied_sync_standby_names`.
    sync_pg_list_changed_flush_lsn: Option<u64>,

    /// A stop after writing standby.signal on a demotion / fence path failed
    /// and PostgreSQL was not confirmed stopped since (A19). While set, an
    /// unobserved server is fenced again every cycle, and a primary is fenced
    /// instead of campaigning.
    stop_pending: bool,
    /// A fence for a lost lock or lease (lease expiry, a demotion after a failed
    /// renewal or an unreachable DCS) could not confirm that PostgreSQL stopped.
    /// While set (and the stop still pending) this node never renews the lock
    /// in its own name: it lets the lock expire, so a node that may still be
    /// writable cannot keep or regain the lock. Cleared once the stop is
    /// confirmed. Also set when any stop (switchover, shutdown, restart) got no
    /// answer from the postmaster. A holder whose stop was answered and is
    /// merely slow, or whose `pg_ctl` failed, is not covered: it keeps the lock
    /// on purpose (`stop_pending` alone).
    fenced_unconfirmed: bool,

    /// D6: the pending promote this node recorded in `/timeline` in this
    /// lock term. Retries after a failed promote reuse it; cleared when the
    /// lock is not ours and after the confirmed record is written.
    promote_pending: Option<crate::cluster::PendingPromote>,

    /// A failover / switchover noted at lock acquisition, waiting to be
    /// appended to `/history` by a Hold cycle (see `history_log`). Cleared
    /// when the lock is not ours.
    pending_history: Option<history_log::PendingHistory>,
    /// Last D6 problem logged at ERROR, so it is not repeated every cycle.
    timeline_problem_logged: Option<String>,

    /// D5: held after a pg_rewind failure (A11). The hold file
    /// (`<state_dir>/pg-ha.rewind_failed`) is the source of truth; this flag covers
    /// a failed write of that file.
    rewind_hold: bool,
    /// The hold file was written for the current hold (so its removal means
    /// the operator released the hold).
    rewind_hold_persisted: bool,
    /// When the full hold ERROR was last logged (at most every
    /// `REWIND_HOLD_LOG_INTERVAL`).
    rewind_hold_logged_at: Option<std::time::Instant>,

    /// L5 time bound: the lease granted by the last successful leader-lock
    /// write (see `lease`). None when this node does not hold the lock.
    leader_lease: Option<LeaderLease>,
    /// The lease `run_cycle_bounded` races against: `leader_lease`, or None
    /// in pause mode (W1).
    fence_deadline_tx: tokio::sync::watch::Sender<Option<LeaderLease>>,

    /// Publishes the REST API state from inside a cycle (demotion / fence
    /// paths). None: only the HA loop publishes, after each cycle.
    state_publisher: Option<StatePublisher>,

    /// Graceful shutdown began (`Ha::graceful_shutdown`): PostgreSQL is
    /// never started again, management commands are rejected, and a cycle
    /// that finds PostgreSQL stopped neither releases the lock nor starts it.
    shutting_down: bool,

    /// Hardware watchdog (W2): armed only while this node is a writable
    /// primary under a valid leader lease.
    watchdog: crate::watchdog::Watchdog,

    /// The `wal_status` sample `touch_member` took last (position,
    /// timeline). `api_snapshot` reads it, so the API values cost no extra
    /// PostgreSQL query. None: PostgreSQL not running or the query failed.
    wal_sample: std::sync::Mutex<Option<lag::WalSample>>,
    /// `Postgresql::overrides_replayed` as `touch_member` read it last.
    overrides_replayed: std::sync::Mutex<Option<bool>>,
    /// Reads a voter's live WAL position over the network. None until
    /// installed; a quorum-sync election then refuses (no vote).
    peer_probe: Option<Arc<dyn PeerWalProbe>>,
    /// This node's own live WAL reading for the vote.
    local_wal: Arc<dyn LiveWalProbe>,
    /// The quorum-sync executor's memory (mark, restart rule). Cleared
    /// by `reset_sync_cache`. Unused unless `quorum_executor_applies`.
    quorum_exec: quorum_sync::QuorumExec,
    /// When the "cluster cannot elect a primary until `/sync` is
    /// relaxed" ERROR was last logged (at most every `QUORUM_STALL_LOG_INTERVAL`).
    quorum_stall_logged_at: Option<std::time::Instant>,
    /// When the `synchronous_commit = off` WARN was last logged.
    commit_off_logged_at: Option<std::time::Instant>,
    /// When the "former leader cannot re-campaign" ERROR was last logged.
    recampaign_logged_at: Option<std::time::Instant>,
    /// What the loop has seen of the leader lock, the DCS and this
    /// node's votes, for the `/replica` stuck rule.
    stuck: stuck::StuckTracker,
    /// Reads the upstream's `GET /wal` (read-only) before a standby
    /// restarts PostgreSQL to follow it. None: only the DCS quorum check runs.
    upstream_reader: Option<Arc<dyn PeerWalProbe>>,
    /// When the "not restarting PostgreSQL to follow" WARN was last logged.
    follow_deferred_logged_at: Option<std::time::Instant>,
    /// When a failed forked-off check was last logged.
    fork_check_logged_at: Option<std::time::Instant>,
    /// The quorum recovery grant this node won the lock with, kept for
    /// the promote of this lock term (the DCS key is deleted at acquisition).
    /// Cleared when the lock is not ours.
    recovery_term: Option<crate::cluster::Recovery>,
}

/// How often the full rewind-hold ERROR is repeated while the node is held.
const REWIND_HOLD_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// How often the "no primary can be elected until `/sync` is relaxed" ERROR
/// is repeated on a leaderless candidate.
const QUORUM_STALL_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
/// How often the `synchronous_commit = off` WARN is repeated.
const SYNCHRONOUS_COMMIT_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(600);

/// Sender half for submitting commands to the HA engine
pub type CommandSender = mpsc::Sender<(ManagementCommand, mpsc::Sender<CommandResponse>)>;

impl Ha {
    pub fn new(
        config: Config,
        dcs: Arc<dyn DcsAdapter>,
        postgresql: Postgresql,
    ) -> (Self, CommandSender) {
        let (cmd_tx, cmd_rx) = mpsc::channel(16);
        let watchdog = crate::watchdog::Watchdog::new(config.watchdog.clone());
        let local_wal: Arc<dyn LiveWalProbe> = Arc::new(postgresql.live_wal_probe());
        let static_timing = config.lease_timing();
        let ha = Self {
            config,
            dcs,
            postgresql,
            cluster: Cluster::empty(),
            is_leader: false,
            is_paused: false,
            dynamic_config_state: DynamicConfigState::new(),
            static_timing,
            applied_pg_params: None,
            cmd_rx,
            pending_switchover: None,
            start_fail_count: 0,
            insufficient_parameters: None,
            applied_sync_standby_names: None,
            sync_pg_list_changed_flush_lsn: None,
            stop_pending: false,
            fenced_unconfirmed: false,
            promote_pending: None,
            pending_history: None,
            timeline_problem_logged: None,
            rewind_hold: false,
            rewind_hold_persisted: false,
            rewind_hold_logged_at: None,
            leader_lease: None,
            fence_deadline_tx: tokio::sync::watch::Sender::new(None),
            state_publisher: None,
            shutting_down: false,
            watchdog,
            wal_sample: std::sync::Mutex::new(None),
            overrides_replayed: std::sync::Mutex::new(None),
            peer_probe: None,
            local_wal,
            quorum_exec: Default::default(),
            quorum_stall_logged_at: None,
            commit_off_logged_at: None,
            recampaign_logged_at: None,
            stuck: stuck::StuckTracker::default(),
            upstream_reader: None,
            follow_deferred_logged_at: None,
            fork_check_logged_at: None,
            recovery_term: None,
        };
        (ha, cmd_tx)
    }

    /// Install the hook that publishes the REST API state from inside a
    /// cycle (see [`StatePublisher`]).
    pub fn set_state_publisher(&mut self, publisher: StatePublisher) {
        self.state_publisher = Some(publisher);
    }

    /// Install the network probe the quorum vote uses to read the voters'
    /// live WAL positions.
    pub fn set_peer_probe(&mut self, probe: Arc<dyn PeerWalProbe>) {
        self.peer_probe = Some(probe);
    }

    /// Install the read-only `GET /wal` reader the follow path uses to confirm
    /// the upstream before restarting PostgreSQL to follow it.
    pub fn set_upstream_reader(&mut self, reader: Arc<dyn PeerWalProbe>) {
        self.upstream_reader = Some(reader);
    }
    /// The REST API state derived from the current HA state.
    pub fn api_snapshot(&self) -> ApiSnapshot {
        let pg_running = self.postgresql.is_running();
        let role = self.postgresql.role().clone();
        // A sample from before PostgreSQL stopped is not served.
        let sample = if pg_running {
            *self
                .wal_sample
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        } else {
            None
        };
        let wal_position = sample.map(|s| s.position);
        // The leader's own record is no reference for a node that holds the lock.
        let leader_wal = if self.is_lock_owner() {
            None
        } else {
            self.cluster
                .leader
                .as_ref()
                .and_then(|l| self.cluster.get_member(&l.name))
                .and_then(|m| m.wal_position)
        };
        let replication_lag = lag::replication_lag_bytes(&role, leader_wal, wal_position);
        let parameter_overrides = self.postgresql.parameter_overrides().to_vec();
        ApiSnapshot {
            timeline: sample.and_then(|s| s.timeline),
            wal_position,
            replication_lag,
            role,
            state: self.advertised_state(),
            pg_running,
            pg_in_recovery: self.postgresql.observed_in_recovery(),
            is_leader: self.is_leader,
            is_paused: self.is_paused,
            pending_restart: self.pending_restart() || !parameter_overrides.is_empty(),
            shutting_down: self.shutting_down,
            rewind_check: self.has_rewind_check_marker(),
            quorum_n: self.quorum_observed_n(),
            leaderless_stuck: self.stuck.is_stuck(
                std::time::Instant::now(),
                std::time::Duration::from_secs(self.dcs.ttl()),
            ),
            election_stalled: self.stuck.election_stalled(),
            replay_stuck: pg_running && self.postgresql.replay_stuck(),
            overrides_replayed: if parameter_overrides.is_empty() {
                None
            } else {
                *self
                    .overrides_replayed
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            },
            parameter_overrides,
            insufficient_parameters: if pg_running {
                None
            } else {
                self.insufficient_parameters.clone()
            },
        }
    }

    /// Run one HA cycle, raced against the leader lease (L5 time bound).
    ///
    /// When the lease expires before the cycle finishes, the cycle is dropped
    /// (a dropped DCS write may still commit later, which is safe, see
    /// docs/invariants.md 1a) and PostgreSQL is fenced without waiting for the
    /// DCS. Not raced in pause mode (W1). An already expired lease fences
    /// before the cycle does anything.
    pub async fn run_cycle_bounded(&mut self) -> CycleResult {
        self.publish_fence_deadline();
        let expiry = lease::wait_for_expiry(self.fence_deadline_tx.subscribe());
        let finished = tokio::select! {
            biased;
            () = expiry => None,
            result = self.run_cycle() => Some(result),
        };
        match finished {
            Some(result) => {
                if !self.is_leader {
                    self.set_leader_lease(None);
                }
                self.reconcile_watchdog().await;
                result
            }
            None => {
                error!(
                    "Leader lease expired before the lock renewal completed; fencing PostgreSQL (immediate stop) without waiting for the DCS"
                );
                let _ = self.fence_for_lost_lease().await;
                CycleResult::Error(
                    "leader lease expired before the lock renewal completed (no DCS answer in time); PostgreSQL fenced".into(),
                )
            }
        }
    }

    /// Run one HA cycle. This is the main decision loop.
    pub async fn run_cycle(&mut self) -> CycleResult {
        // Process any pending management commands
        self.process_commands().await;

        // Step 1: Load cluster state from DCS
        match self.dcs.get_cluster().await {
            Ok(cluster) => {
                self.cluster = cluster;
                self.stuck
                    .observe_leader(std::time::Instant::now(), self.cluster.leader.is_some());
                // Check dynamic config for pause
                self.is_paused = self
                    .cluster
                    .config
                    .as_ref()
                    .and_then(|c| c.data.get("pause"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);

                // D6: the pending promote belongs to one lock term.
                if !self.is_lock_owner() {
                    self.promote_pending = None;
                    self.pending_history = None;
                    self.recovery_term = None;
                    // Another node (or nobody) holds the lock: no lease left
                    // to race; the follower / election paths fence a primary.
                    self.set_leader_lease(None);
                }
            }
            Err(e) => {
                error!("Failed to load cluster from DCS: {e}");
                self.stuck.observe_read_failed(std::time::Instant::now());
                return self.handle_dcs_error().await;
            }
        }

        // Step 1b: Process dynamic configuration changes from DCS /config key
        self.process_dynamic_config().await;
        // Pause mode may have changed (W1: no lease fence while paused).
        self.publish_fence_deadline();

        // Step 2: Ensure we are registered as a member
        if !self.cluster.has_member(&self.config.name) {
            let _ = self.touch_member().await;
        }

        // Step 3: Check data directory. A clone that was interrupted is
        // wiped first, so the node clones again below.
        if let Some(result) = self.heal_interrupted_clone().await {
            return result;
        }
        match self.postgresql.data_directory_empty() {
            Ok(true) => return self.handle_empty_data_dir().await,
            Ok(false) => {} // continue
            Err(e) => {
                return CycleResult::Error(format!("Data directory error: {e}"));
            }
        }

        // Step 4: Check if PostgreSQL is running
        if !self.postgresql.is_running() {
            // Confirmed stopped: a pending demotion stop is no longer pending.
            self.stop_pending = false;
            self.fenced_unconfirmed = false;
            if self.shutting_down {
                // The shutdown releases the lock (after this check) and
                // exits; nothing here may delete the lock or start PostgreSQL.
                return CycleResult::Follower(
                    "PostgreSQL stopped; graceful shutdown finishing".into(),
                );
            }
            return self.handle_postgres_not_running().await;
        }

        // Step 4b: Observe what PostgreSQL is right now. Every decision below
        // that depends on "am I a primary" uses this observation, never the
        // remembered role (see `identity`).
        self.postgresql.observe_recovery().await;
        let role = identity::reconcile_role(self.postgresql.role().clone(), self.pg_identity());
        self.postgresql.set_role(role);

        // Step 4c: a graceful shutdown could not stop PostgreSQL. Without the
        // lock nothing below may campaign, follow or promote: only stop it
        // again. The lock holder renews first (step 5) and then stops it.
        if self.shutting_down && self.stop_pending && !self.is_lock_owner() {
            warn!(
                "Graceful shutdown: PostgreSQL is still running without the leader lock; stopping it again (immediate)"
            );
            let _ = self.retry_pending_stop("immediate").await;
            return CycleResult::Error(
                "graceful shutdown: PostgreSQL stop is still pending (not holding the leader lock)"
                    .into(),
            );
        }

        // Step 5: Main decision branch
        if self.cluster.is_unlocked() {
            self.process_unhealthy_cluster().await
        } else {
            self.process_healthy_cluster().await
        }
    }

    // ─────────────────── Main decision branches ───────────────────

    /// Cluster has a leader — renew lock or follow
    async fn process_healthy_cluster(&mut self) -> CycleResult {
        let lock_owner = self
            .cluster
            .leader
            .as_ref()
            .map(|l| l.name.as_str())
            .unwrap_or("");

        if lock_owner == self.config.name && self.lock_renewal_forbidden() {
            // A fence for a lost lock or lease could not confirm the stop:
            // the lock is not renewed (it expires on its own); keep stopping.
            self.is_leader = false;
            self.set_leader_lease(None);
            warn!(
                "Leader lock is still in our name but PostgreSQL was fenced and not confirmed stopped; not renewing the lock, stopping PostgreSQL again (immediate)"
            );
            let _ = self.retry_pending_stop("immediate").await;
            return CycleResult::Error(
                "fenced PostgreSQL not confirmed stopped; leader lock not renewed".into(),
            );
        }
        if lock_owner == self.config.name {
            // I hold the lock — renew it, but not while my own PostgreSQL
            // is unobserved (the lease then runs out and fences).
            if let Some(result) = self.hold_renewal_until_pg_observed().await {
                return result;
            }
            let leader = self.cluster.leader.as_ref().unwrap().clone();
            let anchor = LeaseAnchor::now();
            let renewed = self
                .dcs
                .update_leader_within(&leader, self.renewal_limit())
                .await;
            if !matches!(renewed, Ok(true)) {
                self.set_leader_lease(None);
            }
            match renewed {
                Ok(true) => {
                    self.is_leader = true;
                    self.extend_leader_lease(anchor);
                    // A switchover stop failed: keep the lock (so nobody else
                    // promotes) and keep fencing, instead of resuming as primary.
                    if self.stop_pending && self.postgresql.is_running() {
                        warn!(
                            "PostgreSQL stop is still pending; holding the leader lock and fencing again"
                        );
                        // W2: the lease is valid, so the watchdog keeps being
                        // petted (reconcile_watchdog) while the stop is retried.
                        let _ = self.retry_pending_stop("fast").await;
                        return CycleResult::Error(
                            "leader lock held but PostgreSQL stop is still pending".into(),
                        );
                    }
                    self.enforce_primary_role().await
                }
                Ok(false) => {
                    // Failed to renew — demote immediately
                    error!("Failed to update leader lock");
                    self.is_leader = false;
                    if self.is_paused {
                        CycleResult::Leader(
                            "continue running as primary in pause mode despite lock failure".into(),
                        )
                    } else {
                        self.demote().await
                    }
                }
                Err(e) => {
                    error!("DCS error during lock renewal: {e}");
                    self.is_leader = false;
                    if self.is_paused {
                        CycleResult::Leader("continue in pause mode despite DCS error".into())
                    } else {
                        self.demote().await
                    }
                }
            }
        } else {
            // I don't hold the lock — follow the appropriate upstream
            self.is_leader = false;
            let owner = lock_owner.to_string();
            self.follow_upstream(&owner).await
        }
    }

    // ─────────────────── Actions ───────────────────

    /// Ensure PostgreSQL is running as primary (or as standby leader in standby cluster mode)
    async fn enforce_primary_role(&mut self) -> CycleResult {
        // Check if we are in standby cluster mode
        let is_standby = StandbyCluster::is_standby_cluster(&self.dynamic_config_state.last_config);

        if is_standby {
            return self.enforce_standby_leader_role().await;
        }

        let identity = self.pg_identity();
        match identity::leader_action(identity) {
            LeaderAction::Hold => {
                if self.lease_lost() {
                    return self.fence_at_lease_check("reporting the leader role").await;
                }
                // W2: a primary under the lock is always covered by the
                // watchdog (e.g. pg-ha restarted while PostgreSQL ran).
                if let Err(e) = self.arm_watchdog() {
                    error!("Not staying primary: {e}");
                    self.set_leader_lease(None);
                    return self
                        .fence_at_lease_check("activating the required watchdog")
                        .await;
                }
                self.postgresql.set_role(MemberRole::Primary);
                let _ = self.touch_member().await;
                // D6: /timeline must not be below this primary's timeline.
                self.record_cluster_timeline().await;
                self.enforce_synchronous_replication().await;
                // Best effort and last: never changes the cycle result.
                self.append_pending_history().await;
                CycleResult::Leader(format!(
                    "no action. I am ({}), the leader with the lock",
                    self.config.name
                ))
            }
            LeaderAction::Promote => self.promote_and_confirm().await,
            LeaderAction::Relinquish => self.relinquish_unmanaged_recovery().await,
            LeaderAction::Wait => {
                let _ = self.touch_member().await;
                CycleResult::Error(format!(
                    "holding the leader lock but PostgreSQL is {}; not acting as primary this cycle",
                    identity.describe()
                ))
            }
        }
    }

    /// Identity of the local PostgreSQL from this cycle's observation.
    fn pg_identity(&self) -> PgIdentity {
        PgIdentity::classify(
            self.postgresql.observed_in_recovery(),
            self.has_standby_signal(),
        )
    }

    /// Member state to advertise in DCS and the REST API (see
    /// [`identity::advertised_state`]).
    pub fn advertised_state(&self) -> crate::cluster::MemberState {
        let state = identity::advertised_state(
            self.postgresql.is_running(),
            self.postgresql.state(),
            self.pg_identity(),
        );
        // A standby whose replay is stuck is not a node peers may elect, count
        // or switch over to.
        if state == crate::cluster::MemberState::Running && self.postgresql.replay_stuck() {
            return crate::cluster::MemberState::Unknown;
        }
        state
    }

    /// Promote a standby pg-ha configured, then confirm by observation.
    ///
    /// `pg_ctl promote` succeeding is not enough to claim primary: the role
    /// becomes `Primary` only after `pg_is_in_recovery()` returns false.
    async fn promote_and_confirm(&mut self) -> CycleResult {
        // W2: arm the watchdog before PostgreSQL can become writable, and
        // before the pending promote is written (a pending entry this node
        // cannot complete would keep every other node out). PostgreSQL is
        // still a standby, so the lock can be given back at once.
        if let Err(e) = self.arm_watchdog() {
            error!("Not promoting: {e}; releasing the leader lock (PostgreSQL is still a standby)");
            self.release_lock_as_standby().await;
            return CycleResult::Error(format!("not promoting: {e}"));
        }
        if let Err(e) = self.pre_promote_sync().await {
            error!("Not promoting: {e}; releasing the leader lock (PostgreSQL is still a standby)");
            self.release_lock_as_standby().await;
            return CycleResult::Error(format!("not promoting: {e}"));
        }

        // D6 (I2): record a pending promote before promoting, so no other
        // node campaigns on the base timeline while this one may be creating
        // the next. If the write fails, do not promote.
        let pending = match self.record_pending_promote().await {
            Ok(p) => p,
            Err(e) => {
                error!("Not promoting: {e}");
                return CycleResult::Error(format!("not promoting: {e}"));
            }
        };

        if self.lease_lost() {
            return self.fence_at_lease_check("pg_ctl promote").await;
        }
        info!("Promoting PostgreSQL from standby to primary (holding the leader lock)");
        if let Err(e) = self.postgresql.promote().await {
            error!("pg_ctl promote failed: {e}");
            return CycleResult::Error(format!("Promote failed: {e}"));
        }

        self.postgresql.observe_recovery().await;
        let identity = self.pg_identity();
        if identity != PgIdentity::Primary {
            error!(
                "pg_ctl promote reported success but PostgreSQL is {}",
                identity.describe()
            );
            let _ = self.touch_member().await;
            return CycleResult::Error(format!(
                "promote reported success but PostgreSQL is {}; not acting as primary",
                identity.describe()
            ));
        }

        self.postgresql.set_role(MemberRole::Primary);
        // D6: record the timeline PostgreSQL actually created. A failure is
        // retried by the Hold path; the pending entry keeps others out
        // meanwhile.
        self.confirm_promote(&pending).await;
        let _ = self.touch_member().await;
        self.enforce_synchronous_replication().await;
        info!("PostgreSQL promoted to primary and confirmed out of recovery");
        CycleResult::Leader(format!(
            "promoted to primary. I am ({}), the leader with the lock",
            self.config.name
        ))
    }

    /// The lock holder is in a recovery pg-ha did not create: stop PostgreSQL
    /// first (L5), then give the lock back so a node pg-ha manages can take
    /// over, and leave this node to the operator. Never promote it: nothing
    /// proves it should become primary. With `recovery.signal`, do not write
    /// `standby.signal` (operator PITR intent). Without either signal, write
    /// demotion config before the stop (D2). A failed stop keeps the lock and
    /// sets `stop_pending` (same as switchover / graceful shutdown).
    ///
    /// In pause mode the lock is kept (W1: no automatic failover), but the
    /// node still does not claim primary.
    async fn relinquish_unmanaged_recovery(&mut self) -> CycleResult {
        let has_recovery_signal = self.has_recovery_signal();
        let cause = if has_recovery_signal {
            "recovery.signal present (archive or point-in-time recovery)"
        } else {
            "neither standby.signal nor recovery.signal present"
        };

        if self.is_paused {
            warn!(
                cause,
                "Holding the leader lock while PostgreSQL is in recovery pg-ha did not create; \
                 paused, so keeping the lock but not acting as primary"
            );
            let _ = self.touch_member().await;
            return CycleResult::Error(format!(
                "holding the leader lock in unmanaged recovery ({cause}); paused, not acting as primary"
            ));
        }

        error!(
            cause,
            "Holding the leader lock while PostgreSQL is in recovery pg-ha did not create; \
             stopping PostgreSQL before releasing the lock. Operator action required: finish \
             the recovery and promote manually, or recreate standby.signal to hand the node \
             back to pg-ha"
        );

        let stop_result = if has_recovery_signal {
            self.stop_preserving_recovery_intent("fast").await
        } else {
            if let Err(e) = self
                .prepare_demotion(None, Some("unmanaged recovery without standby.signal"))
                .await
            {
                error!(
                    "Failed to write standby configuration before stopping PostgreSQL: {e}; stopping it anyway"
                );
            }
            self.stop_after_demotion_write("fast").await
        };

        if stop_result.is_err() || self.postgresql.is_running() {
            let _ = self.touch_member().await;
            return CycleResult::Error(format!(
                "holding the leader lock in unmanaged recovery ({cause}); stop failed, fencing until stopped"
            ));
        }

        if !self.release_leader_lock_if_stopped().await {
            let _ = self.touch_member().await;
            return CycleResult::Error(format!(
                "stopped PostgreSQL in unmanaged recovery ({cause}), but the leader lock was not released"
            ));
        }

        let _ = self.touch_member().await;
        CycleResult::Error(format!(
            "released leader lock: PostgreSQL in unmanaged recovery ({cause}); operator action required"
        ))
    }

    /// Apply synchronous replication settings when this node is the primary,
    /// in the Patroni-aligned two-phase form.
    ///
    /// The invariant at every step is: the set of names published in DCS
    /// `/sync` is always a SUBSET of PostgreSQL's `synchronous_standby_names`.
    /// Writes have a fixed, asymmetric order so the invariant holds even if a
    /// cycle is interrupted between the two writes:
    ///
    /// * REMOVING a standby: first shrink DCS `/sync`, THEN shrink the PG list.
    /// * ADDING a standby: first grow the PG list and confirm the new standby
    ///   has caught up, THEN grow DCS `/sync`.
    ///
    /// On a `replication_status` error no change is made this cycle (neither
    /// PG nor `/sync` is touched), exactly like a `wal_status` failure.
    async fn enforce_synchronous_replication(&mut self) {
        // An unparseable stored /config with no valid baseline says nothing
        // about synchronous replication. Leave PostgreSQL and /sync alone:
        // acting on the default (async) would switch it off silently.
        if self.sync_config_unresolved() {
            return;
        }
        if self.quorum_executor_applies() {
            return self.enforce_quorum_sync().await;
        }
        let cfg = &self.dynamic_config_state.last_config;
        // The executor above took every Quorum cycle, so here it is Sync or Async.
        let enabled = cfg.sync_mode() == SynchronousMode::Sync;
        let strict = cfg.synchronous_mode_strict.unwrap_or(false);
        let count = cfg.synchronous_node_count.unwrap_or(1) as usize;
        let threshold = cfg.maximum_lag_on_syncnode;

        // The /sync voters this node is allowed to treat as "already published".
        // At promote time /sync may still hold the OLD leader's voters; a node
        // that is not the recorded /sync leader must treat voters as EMPTY so a
        // freshly promoted primary first publishes an empty/own-only /sync and
        // re-adds standbys only after they catch up.
        let current_voters: Vec<String> = match self.cluster.sync_state.as_ref() {
            Some(s) if s.leader.eq_ignore_ascii_case(&self.config.name) => s
                .sync_standby_names()
                .into_iter()
                .map(|n| n.to_string())
                .collect(),
            _ => Vec::new(),
        };

        // Desired PG value. Sync disabled -> empty (async, no sync standbys).
        let (desired_pg, snapshot_primary_flush_lsn, snapshot) = if !enabled {
            (String::new(), None, None)
        } else {
            // Real replication snapshot from pg_stat_replication; on error make
            // no change this cycle (treat like a wal_status failure).
            let snapshot = match self.postgresql.replication_status().await {
                Ok(s) => s,
                Err(e) => {
                    warn!("Failed to read replication_status; no sync change this cycle: {e}");
                    return;
                }
            };

            // This path is Priority (FIRST N) only: Quorum (ANY N) is handled
            // by the executor in `ha/quorum_sync.rs` before we get here.
            let manager = SyncManager::new(SyncMode::Priority, count, strict);
            let desired = match manager.compute_sync_standby_names(
                &self.cluster.members,
                &self.config.name,
                &snapshot,
                threshold,
                &current_voters,
            ) {
                Some(v) => v,
                None => return,
            };
            (desired, Some(snapshot.primary_flush_lsn), Some(snapshot))
        };

        let desired_names = Self::extract_names_from_sync_value(Some(desired_pg.as_str()));
        let current_sync_names = Self::sync_name_set(&current_voters);

        // Idempotent short-circuit: PG already carries the desired list AND
        // /sync already names exactly the desired set.
        if self.applied_sync_standby_names.as_deref() == Some(desired_pg.as_str())
            && current_sync_names == desired_names
        {
            return;
        }

        // ── Phase 1: REMOVALS — shrink DCS /sync before shrinking the PG list ──
        // Anything currently in /sync but no longer desired is dropped from
        // /sync first, so /sync never names a standby PG is about to stop
        // waiting on.
        if !current_sync_names.is_subset(&desired_names) {
            let reduced: std::collections::BTreeSet<String> = current_sync_names
                .intersection(&desired_names)
                .cloned()
                .collect();
            if !self.write_sync_state(&reduced, enabled, count).await {
                return;
            }
        }

        // ── Phase 2: update the PG list (ALTER SYSTEM) if it changed ──
        if self.applied_sync_standby_names.as_deref() != Some(desired_pg.as_str()) {
            if let Err(e) = self
                .postgresql
                .set_synchronous_standby_names(&desired_pg)
                .await
            {
                warn!("Failed to set synchronous_standby_names: {e}");
                return;
            }
            self.applied_sync_standby_names = Some(desired_pg);
            // Record the primary flush LSN at the moment the PG list changed;
            // a newly ADDED standby must catch up to at least this mark before
            // it is published into /sync.
            self.sync_pg_list_changed_flush_lsn = snapshot_primary_flush_lsn;
        }

        // ── Phase 3: ADDITIONS — grow DCS /sync only for caught-up standbys ──
        // The desired set now matches the PG list. Publish into /sync only the
        // desired standbys that have confirmed catch-up; names still catching
        // up stay out of /sync and are re-tried next cycle.
        let publishable: std::collections::BTreeSet<String> = desired_names
            .iter()
            .filter(|name| {
                current_sync_names.contains(*name)
                    || self.sync_standby_caught_up(name, snapshot.as_ref(), threshold)
            })
            .cloned()
            .collect();

        if publishable != current_sync_names {
            let _ = self.write_sync_state(&publishable, enabled, count).await;
        }
    }

    /// Whether a desired standby has caught up enough to be published into
    /// `/sync`: its `flush_lsn` must reach the primary flush LSN recorded when
    /// the PG list last changed, within `maximum_lag_on_syncnode`.
    ///
    /// Returns `false` when there is no snapshot (sync disabled) or no
    /// recorded mark yet. A missing snapshot row for the name means it is not
    /// streaming, so it is not caught up.
    fn sync_standby_caught_up(
        &self,
        name: &str,
        snapshot: Option<&crate::postgresql::ReplicationSnapshot>,
        threshold: Option<u64>,
    ) -> bool {
        let Some(snapshot) = snapshot else {
            return false;
        };
        let Some(mark) = self.sync_pg_list_changed_flush_lsn else {
            return false;
        };
        let Some(row) = snapshot
            .replicas
            .iter()
            .find(|r| r.application_name.eq_ignore_ascii_case(name))
        else {
            return false;
        };
        let allowed = threshold.unwrap_or(0);
        mark.saturating_sub(row.flush_lsn) <= allowed
    }

    /// Serialize and write a `/sync` state holding exactly `names`.
    /// Returns false (and logs) on a serialize or DCS write failure, so the
    /// caller aborts the rest of the cycle.
    async fn write_sync_state(
        &mut self,
        names: &std::collections::BTreeSet<String>,
        enabled: bool,
        count: usize,
    ) -> bool {
        let sync_standby = if names.is_empty() {
            None
        } else {
            Some(names.iter().cloned().collect::<Vec<_>>().join(","))
        };
        let state = SyncState {
            leader: self.config.name.clone(),
            sync_standby,
            quorum: if enabled { count as u32 } else { 0 },
            // Not wired. Priority is the only kind ever written.
            kind: crate::cluster::SyncKind::Priority,
        };
        match serde_json::to_string(&state) {
            Ok(json) => {
                if let Err(e) = self.dcs.set_sync_value(&json).await {
                    warn!("Failed to write /sync: {e}");
                    return false;
                }
                true
            }
            Err(e) => {
                warn!("Failed to serialize SyncState: {e}");
                false
            }
        }
    }

    /// The comma-separated `/sync` member names as a case-folded set (for
    /// subset / equality checks against the desired set).
    fn sync_name_set(names: &[String]) -> std::collections::BTreeSet<String> {
        names.iter().map(|n| n.to_ascii_lowercase()).collect()
    }

    /// Parse the member names out of a `synchronous_standby_names` value into a
    /// case-folded set. Handles the quoted `FIRST N ("a","b")` form produced by
    /// `SyncManager`, the bare `FIRST N (a,b)` form, `"*"`, and the empty
    /// (async) value.
    ///
    /// `"*"` means "any connected standby" and is not a concrete member, so it
    /// yields an empty set. The strict no-eligible placeholder names a member
    /// that matches no real node, so it correctly never becomes a voter.
    fn extract_names_from_sync_value(pg_value: Option<&str>) -> std::collections::BTreeSet<String> {
        let mut set = std::collections::BTreeSet::new();
        let Some(pg_value) = pg_value else {
            return set;
        };
        let pg_value = pg_value.trim();
        if pg_value.is_empty() || pg_value == "*" {
            return set;
        }
        // Extract the parenthesized list; everything before it is `FIRST N` /
        // `ANY N`. A value with no parentheses carries no member names.
        let (Some(start), Some(end)) = (pg_value.find('('), pg_value.rfind(')')) else {
            return set;
        };
        for raw in pg_value[start + 1..end].split(',') {
            // Strip surrounding double quotes and un-double embedded quotes,
            // reversing SyncManager's quote_ident.
            let name = raw.trim();
            let name = name.strip_prefix('"').unwrap_or(name);
            let name = name.strip_suffix('"').unwrap_or(name);
            let name = name.replace("\"\"", "\"");
            let name = name.trim();
            if !name.is_empty() {
                set.insert(name.to_ascii_lowercase());
            }
        }
        set
    }
    /// Enforce standby leader role: hold leader lock but replicate from remote.
    ///
    /// In standby cluster mode, the leader does NOT promote to primary.
    /// Instead it maintains streaming replication from the configured remote source.
    async fn enforce_standby_leader_role(&mut self) -> CycleResult {
        let standby_config =
            match StandbyCluster::get_config(&self.dynamic_config_state.last_config) {
                Some(cfg) => cfg.clone(),
                None => {
                    // Config disappeared mid-cycle — treat as cascade promote needed
                    return CycleResult::Leader(
                        "standby_cluster config missing — cascade promote may be needed".into(),
                    );
                }
            };

        // Verify PostgreSQL is replicating from the remote source
        let repl_user = &self.config.postgresql.replication.username.clone();
        let repl_pass = self.config.postgresql.replication.password.clone();

        let follow_ok = StandbyCluster::enforce_follow_remote_member(
            &standby_config,
            &self.postgresql,
            repl_user,
            repl_pass.as_deref(),
        );

        match follow_ok {
            Ok(true) => {
                // Only a server observed in recovery is a standby leader.
                self.postgresql.set_role(MemberRole::StandbyLeader);
                let _ = self.touch_member().await;
                // D6: the remote's timeline this cluster follows is its latest.
                self.record_standby_leader_timeline().await;
                CycleResult::Leader(format!(
                    "no action. I am ({}), the standby leader replicating from {}:{}",
                    self.config.name, standby_config.host, standby_config.port
                ))
            }
            Ok(false) => {
                let _ = self.touch_member().await;
                CycleResult::Leader(format!(
                    "standby leader ({}), reconfiguration needed for remote {}:{}",
                    self.config.name, standby_config.host, standby_config.port
                ))
            }
            Err(e) => CycleResult::Error(format!("Failed to enforce standby leader role: {e}")),
        }
    }

    /// Demote from primary — stop PostgreSQL to prevent split-brain.
    ///
    /// standby.signal and the rewind-check marker are written first (D2), and
    /// primary_conninfo is removed because the new leader is unknown (D3). A
    /// failed write still stops PostgreSQL (L5 first) and reports an error.
    async fn demote(&mut self) -> CycleResult {
        warn!("Demoting: writing standby.signal, then stopping PostgreSQL immediately");
        self.reset_sync_cache();
        let written = self
            .prepare_demotion(None, Some("demoted after losing the leader lock"))
            .await;
        if let Err(e) = &written {
            error!(
                "Failed to write standby configuration before demotion: {e}; stopping PostgreSQL anyway"
            );
        }
        // A failed stop is logged and recorded in stop_pending.
        let stopped = self.stop_after_demotion_write("immediate").await;
        self.fenced_unconfirmed = stopped.is_err();
        self.postgresql.set_role(MemberRole::Replica);
        match written {
            Ok(()) => CycleResult::Follower(
                "demoted self because failed to update leader lock in DCS".into(),
            ),
            Err(e) => CycleResult::Error(format!(
                "demoted self because failed to update leader lock in DCS, but standby configuration could not be written: {e}"
            )),
        }
    }

    /// Handle case when PostgreSQL is not running
    async fn handle_postgres_not_running(&mut self) -> CycleResult {
        // If we hold the lock but PG is down, release it. A failed delete
        // leaves the lock possibly still ours: do not start. The next cycle
        // retries. Starting as a standby and then seeing our own lock promotes
        // this node (timeline +1) and undoes a switchover whose delete failed.
        if self.is_lock_owner() {
            if self.is_paused {
                return CycleResult::Leader("postgres not running (paused)".into());
            }
            if let Some(leader) = self.cluster.leader.clone() {
                info!("Releasing leader lock because PostgreSQL is not running");
                match self.dcs.delete_leader(&leader).await {
                    Ok(true) => {
                        info!("Leader lock released after PostgreSQL stopped");
                        self.is_leader = false;
                        self.reset_sync_cache();
                    }
                    Ok(false) => {
                        // CAS: the key is already gone, or it is no longer ours.
                        info!("Leader lock was not ours while PostgreSQL was down");
                        self.is_leader = false;
                        self.reset_sync_cache();
                    }
                    Err(e) => {
                        error!(
                            "Not starting PostgreSQL: the leader lock may still be ours ({e}). Releasing it again next cycle"
                        );
                        return CycleResult::Error(format!(
                            "not starting PostgreSQL: leader lock release failed: {e}"
                        ));
                    }
                }
            }
        }

        if self.is_paused {
            return CycleResult::Follower("postgres is not running (paused)".into());
        }

        // D6 / 2A first: data of an older history generation is never
        // started, followed or rewound (also not by D5 Rebuild).
        if let Some(r) = self.enforce_generation().await {
            return r;
        }
        // D5: a node held after a pg_rewind failure is never started.
        if let Some(r) = self.enforce_rewind_hold().await {
            return r;
        }

        // If PG has failed to start multiple times (e.g., timeline mismatch after failover),
        // trigger a rejoin via pg_rewind instead of endlessly retrying start.
        // Only against the lock holder (A12: rejoin_as_replica checks that it
        // is ready); without a leader, keep starting it as a standby.
        if self.start_fail_count >= 3 && self.has_standby_signal() {
            let fail_count = self.start_fail_count;
            self.start_fail_count = 0;
            let leader_name = self
                .cluster
                .leader_name()
                .map(str::to_owned)
                .filter(|n| n != &self.config.name);
            if let Some(name) = leader_name {
                warn!(
                    fail_count,
                    "PostgreSQL failed to start {fail_count} times — triggering rejoin via pg_rewind"
                );
                return self.rejoin_as_replica(&name).await;
            }
        }

        // D1: pg-ha starts PostgreSQL as a primary only while holding the
        // leader lock. A failed release returned above. Reaching here means
        // the lock is not ours, so PostgreSQL starts as a standby.
        if let Err(e) = self.prepare_standby_start().await {
            error!(
                "Not starting PostgreSQL: could not write the standby configuration ({e}). pg-ha starts PostgreSQL as a primary only while holding the leader lock; retrying next cycle"
            );
            return CycleResult::Error(format!(
                "not starting PostgreSQL: standby configuration could not be written: {e}"
            ));
        }
        info!("Starting PostgreSQL as a standby (not holding the leader lock)");
        match self.postgresql.start().await {
            Ok(()) => {
                self.start_fail_count = 0;
                self.insufficient_parameters = None;
                CycleResult::Follower("started PostgreSQL, recovering".into())
            }
            Err(e) => {
                // A parameter lower than the primary's is not a start failure:
                // rejoin, rewind and reclone cannot change it. Retry next cycle.
                if let Some(p) = self.postgresql.take_insufficient_parameters_blocked() {
                    let msg = format!(
                        "PostgreSQL refused: {} is {} here but the primary needs {}; restart this node after the primary was restarted with the lower value and this node has replayed the change",
                        p.name, p.local, p.required
                    );
                    self.insufficient_parameters = Some(p);
                    return CycleResult::Error(msg);
                }
                self.insufficient_parameters = None;
                self.start_fail_count += 1;
                CycleResult::Error(format!(
                    "Failed to start PostgreSQL: {e} (attempt {})",
                    self.start_fail_count
                ))
            }
        }
    }

    /// Handle empty data directory — bootstrap or clone using the Bootstrap module
    async fn handle_empty_data_dir(&mut self) -> CycleResult {
        if self.is_paused {
            return CycleResult::Follower("data directory empty (paused)".into());
        }

        if self.cluster.is_unlocked() && self.cluster.initialize.is_none() {
            // W2: the bootstrap winner starts PostgreSQL as a primary at once;
            // a node whose required watchdog cannot be armed leaves the race
            // to the others (it would be fenced right after).
            if self.watchdog_blocks_leadership() {
                let _ = self.touch_member().await;
                return CycleResult::Follower(
                    "not bootstrapping: the watchdog is required but cannot be used on this node; waiting for another node to initialize the cluster".into(),
                );
            }
            // No cluster exists yet — race for initialization via Bootstrap
            let mut bootstrap = Bootstrap::new(&self.config, &mut self.postgresql, &self.dcs);
            match bootstrap.bootstrap_new_cluster().await {
                BootstrapResult::InitializedAsPrimary => {
                    // A fresh initdb starts out of recovery; confirm before
                    // recording the role, like every other path to Primary.
                    self.postgresql.observe_recovery().await;
                    if self.postgresql.is_observed_primary() {
                        self.postgresql.set_role(MemberRole::Primary);
                    }
                    let anchor = LeaseAnchor::now();
                    match self.dcs.attempt_to_acquire_leader().await {
                        Ok(true) => {
                            self.is_leader = true;
                            self.extend_leader_lease(anchor);
                            let _ = self.touch_member().await;
                            CycleResult::Leader("bootstrapped new cluster as leader".into())
                        }
                        _ => {
                            // Lock acquisition failed — another node may have won the race.
                            // We still bootstrapped PG, but we're not the confirmed leader.
                            // Next cycle will sort out who holds the lock.
                            self.is_leader = false;
                            CycleResult::Acquiring(
                                "bootstrapped but failed to acquire leader lock".into(),
                            )
                        }
                    }
                }
                BootstrapResult::LostRace => {
                    CycleResult::Acquiring("lost initialization race, waiting".into())
                }
                BootstrapResult::Failed(e) => CycleResult::Error(format!("Bootstrap failed: {e}")),
                BootstrapResult::ClonedAsReplica => {
                    // Shouldn't happen during bootstrap_new_cluster, but handle gracefully
                    CycleResult::Follower("cloned as replica".into())
                }
            }
        } else if self.cluster.has_member(&self.config.name)
            || !self.cluster.members.is_empty()
            || self.cluster.leader.is_some()
        {
            // Cluster exists — clone from an existing member
            let cluster_clone = self.cluster.clone();
            let mut bootstrap = Bootstrap::new(&self.config, &mut self.postgresql, &self.dcs);
            match bootstrap.clone_from_member(&cluster_clone).await {
                // D1: ClonedAsReplica means standby.signal and primary_conninfo
                // were written (Bootstrap::configure_clone); a failed write
                // returns Failed, so PostgreSQL is not started.
                BootstrapResult::ClonedAsReplica => match self.postgresql.start().await {
                    Ok(()) => {
                        self.postgresql.set_role(MemberRole::Replica);
                        // The clone's postgresql.auto.conf came from the source.
                        self.reset_sync_cache();
                        CycleResult::Follower("cloned and started as replica".into())
                    }
                    Err(e) => CycleResult::Error(format!("Start after clone failed: {e}")),
                },
                BootstrapResult::Failed(e) => CycleResult::Error(format!("Clone failed: {e}")),
                _ => CycleResult::Acquiring("waiting for leader to clone from".into()),
            }
        } else {
            CycleResult::Acquiring("waiting for leader to clone from".into())
        }
    }

    /// Handle DCS communication failure.
    ///
    /// Under the embedded `RaftDcs`, `get_cluster` is a local read that returns
    /// `Err` only on a Raft learner that has lost contact with the Raft leader
    /// (its copy of the state may be stale); a voting node never gets here. When
    /// a DCS read fails while we hold
    /// the leader lock the only safe action is to demote and prevent
    /// split-brain. The "stay primary by confirming topology over REST"
    /// (Patroni failsafe) behaviour is intentionally absent: unreachable
    /// consensus is handled, more conservatively, by lease-expiry fencing
    /// (L5 time bound, see `run_cycle_bounded`).
    async fn handle_dcs_error(&mut self) -> CycleResult {
        if self.is_leader {
            // DCS read failed while we hold the leader lock: demote to prevent
            // split-brain.
            warn!("DCS unreachable while holding leader lock - demoting to prevent split-brain");
            self.is_leader = false;
            self.reset_sync_cache();
            let written = self
                .prepare_demotion(None, Some("demoted because the DCS is unreachable"))
                .await;
            if let Err(e) = &written {
                error!(
                    "Failed to write standby configuration before DCS-error demotion: {e}; stopping PostgreSQL anyway"
                );
            }
            let stopped = self.stop_after_demotion_write("fast").await;
            self.fenced_unconfirmed = stopped.is_err();
            self.postgresql.set_role(MemberRole::Replica);
            match written {
                Ok(()) => {
                    CycleResult::Error("DCS unreachable: demoted to prevent split-brain".into())
                }
                Err(e) => CycleResult::Error(format!(
                    "DCS unreachable: demoted to prevent split-brain, but standby configuration could not be written: {e}"
                )),
            }
        } else {
            // A demotion stop failed earlier: keep trying to stop PostgreSQL
            // even while the DCS is unreachable (A19).
            if self.stop_pending && self.postgresql.is_running() {
                let _ = self.retry_pending_stop("fast").await;
            }
            CycleResult::Error("DCS unreachable".into())
        }
    }

    // ─────────────────── Dynamic Configuration ───────────────────

    /// Read the /config key from DCS and process any changes.
    /// - HA parameter changes are applied immediately to the running config.
    /// - PG reload-only params trigger pg_ctl reload.
    /// - PG restart-needed params set the pending_restart flag.
    async fn process_dynamic_config(&mut self) {
        let config_value = match self.dcs.get_config_value().await {
            Ok(Some(val)) => val,
            Ok(None) => {
                // No config key in DCS: the default (async) is a legitimate baseline.
                self.dynamic_config_state.note_absent();
                return;
            }
            Err(e) => {
                // With a baseline the last valid config stays in force. With
                // none, `last_config` is only the type default (async), so the
                // node must not act on it: same safe state as an invalid
                // document without a baseline, until a read succeeds.
                if self.dynamic_config_state.has_baseline {
                    warn!("Failed to read /config from DCS: {e}");
                } else if self
                    .dynamic_config_state
                    .note_read_error(std::time::Instant::now())
                {
                    error!(
                        "Failed to read /config from DCS and no valid configuration is known yet: not changing synchronous replication and not campaigning until a read succeeds: {e}"
                    );
                }
                return;
            }
        };

        let new_config: GlobalConfig = match serde_json::from_str(&config_value) {
            Ok(c) => c,
            Err(e) => {
                // Never apply a document that does not parse, and never fall
                // back to the defaults: that would turn synchronous
                // replication off silently. The last valid config stays.
                let reason = e.to_string();
                let had_baseline = self.dynamic_config_state.has_baseline;
                if self.dynamic_config_state.note_invalid(
                    &config_value,
                    reason.clone(),
                    std::time::Instant::now(),
                ) {
                    if had_baseline {
                        error!(
                            "invalid /config in DCS, NOT applied (keeping the last valid configuration): {reason}"
                        );
                    } else {
                        error!(
                            "invalid /config in DCS, NOT applied (no valid configuration known yet: not changing synchronous replication and not campaigning until it is fixed with PUT /config): {reason}"
                        );
                    }
                }
                return;
            }
        };

        // Also update pause from the parsed GlobalConfig
        if let Some(pause) = new_config.pause {
            self.is_paused = pause;
        }

        let changes = self
            .dynamic_config_state
            .apply_new_config(new_config.clone());

        // Apply HA parameter changes immediately. Lock TTL and DCS write
        // timeout live in the DCS adapter: keep them aligned with the lease
        // (which uses dcs.ttl()), not only the HA memory copy. A key that was
        // removed from /config goes back to this node's own configuration.
        if changes.ha_params_changed {
            let timing = new_config.lease_timing(self.static_timing);
            self.config.loop_wait = timing.loop_wait;
            self.config.ttl = timing.ttl;
            self.config.retry_timeout = timing.retry_timeout;
            self.dcs
                .set_lock_timing(self.config.ttl, self.config.retry_timeout);
        }

        self.apply_pg_parameters(&new_config).await;
    }

    /// Make PostgreSQL's settings match `/config` `postgresql.parameters`
    /// (see [`Postgresql::apply_parameters`]). Runs every cycle but does
    /// nothing while this process has already applied the same parameters; a
    /// PostgreSQL that is not running, or does not answer, is retried next
    /// cycle. A value PostgreSQL rejects is logged once and not retried.
    async fn apply_pg_parameters(&mut self, config: &GlobalConfig) {
        let desired = crate::dynamic_config::pg_parameters(config);
        let plan = crate::dynamic_config::plan_pg_params(self.applied_pg_params.as_ref(), &desired);
        if plan.is_empty() {
            self.applied_pg_params.get_or_insert(desired);
            return;
        }
        if !self.postgresql.is_running() {
            return;
        }
        info!(
            set = ?plan.set.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            reset = ?plan.reset,
            "Applying PostgreSQL parameters from /config"
        );
        match self.postgresql.apply_parameters(&plan).await {
            Ok(rejected) => {
                for (name, reason) in &rejected {
                    error!(
                        "PostgreSQL rejected /config parameter '{name}': {reason}; it is not applied (fix it with PATCH /config)"
                    );
                }
                self.applied_pg_params = Some(desired);
            }
            Err(e) => warn!("Applying /config postgresql.parameters failed, will retry: {e}"),
        }
    }

    // ─────────────────── Public accessors ───────────────────

    /// Whether this node currently holds the leader lock
    pub fn is_leader(&self) -> bool {
        self.is_leader
    }

    /// Whether the cluster is in pause mode
    pub fn is_paused(&self) -> bool {
        self.is_paused
    }

    /// Whether the cluster is operating in standby mode
    pub fn is_standby_cluster(&self) -> bool {
        StandbyCluster::is_standby_cluster(&self.dynamic_config_state.last_config)
    }

    /// Whether a PostgreSQL restart is pending due to parameter changes
    pub fn pending_restart(&self) -> bool {
        self.dynamic_config_state.pending_restart
    }

    /// Get the dynamic config state (for API to read pending_restart info)
    pub fn dynamic_config_state(&self) -> &DynamicConfigState {
        &self.dynamic_config_state
    }

    /// Get current cluster state
    pub fn cluster(&self) -> &Cluster {
        &self.cluster
    }

    /// Get PostgreSQL reference
    pub fn postgresql(&self) -> &Postgresql {
        &self.postgresql
    }

    /// Get config reference
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Trigger cascade promote: remove standby_cluster config and promote to full primary.
    /// Only valid when the node is the standby leader.
    pub async fn cascade_promote(&mut self) -> std::result::Result<(), String> {
        if !self.is_leader {
            return Err("Cannot cascade promote: not the leader".into());
        }
        if !self.is_standby_cluster() {
            return Err("Cannot cascade promote: not in standby cluster mode".into());
        }

        let current_config = self.dynamic_config_state.last_config.clone();
        match StandbyCluster::cascade_promote(&self.dcs, &mut self.postgresql).await {
            Ok(()) => {
                // Update local dynamic config state to reflect removal
                let mut new_config = current_config;
                new_config.standby_cluster = None;
                self.dynamic_config_state.apply_new_config(new_config);
                Ok(())
            }
            Err(e) => Err(format!("Cascade promote failed: {e}")),
        }
    }
}

#[cfg(test)]
mod fake_pg;

#[cfg(test)]
mod tests;
