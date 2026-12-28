//! Helper methods: member heartbeat, standby signal detection, reconfiguration guard,
//! upstream reading, and lock ownership verification.

use tracing::{error, info, warn};

use crate::error::Result;
use crate::node_state;
use crate::standby_config;
use crate::timeline_files;

use crate::cluster::MemberRole;

use super::lease::{LeaderLease, LeaseAnchor};
use super::{CycleResult, Ha, LEASE_EXPIRED_REASON, identity, lineage};

/// This node's I3 verdict (D6), including the operator override.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum OwnEligibility {
    Eligible,
    Ineligible(lineage::Ineligible),
    /// `pg-ha.accept_timeline_loss` is present and nobody else may campaign:
    /// campaign anyway, accepting the loss of the newer history.
    Override(lineage::Ineligible),
    /// The override file is present but `eligible` may campaign.
    OverrideIgnored {
        why: lineage::Ineligible,
        eligible: String,
    },
}

/// Cycle result while a node is held after a pg_rewind failure (D5).
/// How often a lock holder that cannot observe its PostgreSQL tries again.
const UNOBSERVED_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

const REWIND_HOLD_RESULT: &str =
    "PostgreSQL stopped after a pg_rewind failure; operator action required (see the ERROR log)";

impl Ha {
    /// Writes standby.signal + primary_conninfo (None removes it) and forgets
    /// the applied synchronous_standby_names (D7). Runs in spawn_blocking.
    ///
    /// An upstream conn_url without `host=` is treated as an unknown leader:
    /// primary_conninfo is removed rather than pointed at a guessed address.
    pub(super) async fn write_standby_config(
        &mut self,
        upstream_conn_url: Option<&str>,
    ) -> std::io::Result<()> {
        self.reset_sync_cache();

        let upstream = upstream_conn_url.and_then(|url| {
            let built = standby_config::build_primary_conninfo(
                url,
                &self.config.postgresql.replication,
                &self.config.name,
            )
            .zip(standby_config::conn_url_host_port(url));
            if built.is_none() {
                warn!(
                    "Upstream conn_url has no host=; treating the leader as unknown and removing primary_conninfo"
                );
            }
            built
        });
        let (conninfo, host_port) = match upstream {
            Some((conninfo, host_port)) => (Some(conninfo), Some(host_port)),
            None => (None, None),
        };

        let data_dir = self.config.postgresql.data_dir.clone();
        tokio::task::spawn_blocking(move || {
            standby_config::write_standby_config(&data_dir, conninfo.as_deref())
        })
        .await
        .map_err(std::io::Error::other)??;

        match host_port {
            Some((host, port)) => info!(host = %host, port = %port, "Wrote standby configuration"),
            None => info!("Wrote standby configuration without primary_conninfo"),
        }
        Ok(())
    }

    /// standby.signal only (postgresql.auto.conf untouched, an existing
    /// primary_conninfo is kept, A8); also resets the sync cache. Runs in
    /// spawn_blocking.
    pub(super) async fn ensure_standby_signal(&mut self) -> std::io::Result<()> {
        self.reset_sync_cache();
        let data_dir = self.config.postgresql.data_dir.clone();
        tokio::task::spawn_blocking(move || standby_config::ensure_standby_signal(&data_dir))
            .await
            .map_err(std::io::Error::other)??;
        info!("Wrote standby.signal (primary_conninfo left as it is)");
        Ok(())
    }

    /// D1: everything that must be on disk before pg-ha starts PostgreSQL
    /// without holding the leader lock. Creates the rewind-check marker when
    /// pg_controldata says the directory last ran as a primary or cannot be
    /// read (A7), then writes standby.signal and, when the leader is known and
    /// is not this node, primary_conninfo pointing at it (A8). Any error means
    /// PostgreSQL must not be started.
    pub(super) async fn prepare_standby_start(&mut self) -> std::io::Result<()> {
        let state = match self.postgresql.controldata_state().await {
            Ok(state) => Some(state),
            Err(e) => {
                warn!(
                    "Could not read the cluster state from pg_controldata ({e}); creating the rewind-check marker to be safe"
                );
                None
            }
        };
        if identity::last_ran_as_primary(state.as_deref()) {
            let reason = match &state {
                Some(s) => format!("pg_controldata reports '{s}' (last ran as a primary)"),
                None => "pg_controldata could not be read".to_string(),
            };
            let state_dir = self.config.state_dir();
            let marker_reason = reason.clone();
            tokio::task::spawn_blocking(move || {
                node_state::create_rewind_check_marker(&state_dir, &marker_reason)
            })
            .await
            .map_err(std::io::Error::other)??;
            info!("Created rewind-check marker: {reason}");
        } else if let Some(fork) = self.start_fork_check().await {
            // A standby whose replayed WAL left its timeline
            // after the newest timeline on disk branched off it.
            let reason = format!("standby forked off the newest timeline: {fork}");
            let state_dir = self.config.state_dir();
            let marker_reason = reason.clone();
            tokio::task::spawn_blocking(move || {
                node_state::create_rewind_check_marker(&state_dir, &marker_reason)
            })
            .await
            .map_err(std::io::Error::other)??;
            warn!(
                timeline = fork.newest,
                switchpoint = %crate::postgresql::format_lsn(fork.switchpoint),
                replay_lsn = %crate::postgresql::format_lsn(fork.replay_lsn),
                "Created rewind-check marker: {reason}; pg_rewind runs once the leader is a confirmed primary"
            );
        }

        let leader = self.cluster.leader_name().map(str::to_owned);
        let leader_conn_url = leader
            .as_deref()
            .and_then(|n| self.cluster.get_member(n))
            .map(|m| m.conn_url.clone());
        let upstream = identity::standby_start_upstream(
            leader.as_deref(),
            &self.config.name,
            leader_conn_url.as_deref(),
        )
        .map(str::to_owned);
        match upstream {
            Some(url) => self.write_standby_config(Some(&url)).await,
            None => self.ensure_standby_signal().await,
        }
    }

    /// Before stopping PostgreSQL on a demotion path (D2): create the
    /// rewind-check marker when `rewind_check_reason` is set, then write
    /// standby.signal and set primary_conninfo to `upstream_conn_url`, or
    /// remove it when None (D3: never keep a guess). Both steps are attempted
    /// (standby.signal is what keeps L5); the first error is returned. Never
    /// stops PostgreSQL.
    pub(super) async fn prepare_demotion(
        &mut self,
        upstream_conn_url: Option<String>,
        rewind_check_reason: Option<&'static str>,
    ) -> std::io::Result<()> {
        let mut first_error = None;
        if let Some(reason) = rewind_check_reason {
            let state_dir = self.config.state_dir();
            let created = tokio::task::spawn_blocking(move || {
                node_state::create_rewind_check_marker(&state_dir, reason)
            })
            .await
            .map_err(std::io::Error::other)
            .and_then(|r| r);
            match created {
                Ok(()) => info!("Created rewind-check marker: {reason}"),
                Err(e) => first_error = Some(e),
            }
        }
        if let Err(e) = self
            .write_standby_config(upstream_conn_url.as_deref())
            .await
        {
            first_error.get_or_insert(e);
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Publish the REST API state of a node that is being demoted or fenced:
    /// not the leader, not Primary, recovery state unobserved. `/primary` is
    /// then 503 whatever the HA state still says until the cycle ends.
    pub(super) async fn publish_not_primary(&self) {
        let Some(publish) = self.state_publisher.as_ref() else {
            return;
        };
        let mut snapshot = self.api_snapshot();
        snapshot.is_leader = false;
        if snapshot.role == MemberRole::Primary {
            snapshot.role = MemberRole::Replica;
        }
        snapshot.pg_in_recovery = None;
        // A demoted primary's lag against the new leader is unknown
        // (the Primary-derived 0 no longer holds); position and timeline are
        // still the last sample and stay.
        snapshot.replication_lag = None;
        publish(snapshot).await;
    }

    /// Stop PostgreSQL on a demotion / fence path after standby.signal was
    /// written. A failed stop sets `stop_pending`, so later cycles keep fencing
    /// an unobserved server even though standby.signal now exists (A19). A
    /// successful stop is published at once (bounded by `loop_wait`, so an
    /// unreachable DCS cannot stall the HA loop or graceful shutdown).
    pub(super) async fn stop_after_demotion_write(
        &mut self,
        mode: &str,
    ) -> crate::error::Result<()> {
        self.stop_publishing_not_primary(
            mode,
            "Failed to stop PostgreSQL after writing standby.signal",
        )
        .await
    }

    /// Stop PostgreSQL without writing `standby.signal` (operator-owned
    /// `recovery.signal` / PITR). Publishes not-primary before and after the
    /// stop; a failed stop sets `stop_pending` so later cycles retry without
    /// altering the recovery intent.
    pub(super) async fn stop_preserving_recovery_intent(
        &mut self,
        mode: &str,
    ) -> crate::error::Result<()> {
        self.stop_publishing_not_primary(
            mode,
            "Failed to stop PostgreSQL in unmanaged recovery (recovery.signal kept)",
        )
        .await
    }

    /// Retry a pending stop: with `recovery.signal`, do not write
    /// `standby.signal`; otherwise assume demotion config is already written.
    pub(super) async fn retry_pending_stop(&mut self, mode: &str) -> crate::error::Result<()> {
        if self.has_recovery_signal() {
            self.stop_preserving_recovery_intent(mode).await
        } else {
            self.stop_after_demotion_write(mode).await
        }
    }

    async fn stop_publishing_not_primary(
        &mut self,
        mode: &str,
        fail_prefix: &str,
    ) -> crate::error::Result<()> {
        // H1: the REST API stops advertising primary before PostgreSQL stops
        // being writable, and again after the stop, before the post-stop DCS
        // write (which may wait up to retry_timeout on a minority).
        self.publish_not_primary().await;
        let stopped = self.postgresql.stop(mode).await;
        self.publish_not_primary().await;
        if let Err(e) = stopped {
            self.stop_pending = true;
            if self.stop_left_unanswered() {
                self.fenced_unconfirmed = true;
            }
            error!("{fail_prefix}: {e}; pg-ha keeps fencing it until it is confirmed stopped");
            return Err(e);
        }
        self.stop_pending = false;
        self.fenced_unconfirmed = false;
        // W2: confirmed stopped, so the watchdog can go now, before anything
        // else is started.
        self.reconcile_watchdog().await;
        let limit = std::time::Duration::from_secs(self.config.loop_wait.max(1));
        match tokio::time::timeout(limit, self.touch_member()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!("Failed to publish member state after stopping PostgreSQL: {e}"),
            Err(_) => warn!("Failed to publish member state after stopping PostgreSQL: timed out"),
        }
        Ok(())
    }

    /// Stop a PostgreSQL that may be a writable primary without the leader
    /// lock (D2): write standby.signal (+ rewind-check marker) first, then
    /// stop; a failed stop sets `stop_pending` so later cycles keep fencing it.
    pub(super) async fn fence_primary(
        &mut self,
        mode: &'static str,
        reason: &'static str,
        upstream_conn_url: Option<String>,
    ) -> crate::error::Result<()> {
        self.reset_sync_cache();
        if let Err(e) = self.prepare_demotion(upstream_conn_url, Some(reason)).await {
            error!(
                "Failed to write standby configuration before stopping PostgreSQL: {e}; stopping it anyway"
            );
        }
        self.stop_after_demotion_write(mode).await
    }

    // ─── Watchdog (W2) ───

    /// Whole seconds the watchdog may run and still fire before this lease ends.
    fn watchdog_timeout_secs(&self) -> Option<u64> {
        let lease = self.leader_lease?;
        if lease.is_expired() {
            return None;
        }
        crate::watchdog::timeout_secs_within(lease.remaining())
    }

    /// W2: arm the watchdog before this node acts as a writable primary
    /// (before `pg_ctl promote`, and in Hold when it is not armed yet).
    /// Timeout is the current lease time left, not a fresh `ttl − safety_margin`.
    /// Err when the device cannot be armed in `required` mode, or when an
    /// already armed device cannot be given a timeout inside the lease.
    pub(super) fn arm_watchdog(&mut self) -> std::result::Result<(), String> {
        if !self.watchdog.is_enabled() {
            return Ok(());
        }
        let Some(timeout) = self.watchdog_timeout_secs() else {
            return Err("the leader lease has no time left for the watchdog".into());
        };
        if self.watchdog.is_active() {
            if self.watchdog.set_timeout(timeout) {
                return Ok(());
            }
            return Err("the watchdog timeout could not be set inside the leader lease".into());
        }
        if self.watchdog.activate(timeout) {
            Ok(())
        } else {
            Err("the watchdog is required but could not be activated".into())
        }
    }

    /// W2: `required` watchdog that cannot be armed on this node. Such a node
    /// never takes the leader role, and publishes it (`watchdog_failed`) so
    /// peers do not defer to it.
    pub(super) fn watchdog_blocks_leadership(&self) -> bool {
        !self.watchdog.is_usable()
    }

    /// W2: the only place an armed watchdog is petted or disarmed. Called at
    /// the end of every cycle, after every lease fence and during shutdown.
    /// It is disarmed only once PostgreSQL cannot write; while it may write
    /// without a valid lease it stays armed and is not petted, so a fence
    /// that hangs ends in a machine reset instead of a zombie primary.
    pub(super) async fn reconcile_watchdog(&mut self) {
        if !self.watchdog.is_active() {
            return;
        }
        // A start / stop in this cycle cleared the observation. Ask the
        // server now (bounded) instead of guessing: a standby pg-ha just
        // started must be disarmed, not held (that would reset a healthy
        // machine after a switchover).
        if self.postgresql.is_running() && self.postgresql.observed_in_recovery().is_none() {
            self.postgresql.observe_recovery().await;
        }
        let lease_valid = self.is_leader && self.leader_lease.is_some_and(|l| !l.is_expired());
        match identity::watchdog_action(
            self.postgresql.is_running(),
            self.postgresql.observed_in_recovery(),
            self.is_paused,
            lease_valid,
        ) {
            identity::WatchdogAction::Pet => {
                let remaining = self
                    .leader_lease
                    .map(|lease| lease.remaining())
                    .unwrap_or(std::time::Duration::ZERO);
                if !self.watchdog.keepalive(remaining) {
                    error!(
                        "Watchdog timeout could not be set inside the remaining leader lease; fencing PostgreSQL"
                    );
                    // Existing lease-loss fence: stop PostgreSQL now. A stale
                    // longer watchdog timeout must not be the only backstop
                    // after a slow renewal or a shortened ttl.
                    let _ = Box::pin(self.fence_for_lost_lease()).await;
                }
            }
            identity::WatchdogAction::Hold => error!(
                "Watchdog armed and no longer petted: PostgreSQL may be writable without a valid leader lease; the machine is reset unless PostgreSQL is confirmed stopped first"
            ),
            identity::WatchdogAction::Disarm => self.watchdog.disarm(),
        }
    }

    /// Give the lock back while PostgreSQL is still a standby (it never
    /// became writable in this term).
    pub(super) async fn release_lock_as_standby(&mut self) {
        if let Some(leader) = self.cluster.leader.clone() {
            match self.dcs.delete_leader(&leader).await {
                Ok(_) => info!("Released the leader lock; PostgreSQL stays a standby"),
                Err(e) => warn!("Failed to release the leader lock: {e}; it expires after its TTL"),
            }
        }
        self.is_leader = false;
        self.set_leader_lease(None);
        self.reset_sync_cache();
    }

    // ─── Leader lease (L5 time bound, see `lease`) ───

    /// A leader-lock write that started at `anchor` returned `Ok(true)`. The
    /// lease uses the TTL written into the lock (`dcs.ttl()`), not the
    /// dynamic `ttl`.
    pub(super) fn extend_leader_lease(&mut self, anchor: LeaseAnchor) {
        let lease = LeaderLease::new(anchor, self.dcs.ttl(), self.config.watchdog.safety_margin);
        self.set_leader_lease(Some(lease));
    }

    pub(super) fn set_leader_lease(&mut self, lease: Option<LeaderLease>) {
        self.leader_lease = lease;
        self.publish_fence_deadline();
    }

    /// How long the lock holder's renewal may take. With a valid lease it is
    /// what is left of the lease, at least `retry_timeout`: a renewal that
    /// waits for a new Raft leader is not given up while the lease still
    /// covers this node, and the HA cycle fences PostgreSQL when the lease
    /// expires (`run_cycle_bounded`). Without a lease, or in pause mode (no
    /// lease fence, W1), it is `retry_timeout`, as for every other DCS write.
    pub(super) fn renewal_limit(&self) -> std::time::Duration {
        let retry = std::time::Duration::from_secs(self.config.retry_timeout.max(1));
        match self.leader_lease {
            Some(lease) if !self.is_paused => lease.remaining().max(retry),
            _ => retry,
        }
    }

    /// Publish the deadline `run_cycle_bounded` races against: none while
    /// paused (W1).
    pub(super) fn publish_fence_deadline(&self) {
        let deadline = if self.is_paused {
            None
        } else {
            self.leader_lease
        };
        self.fence_deadline_tx.send_replace(deadline);
    }

    /// The lease no longer covers acting as the lock holder (expired, or no
    /// successful lock write). Never in pause mode (W1).
    pub(super) fn lease_lost(&self) -> bool {
        !self.is_paused && self.leader_lease.is_none_or(|l| l.is_expired())
    }

    /// The lock holder could not observe its own PostgreSQL this cycle
    /// (`pg_is_in_recovery()` got no answer). It must not renew the lock on
    /// that basis. Pause mode keeps renewing (W1), and so does a holder
    /// whose PostgreSQL stop failed (graceful shutdown or switchover): it keeps
    /// the lock on purpose, so that no other node promotes while that
    /// PostgreSQL may still be writable.
    pub(super) fn holder_pg_unobserved(&self) -> bool {
        !self.is_paused
            && !self.shutting_down
            && !self.stop_pending
            && self.postgresql.is_running()
            && self.postgresql.observed_in_recovery().is_none()
    }

    /// Do not renew the leader lock while the holder's PostgreSQL is
    /// unobserved: observe again until it answers, then return so the caller
    /// renews. The cycle stays inside `run_cycle_bounded`, so if no answer
    /// comes the lease expires after the last renewal and the existing lease
    /// fence runs at its usual moment (L5), as it did when the unbounded
    /// calls blocked the cycle. A glitch shorter than the lease only delays
    /// one renewal.
    ///
    /// Without a lease (this process has not renewed yet, for example right
    /// after a restart while the lock is still in the DCS) there is no expiry
    /// to race, so waiting would never end: fence at once instead and return
    /// the cycle result.
    pub(super) async fn hold_renewal_until_pg_observed(&mut self) -> Option<CycleResult> {
        if !self.holder_pg_unobserved() {
            return None;
        }
        if self.leader_lease.is_none() {
            return Some(self.fence_at_lease_check("renewing the lock").await);
        }
        let since = tokio::time::Instant::now();
        warn!(
            "Leader lock held but PostgreSQL does not answer; not renewing the lock until it does (the lease expires and fences if it stays silent)"
        );
        while self.holder_pg_unobserved() {
            tokio::time::sleep(UNOBSERVED_RETRY_INTERVAL).await;
            self.postgresql.observe_recovery().await;
        }
        info!(
            "PostgreSQL answers again after {:?}; renewing the lock",
            since.elapsed()
        );
        None
    }

    /// A fence for a lost lock or lease has not confirmed that PostgreSQL
    /// stopped: nothing may renew the lock in this node's name (the lock
    /// expires on its own) until a stop is confirmed.
    pub(super) fn lock_renewal_forbidden(&self) -> bool {
        self.fenced_unconfirmed && self.stop_pending
    }
    /// The last stop was not acknowledged by the postmaster (frozen): this
    /// node may not keep the lock on the strength of a stop in progress, as
    /// nothing says one is. Not in pause mode (W1: pause keeps renewing). A
    /// stop that was answered but is slow, and a `pg_ctl` that failed (the
    /// signal may not have been sent), do not count: the holder keeps the lock.
    pub(super) fn stop_left_unanswered(&self) -> bool {
        !self.is_paused && self.postgresql.last_stop_unacknowledged()
    }
    /// The lease-expiry fence: handled as loss of the lock. standby.signal +
    /// rewind-check marker first, then an immediate stop (a failed stop sets
    /// `stop_pending`).
    pub(super) async fn fence_for_lost_lease(&mut self) -> crate::error::Result<()> {
        self.is_leader = false;
        self.set_leader_lease(None);
        let stopped = self
            .fence_primary("immediate", LEASE_EXPIRED_REASON, None)
            .await;
        self.fenced_unconfirmed = stopped.is_err();
        self.postgresql.set_role(MemberRole::Replica);
        // W2: disarmed only if the stop succeeded; otherwise kept armed.
        self.reconcile_watchdog().await;
        stopped
    }

    /// Lease checkpoint inside a cycle (before `pg_ctl promote`, before
    /// reporting the leader role).
    pub(super) async fn fence_at_lease_check(&mut self, before: &str) -> CycleResult {
        error!("Leader lease expired before {before}; fencing PostgreSQL (immediate stop)");
        let _ = self.fence_for_lost_lease().await;
        CycleResult::Error(format!(
            "leader lease expired before {before}; PostgreSQL fenced"
        ))
    }

    /// Graceful shutdown, checked when the shutdown signal arrives (before
    /// the drain, `graceful_shutdown`). When this node still believes it holds
    /// the lock but the leader lease has already expired, the lock may belong
    /// to another node by now: fence PostgreSQL at once (standby.signal +
    /// marker, then an immediate stop) and return true, so the caller skips
    /// the drain, CHECKPOINT and lock release. Otherwise (no lock, valid
    /// lease, or pause mode, W1) returns false and the normal shutdown
    /// sequence runs.
    pub(super) async fn shutdown_fence_if_lease_expired(&mut self) -> bool {
        if !self.is_leader || !self.lease_lost() {
            return false;
        }
        error!(
            "Leader lease already expired at shutdown; skipping drain, CHECKPOINT and lock release, fencing PostgreSQL (immediate stop)"
        );
        if let Err(e) = self.fence_for_lost_lease().await {
            error!("Failed to stop PostgreSQL during shutdown: {e}");
        }
        true
    }

    /// Renew the leader lock while this node still holds it.
    ///
    /// False when there is no lock to renew or the renewal did not land. The
    /// caller keeps PostgreSQL fenced and does not delete the lock.
    pub(super) async fn renew_held_lock(&mut self) -> bool {
        if self.lock_renewal_forbidden() {
            return false;
        }
        let Some(leader) = self.cluster.leader.clone() else {
            return false;
        };
        if leader.name != self.config.name {
            return false;
        }
        let anchor = LeaseAnchor::now();
        match self.dcs.update_leader(&leader).await {
            Ok(true) => {
                self.is_leader = true;
                self.extend_leader_lease(anchor);
                true
            }
            Ok(false) => {
                error!("Failed to renew leader lock during shutdown");
                self.set_leader_lease(None);
                false
            }
            Err(e) => {
                error!("DCS error renewing the leader lock during shutdown: {e}");
                self.set_leader_lease(None);
                false
            }
        }
    }

    /// Sleep for `drain`, renewing the leader lock every `loop_wait` so it
    /// cannot expire while PostgreSQL is still up. The HA loop is already
    /// stopped (`graceful_shutdown`). The last renewal happens right before
    /// it returns, so its lease bounds what follows. Returns true when a
    /// renewal failed and PostgreSQL was fenced; the caller must not
    /// checkpoint or release the lock. In pause mode a failed renewal does
    /// not fence (W1): the drain goes on and the next slice retries.
    pub(super) async fn drain_renewing_leader_lock(&mut self, drain: std::time::Duration) -> bool {
        if !self.is_leader {
            tokio::time::sleep(drain).await;
            return false;
        }
        let deadline = tokio::time::Instant::now() + drain;
        loop {
            let renewed = self.renew_held_lock().await;
            self.reconcile_watchdog().await;
            if !renewed {
                if self.is_paused {
                    warn!(
                        "Leader lock renewal failed during shutdown drain in pause mode; not fencing (pause mode), continuing the shutdown"
                    );
                } else {
                    error!(
                        "Leader lock renewal failed during shutdown drain; fencing PostgreSQL (immediate stop) and not releasing the lock"
                    );
                    let _ = self.fence_for_lost_lease().await;
                    return true;
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return false;
            }
            let slice =
                (deadline - now).min(std::time::Duration::from_secs(self.config.loop_wait.max(1)));
            tokio::time::sleep(slice).await;
        }
    }

    /// Delete the leader lock only after PostgreSQL has stopped. False when it
    /// is still running or the delete did not succeed; the lock stays so
    /// another node cannot promote over a writable primary.
    pub(super) async fn release_leader_lock_if_stopped(&mut self) -> bool {
        if self.postgresql.is_running() {
            error!("Not releasing the leader lock: PostgreSQL is still running");
            return false;
        }
        if !self.is_leader {
            return true;
        }
        let Some(leader) = self.cluster.leader.clone() else {
            self.is_leader = false;
            self.reset_sync_cache();
            return true;
        };
        match self.dcs.delete_leader(&leader).await {
            Ok(true) => {
                info!("Leader lock released after PostgreSQL stopped");
                self.is_leader = false;
                self.reset_sync_cache();
                true
            }
            Ok(false) => {
                error!("Leader lock delete was rejected; the lock is still held");
                false
            }
            Err(e) => {
                error!("Failed to release leader lock after PostgreSQL stopped: {e}");
                false
            }
        }
    }

    /// Graceful shutdown, after the drain (`graceful_shutdown`, raced against
    /// the leader lease): stop PostgreSQL while this node still holds the
    /// leader lock. A primary gets standby.signal first (D2). `-m fast`
    /// first; when it fails and PostgreSQL still runs, once more with
    /// `-m immediate`. The caller releases the lock only if PostgreSQL is
    /// stopped. A failed stop sets `stop_pending` (so pg-ha keeps running and
    /// keeps stopping it) except for a standby pg-ha may leave running
    /// (`identity::shutdown_may_leave_running`).
    pub(super) async fn stop_postgres_for_shutdown(&mut self) -> crate::error::Result<()> {
        if !self.postgresql.is_running() {
            return Ok(());
        }
        self.postgresql.observe_recovery().await;
        self.stop_observed_postgres_for_shutdown().await
    }

    /// `stop_postgres_for_shutdown` after the recovery observation.
    pub(super) async fn stop_observed_postgres_for_shutdown(&mut self) -> crate::error::Result<()> {
        let observed = self.pg_identity();
        let fence = identity::shutdown_needs_fence(observed);
        let fast = if fence {
            self.fence_primary("fast", "stopped by graceful shutdown", None)
                .await
        } else {
            self.postgresql.stop("fast").await
        };
        let Err(e) = fast else {
            return Ok(());
        };
        if !self.postgresql.is_running() {
            return Ok(());
        }
        warn!("pg_ctl stop -m fast failed during shutdown ({e}); retrying once with -m immediate");
        if fence {
            // standby.signal is already written; keeps stop_pending semantics.
            return self.stop_after_demotion_write("immediate").await;
        }
        let immediate = self.postgresql.stop("immediate").await;
        if immediate.is_err()
            && self.postgresql.is_running()
            && !identity::shutdown_may_leave_running(observed, self.is_leader)
        {
            // A lock holder in recovery may be promoted, and unmanaged
            // recovery ends in a promotion of its own: pg-ha keeps running
            // and keeps stopping it instead of promoting it.
            self.stop_pending = true;
            if self.stop_left_unanswered() {
                self.fenced_unconfirmed = true;
            }
            error!(
                "Failed to stop PostgreSQL ({}) during shutdown; pg-ha keeps stopping it until it is confirmed stopped",
                observed.describe()
            );
        }
        immediate
    }

    // ─── D5: rewind hold ───

    /// Is the node held after a pg_rewind failure (A11)? The hold file is the
    /// source of truth; the in-memory flag only covers a failed file write.
    /// Notices an operator deleting the file and clears the in-memory state.
    pub(super) fn refresh_rewind_hold(&mut self) -> bool {
        let state_dir = self.config.state_dir();
        let (held, operator_removed) = identity::rewind_hold_state(
            node_state::has_rewind_hold(&state_dir, &self.config.postgresql.data_dir),
            self.rewind_hold,
            self.rewind_hold_persisted,
        );
        if operator_removed {
            info!(
                "Rewind hold file {} was removed; pg-ha will retry pg_rewind",
                state_dir.join(node_state::REWIND_HOLD_FILE).display()
            );
            self.clear_rewind_hold();
        }
        held
    }

    pub(super) fn clear_rewind_hold(&mut self) {
        self.rewind_hold = false;
        self.rewind_hold_persisted = false;
        self.rewind_hold_logged_at = None;
    }

    /// D5: pg_rewind (or the start after it) failed and rebuilding is
    /// disabled. Persist the hold, make sure PostgreSQL is not running, and
    /// log the operator message only once it is really stopped.
    pub(super) async fn enter_rewind_hold(&mut self, what: &str, cause: &str) -> CycleResult {
        let cause = standby_config::failure_cause(cause);
        self.rewind_hold = true;
        let state_dir = self.config.state_dir();
        let (dir, file_what, file_cause) = (state_dir.clone(), what.to_string(), cause.clone());
        let written = tokio::task::spawn_blocking(move || {
            node_state::write_rewind_hold(&dir, &file_what, &file_cause)
        })
        .await
        .map_err(std::io::Error::other)
        .and_then(|r| r);
        match written {
            Ok(()) => self.rewind_hold_persisted = true,
            Err(e) => {
                error!(
                    "Could not write {} ({e}); the hold lasts until pg-ha restarts",
                    state_dir.join(node_state::REWIND_HOLD_FILE).display()
                );
                self.rewind_hold_persisted = false;
            }
        }
        // The message says "PostgreSQL is stopped": make it true first. If the
        // stop fails, the next cycle stops it again and then logs the message
        // (rewind_hold_logged_at is still None).
        if let Err(e) = self
            .stop_held_postgres("stopped while held after a pg_rewind failure")
            .await
        {
            return CycleResult::Error(format!("rewind hold: stop failed: {e}"));
        }
        self.log_rewind_hold(what, &cause).await;
        let _ = self.touch_member().await;
        CycleResult::Error(REWIND_HOLD_RESULT.into())
    }

    /// Re-log the hold message at most every REWIND_HOLD_LOG_INTERVAL, with
    /// the cause from the hold file; touch_member.
    pub(super) async fn report_rewind_hold(&mut self) -> CycleResult {
        let due = self
            .rewind_hold_logged_at
            .is_none_or(|at| at.elapsed() >= super::REWIND_HOLD_LOG_INTERVAL);
        if due {
            let (what, cause) = node_state::read_rewind_hold(&self.config.state_dir())
                .unwrap_or_else(|| {
                    (
                        "pg_rewind".to_string(),
                        "see the earlier ERROR log".to_string(),
                    )
                });
            self.log_rewind_hold(&what, &cause).await;
        }
        let _ = self.touch_member().await;
        CycleResult::Error(REWIND_HOLD_RESULT.into())
    }

    /// The full D5 ERROR (the data directory size is computed with a 2 s
    /// budget, only when the message is logged).
    async fn log_rewind_hold(&mut self, what: &str, cause: &str) {
        let data_dir = self.config.postgresql.data_dir.clone();
        let dir = data_dir.clone();
        let size = tokio::task::spawn_blocking(move || {
            standby_config::data_dir_size(&dir, std::time::Duration::from_secs(2))
        })
        .await
        .ok()
        .flatten();
        error!(
            "{}",
            standby_config::rewind_hold_message(
                what,
                cause,
                &data_dir,
                &self.config.state_dir(),
                &standby_config::format_size(size)
            )
        );
        self.rewind_hold_logged_at = Some(std::time::Instant::now());
    }

    /// One check for every place a held node could start, follow or
    /// campaign. None = not held; Some(result) = the cycle ends here.
    pub(super) async fn enforce_rewind_hold(&mut self) -> Option<CycleResult> {
        if !self.refresh_rewind_hold() {
            return None;
        }
        let leader = self
            .cluster
            .leader
            .as_ref()
            .map(|l| l.name.clone())
            .filter(|n| n != &self.config.name);
        // DCS part only: Rebuild goes through rejoin_as_replica, which runs
        // the live probe before touching anything.
        let ready = leader
            .as_deref()
            .is_some_and(|n| identity::leader_ready_in_dcs(Some(n), n, self.cluster.get_member(n)));
        let rebuild_enabled = self
            .config
            .postgresql
            .remove_data_directory_on_rewind_failure;
        match (
            identity::held_node_action(true, rebuild_enabled, ready),
            leader,
        ) {
            (identity::HeldNodeAction::NotHeld, _) => None,
            (identity::HeldNodeAction::Hold, _) => Some(self.hold_stop_and_report().await),
            (identity::HeldNodeAction::Rebuild, Some(leader)) => {
                Some(self.rejoin_as_replica(&leader).await)
            }
            (identity::HeldNodeAction::Rebuild | identity::HeldNodeAction::WaitForLeader, _) => {
                if let Err(e) = self
                    .stop_held_postgres("stopped while held after a pg_rewind failure")
                    .await
                {
                    return Some(CycleResult::Error(format!("rewind hold: stop failed: {e}")));
                }
                let _ = self.touch_member().await;
                Some(CycleResult::Error(
                    "rewind hold: waiting for a leader running as a primary to rebuild from".into(),
                ))
            }
        }
    }

    /// Stop a running PostgreSQL on a held node. A writable primary goes
    /// through fence_primary (signal + marker first, stop_pending on
    /// failure); a read-only standby is stopped directly. Ok when not running.
    async fn stop_held_postgres(&mut self, fence_reason: &'static str) -> crate::error::Result<()> {
        if !self.postgresql.is_running() {
            return Ok(());
        }
        if self.pg_identity() == identity::PgIdentity::Primary {
            self.fence_primary("fast", fence_reason, None).await
        } else {
            self.postgresql.stop("fast").await
        }
    }

    /// The Hold branch, shared by rejoin step 0a and enforce_rewind_hold.
    pub(super) async fn hold_stop_and_report(&mut self) -> CycleResult {
        if let Err(e) = self
            .stop_held_postgres("stopped while held after a pg_rewind failure")
            .await
        {
            return CycleResult::Error(format!("rewind hold: stop failed: {e}"));
        }
        self.report_rewind_hold().await
    }

    /// Forget what was applied to synchronous_standby_names so the next
    /// primary term re-applies it (ALTER SYSTEM content may have been replaced
    /// by a clone or pg_rewind, and the node may have been a standby since).
    ///
    /// Also clears the recorded primary-flush-LSN mark so the next term's
    /// catch-up confirmation for freshly added standbys starts fresh.
    pub(super) fn reset_sync_cache(&mut self) {
        self.applied_sync_standby_names = None;
        self.sync_pg_list_changed_flush_lsn = None;
        self.quorum_exec = Default::default();
    }

    /// The `quorum_settled` value this node publishes: whether a quorum
    /// `/sync` has `q = |V| - n` for the `n` the executor last read. Only a
    /// leading node with a quorum `/sync` and a known `n` has one.
    ///
    /// It can lag the `sync.settled` of `GET /cluster` by one HA cycle (this
    /// record is written at the end of a cycle, the API snapshot is taken
    /// from the same cycle's state), so readers use it as an advisory gate.
    pub(super) fn quorum_settled_field(&self) -> Option<bool> {
        self.cluster
            .sync_state
            .as_ref()
            .and_then(|s| s.quorum_settled(self.quorum_observed_n()))
    }
    /// Update member info in DCS (heartbeat)
    pub(super) async fn touch_member(&self) -> Result<()> {
        // Use the raft self_addr host for conn_url (it's the reachable address)
        let reachable_host = self
            .config
            .raft
            .self_addr
            .split(':')
            .next()
            .unwrap_or("127.0.0.1");
        // The superuser password is NEVER written into conn_url, so it
        // never reaches the DCS/Raft log/state_machine.json/snapshots on disk.
        // conn_url carries host/port/dbname/user only; the disaster-recovery
        // paths (pg_rewind/pg_basebackup/liveness probe) obtain the peer
        // credential from the node's own local postgresql.superuser.password at
        // command time (see postgresql.rs). Remaining conninfo values are
        // libpq-quoted (defensive, reusing the existing libpq quoting helper).
        use crate::standby_config::libpq_quote;
        let conn_url = format!(
            "host={} port={} dbname={} user={}",
            libpq_quote(reachable_host),
            self.config.postgresql.port,
            libpq_quote(&self.config.postgresql.superuser.dbname),
            libpq_quote(&self.config.postgresql.superuser.username),
        );

        // Query real-time WAL position and timeline from PostgreSQL
        let (wal_position, timeline, in_recovery) = if self.postgresql.is_running() {
            // Replay that stays still behind received WAL for this long makes
            // `wal_status` fail: the ttl factor keeps a normal failover (the
            // lock expires after one ttl, then the election runs) inside it.
            self.postgresql.set_replay_stuck_after(
                std::time::Duration::from_secs(60)
                    .max(std::time::Duration::from_secs(self.dcs.ttl()).saturating_mul(3)),
            );
            match self.postgresql.wal_status().await {
                Ok(status) => (
                    Some(status.wal_position),
                    status.timeline,
                    status.in_recovery,
                ),
                Err(e) => {
                    if self.postgresql.replay_stuck() {
                        warn!(
                            "{e}; publishing no WAL position and not advertising this node as \
                             running. Next step: POST /reinitialize, or restart this node if \
                             replay is paused because of insufficient parameter settings"
                        );
                    } else {
                        warn!("Failed to query WAL position: {e}");
                    }
                    (None, None, false)
                }
            }
        } else {
            (None, None, false)
        };
        self.restartpoint_if_timeline_underreported(in_recovery, wal_position, timeline);
        // Keep the sample for api_snapshot (no second query).
        *self
            .wal_sample
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            wal_position.map(|position| super::lag::WalSample { position, timeline });
        let lineage = self.local_lineage(timeline);

        let mut data = serde_json::json!({
            "name": self.config.name,
            "conn_url": conn_url,
            "api_url": format!(
                "{}://{}:{}",
                if self.config.restapi.tls.is_some() { "https" } else { "http" },
                reachable_host,
                self.config.restapi.port
            ),
            "state": self.advertised_state(),
            "role": format!("{}", self.postgresql.role()),
            // A18: other nodes apply the marked-node election rule to us.
            "rewind_check": self.has_rewind_check_marker(),
            // W2: peers must not defer to a node that cannot be primary.
            "watchdog_failed": self.watchdog_blocks_leadership(),
            // Peers read nofailover / failover_priority / nosync /
            // sync_priority / replicatefrom ... from here. A record without
            // the key (older node) parses with defaults.
            "tags": self.config.tags.to_member_tags(),
        });

        if let Some(pos) = wal_position {
            data["wal_position"] = serde_json::json!(pos);
        }
        if let Some(tl) = timeline {
            data["timeline"] = serde_json::json!(tl);
        }
        if let Some(lineage) = lineage {
            data["lineage"] = serde_json::to_value(lineage)
                .map_err(|e| crate::error::Error::Dcs(format!("Serialize lineage: {e}")))?;
        }

        if let Some(settled) = self.quorum_settled_field() {
            data["quorum_settled"] = serde_json::json!(settled);
        }
        let overrides = self.postgresql.parameter_overrides();
        // Only a standby with overrides runs pg_controldata here.
        *self
            .overrides_replayed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            self.postgresql.overrides_replayed().await;
        if !overrides.is_empty() {
            data["parameter_overrides"] = serde_json::to_value(overrides)
                .map_err(|e| crate::error::Error::Dcs(format!("Serialize overrides: {e}")))?;
        }
        self.dcs.touch_member(&data).await?;
        Ok(())
    }

    /// A restarted standby that publishes a timeline below the latest recorded
    /// one while its WAL is past that timeline's start would not be counted in
    /// a vote until PostgreSQL makes a restartpoint on its own timer. Ask for
    /// one now (once per PostgreSQL start, in the background). This only
    /// refreshes what the node publishes; the vote rules are unchanged.
    fn restartpoint_if_timeline_underreported(
        &self,
        in_recovery: bool,
        wal_position: Option<u64>,
        timeline: Option<u64>,
    ) {
        let (Some(position), Some(record)) = (wal_position, self.cluster.timeline.record()) else {
            return;
        };
        if crate::postgresql::self_contradicting_replica_wal(
            in_recovery,
            timeline,
            position,
            record.timeline,
            record.begin,
        ) {
            self.postgresql.spawn_restartpoint_once();
        }
    }

    /// D6 evidence read from the data directory. None (nothing published,
    /// so no node counts this one as on the latest timeline) when any part
    /// cannot be read: a guessed value could admit a node to the election.
    fn local_lineage(&self, timeline: Option<u64>) -> Option<crate::cluster::Lineage> {
        let data_dir = &self.config.postgresql.data_dir;
        let read = || -> std::result::Result<crate::cluster::Lineage, String> {
            let history = timeline_files::newest_history(data_dir)?;
            let timeline_begin = match timeline {
                Some(t) => timeline_files::timeline_begin(data_dir, t)?,
                None => None,
            };
            Ok(crate::cluster::Lineage {
                timeline_begin,
                history: Some(history),
                postmaster_start: timeline_files::server_run(data_dir)?,
                generation: node_state::read_generation(&self.config.state_dir(), data_dir)?,
            })
        };
        match read() {
            Ok(l) => Some(l),
            Err(e) => {
                warn!("Not publishing timeline evidence: {e}");
                None
            }
        }
    }

    /// D6: the latest timeline from this cycle's DCS view.
    pub(super) fn latest_timeline(&self) -> lineage::Latest {
        lineage::resolve_latest(
            &self.cluster.timeline,
            &self.cluster.members,
            self.cluster.dcs_nodes,
        )
    }

    /// D6 / I3: may `member` campaign? Judged from what it published.
    pub(super) fn member_eligibility(
        &self,
        member: &crate::cluster::Member,
    ) -> std::result::Result<(), lineage::Ineligible> {
        if member.watchdog_failed {
            return Err(lineage::Ineligible::WatchdogUnavailable);
        }
        lineage::eligibility(member, &self.latest_timeline())
    }

    /// I3 for this node, from its own published record (the value every
    /// node uses when judging it, A9), plus the operator override.
    pub(super) fn own_eligibility(&self) -> OwnEligibility {
        // W2: not overridable, a promote would fail to arm the watchdog.
        if self.watchdog_blocks_leadership() {
            return OwnEligibility::Ineligible(lineage::Ineligible::WatchdogUnavailable);
        }
        let verdict = match self.cluster.get_member(&self.config.name) {
            Some(m) => self.member_eligibility(m),
            None => Err(lineage::Ineligible::NoEvidence),
        };
        match verdict {
            Ok(()) => OwnEligibility::Eligible,
            Err(why) => {
                // A quorum recovery grant that accepted the timeline
                // loss has the marker file's effect, for a node that is only
                // behind the recorded timeline.
                let granted = matches!(why, lineage::Ineligible::Behind { .. })
                    && self.recovery_in_force().is_some_and(|r| r.timeline_loss);
                if !granted && !node_state::has_accept_timeline_loss(&self.config.state_dir()) {
                    return OwnEligibility::Ineligible(why);
                }
                // The override only applies when nobody else may campaign.
                let other = self
                    .cluster
                    .members
                    .iter()
                    .find(|m| m.name != self.config.name && self.member_eligibility(m).is_ok());
                match other {
                    Some(m) => OwnEligibility::OverrideIgnored {
                        why,
                        eligible: m.name.clone(),
                    },
                    None => OwnEligibility::Override(why),
                }
            }
        }
    }

    /// Delete the contents of PGDATA for a reinitialize, a rebuild or the
    /// heal of an interrupted clone: [`Postgresql::wipe_data_directory`]
    /// with this node's state directory. It refuses while a postmaster for
    /// PGDATA runs, and leaves PGDATA as it is when the state files cannot be
    /// removed.
    pub(super) fn wipe_data_directory(&self) -> std::result::Result<(), String> {
        self.postgresql
            .wipe_data_directory(&self.config.state_dir())
            .map_err(|e| e.to_string())
    }
    /// Heal a data directory whose clone was interrupted (a SIGTERM, a kill or
    /// a power loss during pg_basebackup). Returns `None` when there is
    /// nothing to do or nothing may be done; after a wipe it also returns
    /// `None`, so the same cycle goes on to clone into the empty directory.
    ///
    /// Evidence ([`node_state::interrupted_clone_evidence`]): the
    /// clone-in-progress marker without `global/pg_control`; a
    /// `backup_label` without `global/pg_control` (a half copy of an older
    /// version, before the marker existed); the marker with a complete
    /// directory only when a clone source exists (it could be the last copy
    /// of the data). A directory without `pg_control`, without marker and
    /// without `backup_label` is never touched, nor is one with `pg_control`
    /// and no marker.
    ///
    /// Nothing is wiped on a node that is paused, shutting down, holds the
    /// leader lock or runs a postmaster, nor when the cluster has nothing to
    /// clone from and no initialization yet (the empty directory would start
    /// a new cluster).
    pub(super) async fn heal_interrupted_clone(&mut self) -> Option<CycleResult> {
        use node_state::CloneEvidence;
        let state_dir = self.config.state_dir();
        let data_dir = self.config.postgresql.data_dir.clone();
        let evidence = node_state::interrupted_clone_evidence(&state_dir, &data_dir);
        let (what, needs_source) = match evidence {
            CloneEvidence::None | CloneEvidence::Ambiguous => return None,
            CloneEvidence::MarkerWithoutDatabase => {
                ("clone-in-progress marker without global/pg_control", false)
            }
            CloneEvidence::BackupLabelWithoutDatabase => {
                ("backup_label without global/pg_control", false)
            }
            CloneEvidence::MarkerWithDatabase => (
                "clone-in-progress marker with a complete data directory",
                true,
            ),
        };
        if self.is_paused || self.shutting_down || self.is_leader || self.is_lock_owner() {
            warn!(
                "Interrupted clone ({what}) left alone: the node is paused, shutting down or holds the leader lock"
            );
            return None;
        }
        if self.postgresql.is_running() {
            error!("Interrupted clone ({what}) left alone: PostgreSQL is running");
            return None;
        }
        let has_source =
            crate::bootstrap::Bootstrap::select_clone_source(&self.cluster, &self.config.name)
                .is_some();
        if needs_source && !has_source {
            warn!(
                "Interrupted clone ({what}) left alone: no member to clone from, the data directory could be the last copy"
            );
            return None;
        }
        if !has_source && self.cluster.is_unlocked() && self.cluster.initialize.is_none() {
            warn!(
                "Interrupted clone ({what}) left alone: the cluster is not initialized, an empty data directory would start a new one"
            );
            return None;
        }
        warn!("Interrupted clone found ({what}): removing the data directory to clone again");
        if let Err(e) = self.wipe_data_directory() {
            error!("Could not remove the data directory of the interrupted clone: {e}");
            return Some(CycleResult::Error(format!(
                "interrupted clone: removing the data directory failed: {e}"
            )));
        }
        self.clear_rewind_hold();
        None
    }
    /// The history generation member `name` publishes (0 when it publishes
    /// no evidence or is not in the cluster snapshot): what a clone from it
    /// is stamped with.
    pub(super) fn published_generation(&self, name: &str) -> u64 {
        self.cluster
            .get_member(name)
            .and_then(|m| m.lineage.as_ref())
            .map_or(0, |l| l.generation)
    }
    /// Generation of the local data directory.
    pub(super) fn local_generation(&self) -> std::result::Result<u64, String> {
        node_state::read_generation(&self.config.state_dir(), &self.config.postgresql.data_dir)
    }

    /// Check if standby.signal file exists in the data directory.
    pub(super) fn has_standby_signal(&self) -> bool {
        self.config
            .postgresql
            .data_dir
            .join("standby.signal")
            .exists()
    }

    /// Whether the rewind-check marker (`<state_dir>/pg-ha.rewind_check`) exists.
    /// Before a standby start: [`timeline_files::local_fork`]
    /// with pg_control's minimum recovery point as the replayed position.
    /// Any read error gives None (no marker, today's behaviour), logged.
    pub(super) async fn start_fork_check(&self) -> Option<crate::timeline_files::ForkedOff> {
        let bound = match self.postgresql.controldata_replay_bound().await {
            Ok(b) => b?,
            Err(e) => {
                warn!("Forked-off check before the start skipped: {e}");
                return None;
            }
        };
        let data_dir = self.config.postgresql.data_dir.clone();
        let checked = tokio::task::spawn_blocking(move || {
            crate::timeline_files::local_fork(&data_dir, bound.0, bound.1)
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r);
        match checked {
            Ok(fork) => fork,
            Err(e) => {
                warn!("Forked-off check before the start skipped: {e}");
                None
            }
        }
    }

    /// On a running standby without the marker: the newest
    /// history in `pg_wal` is above every timeline the node has WAL on
    /// (cheap, local), and the live replay LSN is past the point where that
    /// timeline left the replay timeline. Then the rewind-check marker is
    /// created and the next cycle takes the RewindCheck path. Returns the
    /// cycle result when the marker was created.
    pub(super) async fn mark_forked_off_standby(&mut self) -> Option<CycleResult> {
        let data_dir = self.config.postgresql.data_dir.clone();
        let dir = data_dir.clone();
        let local =
            tokio::task::spawn_blocking(move || crate::timeline_files::local_timelines(&dir))
                .await
                .ok()?
                .ok()?;
        if local.newest_history <= local.highest_segment {
            return None;
        }
        let point = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            self.postgresql.replay_point(),
        )
        .await;
        let (lower_bound, replay) = match point {
            Ok(Ok(Some(p))) => p,
            Ok(Ok(None)) => return None,
            Ok(Err(e)) => return self.fork_check_failed(&e.to_string()),
            Err(_) => return self.fork_check_failed("replay point query timed out"),
        };
        let dir = data_dir.clone();
        let fork = match tokio::task::spawn_blocking(move || {
            crate::timeline_files::local_fork(&dir, lower_bound, replay)
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|r| r)
        {
            Ok(Some(f)) => f,
            Ok(None) => return None,
            Err(e) => return self.fork_check_failed(&e),
        };
        let reason = format!("standby forked off the newest timeline: {fork}");
        let marker_reason = reason.clone();
        let state_dir = self.config.state_dir();
        let created = tokio::task::spawn_blocking(move || {
            node_state::create_rewind_check_marker(&state_dir, &marker_reason)
        })
        .await
        .map_err(std::io::Error::other)
        .and_then(|r| r);
        if let Err(e) = created {
            return self.fork_check_failed(&format!(
                "{reason}, but the rewind-check marker could not be created: {e}"
            ));
        }
        warn!(
            timeline = fork.newest,
            switchpoint = %crate::postgresql::format_lsn(fork.switchpoint),
            replay_lsn = %crate::postgresql::format_lsn(fork.replay_lsn),
            "Created rewind-check marker: {reason}; pg_rewind runs once the leader is a confirmed primary"
        );
        let _ = self.touch_member().await;
        Some(CycleResult::Follower(format!(
            "created the rewind-check marker: {reason}"
        )))
    }

    /// A failed forked-off check: WARN at most once per minute; the cycle
    /// goes on as before (None).
    fn fork_check_failed(&mut self, why: &str) -> Option<CycleResult> {
        let now = std::time::Instant::now();
        if super::vote::log_due(
            self.fork_check_logged_at,
            now,
            std::time::Duration::from_secs(60),
        ) {
            self.fork_check_logged_at = Some(now);
            warn!("Forked-off check on the running standby failed: {why}");
        }
        None
    }

    pub(super) fn has_rewind_check_marker(&self) -> bool {
        node_state::has_rewind_check_marker(
            &self.config.state_dir(),
            &self.config.postgresql.data_dir,
        )
    }

    /// Log a D6 problem at ERROR once per distinct message (it repeats every
    /// cycle until someone acts).
    pub(super) fn log_timeline_problem(&mut self, message: String) {
        if self.timeline_problem_logged.as_deref() != Some(message.as_str()) {
            error!("{message}");
            self.timeline_problem_logged = Some(message);
        }
    }

    /// The identity of the timeline this primary writes WAL on right now.
    pub(super) async fn primary_timeline_id(
        &self,
    ) -> std::result::Result<crate::cluster::TimelineId, String> {
        let timeline = self
            .postgresql
            .primary_timeline()
            .await
            .map_err(|e| format!("could not read this primary's timeline: {e}"))?;
        let begin = timeline_files::timeline_begin(&self.config.postgresql.data_dir, timeline)?
            .ok_or_else(|| format!("no history file for this primary's timeline {timeline}"))?;
        Ok(crate::cluster::TimelineId { timeline, begin })
    }

    /// D6 Hold: keep `/timeline` equal to this lock-holding primary's
    /// timeline. Never lowers it, never overwrites another history or an
    /// unresolved promote by another node (those are logged as errors).
    pub(super) async fn record_cluster_timeline(&mut self) {
        match self.primary_timeline_id().await {
            Ok(own) => self.record_own_timeline(own).await,
            Err(e) => warn!("Not recording the cluster timeline this cycle: {e}"),
        }
    }

    /// D6 Hold for a standby leader (standby cluster): it never promotes, so
    /// the remote timeline it follows is this cluster's latest. Its newest
    /// history with WAL on it is that timeline.
    pub(super) async fn record_standby_leader_timeline(&mut self) {
        match timeline_files::newest_history(&self.config.postgresql.data_dir) {
            Ok(h) if h.wal => self.record_own_timeline(h.id()).await,
            Ok(h) => info!(
                "Not recording the cluster timeline yet: no WAL received on {} yet",
                h.id()
            ),
            Err(e) => warn!("Not recording the cluster timeline this cycle: {e}"),
        }
    }

    async fn record_own_timeline(&mut self, own: crate::cluster::TimelineId) {
        let own_generation = match self.local_generation() {
            Ok(g) => g,
            Err(e) => {
                warn!("Not recording the cluster timeline this cycle: {e}");
                return;
            }
        };
        match lineage::hold_action(
            &self.config.name,
            &self.cluster.timeline,
            &self.cluster.members,
            self.cluster.dcs_nodes,
            own,
            own_generation,
        ) {
            lineage::HoldAction::UpToDate => {
                self.timeline_problem_logged = None;
                self.finish_override();
            }
            lineage::HoldAction::Write(record) => {
                match self
                    .dcs
                    .write_cluster_timeline(&record, self.cluster.timeline.version())
                    .await
                {
                    Ok(true) => {
                        self.timeline_problem_logged = None;
                        self.finish_override();
                    }
                    Ok(false) => {
                        info!("/timeline changed since it was read; checking again next cycle")
                    }
                    Err(e) => warn!("Failed to record cluster timeline {own} in DCS: {e}"),
                }
            }
            lineage::HoldAction::Conflict(msg) => {
                self.log_timeline_problem(format!("Not recording the cluster timeline: {msg}"))
            }
        }
    }

    /// D6 (I2): write `pending` into `/timeline` before `pg_ctl promote`.
    /// Written once per lock term; retries after a failed promote reuse it.
    pub(super) async fn record_pending_promote(
        &mut self,
    ) -> std::result::Result<crate::cluster::PendingPromote, String> {
        if let Some(p) = &self.promote_pending {
            return Ok(p.clone());
        }
        let local = timeline_files::newest_history(&self.config.postgresql.data_dir)?;
        // The server run that will execute the promote, read now: a later
        // run is what makes this entry void for other nodes.
        let postmaster_start = timeline_files::server_run(&self.config.postgresql.data_dir)?
            .ok_or("postmaster.pid is missing: cannot identify the server run to promote")?;
        let own = self.own_eligibility();
        let accept_loss = matches!(own, OwnEligibility::Override(_));
        let generation = self.cluster.timeline.generation();
        let pending = lineage::plan_promote(
            &self.config.name,
            &self.latest_timeline(),
            generation,
            local,
            accept_loss,
            Some(postmaster_start),
        )?;
        if let OwnEligibility::Override(why) = &own {
            warn!(
                "Promoting on the operator's {} although {why}: the newer history is abandoned \
                 and the cluster moves to history generation {}; every other node must be \
                 reinitialized",
                node_state::ACCEPT_TIMELINE_LOSS_FILE,
                pending.generation
            );
        }
        let record = match self.cluster.timeline.record() {
            Some(r) => crate::cluster::TimelineRecord {
                pending: Some(pending.clone()),
                ..r.clone()
            },
            None => crate::cluster::TimelineRecord {
                timeline: pending.base_timeline,
                begin: pending.base_begin,
                primary: String::new(),
                generation,
                pending: Some(pending.clone()),
            },
        };
        match self
            .dcs
            .write_cluster_timeline(&record, self.cluster.timeline.version())
            .await
        {
            Ok(true) => {
                self.promote_pending = Some(pending.clone());
                Ok(pending)
            }
            Ok(false) => Err("/timeline changed since it was read; trying again next cycle".into()),
            Err(e) => Err(format!("could not record the pending promote in DCS: {e}")),
        }
    }

    /// D6: after a confirmed promote, replace this node's pending entry with
    /// the timeline PostgreSQL created. Failures leave the pending entry,
    /// which keeps other nodes out; the Hold path retries.
    pub(super) async fn confirm_promote(&mut self, pending: &crate::cluster::PendingPromote) {
        let new = match self.primary_timeline_id().await {
            Ok(id) => id,
            Err(e) => {
                warn!("Promoted, but {e}; recording the timeline next cycle");
                return;
            }
        };
        let record = match lineage::confirmed_record(&self.config.name, pending, new) {
            Ok(r) => r,
            Err(e) => {
                self.log_timeline_problem(format!("Promoted, but not recording the timeline: {e}"));
                return;
            }
        };
        if pending.generation > self.cluster.timeline.generation()
            && let Err(e) = node_state::write_generation(
                &self.config.state_dir(),
                &self.config.postgresql.data_dir,
                pending.generation,
            )
        {
            self.log_timeline_problem(format!(
                "Promoted on the operator override, but could not write history generation {} \
                 to {}: {e}; not recording the timeline",
                pending.generation,
                self.config
                    .state_dir()
                    .join(node_state::GENERATION_FILE)
                    .display()
            ));
            return;
        }
        // CAS against the entry this node wrote, read again: the cycle's view
        // predates the pending write.
        let current = match self.dcs.get_cluster().await {
            Ok(c) => c.timeline,
            Err(e) => {
                warn!("Promoted, but could not read /timeline: {e}; recording it next cycle");
                return;
            }
        };
        if current.record().and_then(|r| r.pending.as_ref()) != Some(pending) {
            self.log_timeline_problem(
                "Promoted, but /timeline no longer carries this node's pending promote; not \
                 overwriting it"
                    .into(),
            );
            return;
        }
        match self
            .dcs
            .write_cluster_timeline(&record, current.version())
            .await
        {
            Ok(true) => {
                info!("Recorded {new} as the latest timeline");
                self.promote_pending = None;
                self.timeline_problem_logged = None;
                self.finish_override();
            }
            Ok(false) => warn!("/timeline changed while recording {new}; retrying next cycle"),
            Err(e) => warn!("Failed to record {new} in DCS: {e}; retrying next cycle"),
        }
    }

    /// The override was recorded: the operator's file has done its job.
    fn finish_override(&mut self) {
        let state_dir = self.config.state_dir();
        if !node_state::has_accept_timeline_loss(&state_dir) {
            return;
        }
        match node_state::remove_accept_timeline_loss(&state_dir) {
            Ok(()) => info!(
                "Removed {}: this primary's timeline is recorded as the latest",
                node_state::ACCEPT_TIMELINE_LOSS_FILE
            ),
            Err(e) => warn!(
                "Could not remove {}: {e}",
                node_state::ACCEPT_TIMELINE_LOSS_FILE
            ),
        }
    }

    /// D6 / 2A: is the local data in an older generation than the cluster's
    /// (or is its generation unreadable)? None = not stale; otherwise the
    /// cluster's generation, the local one, and whether an override promote
    /// is still in progress.
    fn stale_generation(&self) -> Option<(u64, std::result::Result<u64, String>, bool)> {
        let recorded = self.cluster.timeline.generation();
        let (generation, in_progress) = match self.latest_timeline() {
            lineage::Latest::Known { generation, .. } => (generation, false),
            // An override promote may be creating the new generation: do not
            // follow or rewind onto its node until it is resolved.
            lineage::Latest::PendingUnresolved { pending } if pending.node == self.config.name => {
                return None;
            }
            lineage::Latest::PendingUnresolved { pending } => (
                recorded.max(pending.generation),
                pending.generation > recorded,
            ),
            lineage::Latest::Unknown(_) => (recorded, false),
        };
        match self.local_generation() {
            Ok(local) if local >= generation => None,
            local => Some((generation, local, in_progress)),
        }
    }

    pub(super) fn data_generation_is_stale(&self) -> bool {
        self.stale_generation().is_some()
    }

    /// D6 / 2A: data of an older history generation (an operator override
    /// accepted losing it) must never be rewound onto, followed from, or
    /// elected over the new history. Keep PostgreSQL stopped until the node
    /// is reinitialized. None = not stale.
    pub(super) async fn enforce_generation(&mut self) -> Option<CycleResult> {
        let (generation, local, in_progress) = self.stale_generation()?;
        let reason = match local {
            Ok(local) if in_progress => format!(
                "An operator override is moving the cluster to history generation {generation}; \
                 this node's data is in generation {local}. pg-ha keeps PostgreSQL stopped until \
                 the override is recorded or abandoned"
            ),
            Ok(local) => format!(
                "This node's data belongs to history generation {local}; the cluster is in \
                 generation {generation} after an operator override accepted losing the older \
                 history. pg-ha keeps PostgreSQL stopped and will not rewind or follow it. \
                 Operator action required: POST /reinitialize on this node to clone it again"
            ),
            Err(e) => format!(
                "Cannot read this node's history generation ({e}); pg-ha keeps PostgreSQL \
                 stopped. Operator action required: fix or remove the file, or POST \
                 /reinitialize on this node"
            ),
        };
        self.log_timeline_problem(reason);
        if let Err(e) = self
            .stop_held_postgres("stopped: data of an older history generation")
            .await
        {
            return Some(CycleResult::Error(format!(
                "older history generation: stop failed: {e}"
            )));
        }
        let _ = self.touch_member().await;
        Some(CycleResult::Error(
            "data of an older history generation; operator action required (see the ERROR log)"
                .into(),
        ))
    }

    /// Check if recovery.signal exists (targeted archive / point-in-time
    /// recovery). pg-ha never writes it; used only to explain why a server is
    /// in recovery pg-ha did not create.
    pub(super) fn has_recovery_signal(&self) -> bool {
        self.config
            .postgresql
            .data_dir
            .join("recovery.signal")
            .exists()
    }

    /// Check if this node recently rejoined/reconfigured and should not be disturbed.
    /// Returns true for `retry_timeout` seconds after the last standby config was written.
    ///
    /// This replaces the old `is_pg_streaming()` heuristic which used an unreliable
    /// 30-second file modification time window. Instead, we use the configured
    /// `retry_timeout` (default 10s) as the grace period after writing
    /// postgresql.auto.conf, preventing unnecessary reconfiguration churn.
    pub(super) fn is_recently_reconfigured(&self) -> bool {
        let auto_conf_path = self.config.postgresql.data_dir.join("postgresql.auto.conf");
        if let Ok(metadata) = std::fs::metadata(&auto_conf_path)
            && let Ok(modified) = metadata.modified()
            && let Ok(elapsed) = modified.elapsed()
        {
            // Don't reconfigure within retry_timeout of the last config write
            return elapsed.as_secs() < self.config.retry_timeout;
        }
        false
    }

    /// Read the current upstream host from postgresql.auto.conf (primary_conninfo).
    /// Returns the host name/IP the replica is currently streaming from.
    pub(super) fn read_current_upstream(&self) -> Option<String> {
        let auto_conf_path = self.config.postgresql.data_dir.join("postgresql.auto.conf");
        let content = std::fs::read_to_string(&auto_conf_path).ok()?;

        // Parse primary_conninfo line: primary_conninfo = 'host=XXX port=...'
        for line in content.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with("primary_conninfo") {
                // Extract host= value from the connection string
                if let Some(start) = trimmed.find("host=") {
                    let after_host = &trimmed[start + 5..];
                    let host = after_host
                        .split_whitespace()
                        .next()
                        .unwrap_or("")
                        .trim_matches('\'')
                        .trim_matches('"');
                    if !host.is_empty() {
                        return Some(host.to_string());
                    }
                }
            }
        }
        None
    }

    /// Check if this node is the lock owner
    pub(super) fn is_lock_owner(&self) -> bool {
        self.cluster
            .leader
            .as_ref()
            .is_some_and(|l| l.name == self.config.name)
    }
}
