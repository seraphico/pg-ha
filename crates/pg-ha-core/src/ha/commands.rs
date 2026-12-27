//! Command processing: switchover, failover, restart, and reinitialize commands
//! received from the management API.

use tracing::{debug, error, info, warn};

use crate::cluster::MemberRole;
use crate::commands::{CommandResponse, ManagementCommand};

use super::Ha;
use super::election::sync_failover_allowed;
use super::identity::PgIdentity;

/// A21: a candidate with the rewind-check marker may not campaign once the
/// lock is released (D6), while the other nodes defer to it.
fn marked_candidate_message(candidate: &str) -> String {
    format!("Candidate '{candidate}' has a rewind-check marker (not yet verified with pg_rewind)")
}

/// Rewind-check marker reason written when a restarted leader cannot be started.
const RESTART_START_FAILED_REASON: &str =
    "restart of the leader could not start PostgreSQL in time";

/// How a restart of the lock holder splits the lease that a renewal just
/// granted: the fast stop gets half, the start three quarters (the rest is
/// left for the fence and the lock release).
pub(super) fn restart_budgets(
    lease: std::time::Duration,
) -> (std::time::Duration, std::time::Duration) {
    (lease / 2, lease * 3 / 4)
}

impl Ha {
    /// Process pending management commands from the API
    ///
    /// Commands run before `run_cycle` loads the cluster, so `self.cluster`
    /// would be the previous cycle's view. The first command of a
    /// batch that is not rejected for shutdown reloads it from the DCS; a
    /// failed read keeps the old snapshot.
    pub(super) async fn process_commands(&mut self) {
        let mut refreshed = false;
        // The recovery commands must not judge an old snapshot.
        let mut dcs_error: Option<String> = None;
        while let Ok((cmd, reply_tx)) = self.cmd_rx.try_recv() {
            if self.shutting_down {
                let _ = reply_tx
                    .send(CommandResponse::rejected(
                        "Graceful shutdown in progress; command rejected",
                    ))
                    .await;
                continue;
            }
            if !refreshed {
                refreshed = true;
                match self.dcs.get_cluster().await {
                    Ok(cluster) => self.cluster = cluster,
                    Err(e) => {
                        debug!(
                            "Could not reload the cluster before handling a command: {e}; using the previous snapshot"
                        );
                        dcs_error = Some(e.to_string());
                    }
                }
            }
            let response = match cmd {
                ManagementCommand::Switchover {
                    leader,
                    candidate,
                    scheduled_at,
                } => {
                    self.handle_switchover_command(leader, candidate, scheduled_at)
                        .await
                }
                ManagementCommand::Failover { candidate } => {
                    self.handle_failover_command(candidate).await
                }
                ManagementCommand::CancelSwitchover => {
                    self.pending_switchover = None;
                    CommandResponse::accepted("Scheduled switchover cancelled")
                }
                ManagementCommand::Restart => self.handle_restart_command().await,
                ManagementCommand::Reinitialize => self.handle_reinitialize_command().await,
                ManagementCommand::RecoveryExplain => {
                    self.handle_recovery_explain(dcs_error.as_deref()).await
                }
                ManagementCommand::RecoveryGrant { lost, digest } => {
                    self.handle_recovery_grant(lost, digest, dcs_error.as_deref())
                        .await
                }
                ManagementCommand::RecoveryCancel => self.handle_recovery_cancel().await,
            };
            let _ = reply_tx.send(response).await;
        }
    }

    fn reject_if_sync_ineligible_candidate(&self, candidate: &str) -> Option<CommandResponse> {
        if self.sync_config_unresolved() {
            return Some(CommandResponse::rejected(format!(
                "Candidate '{candidate}' rejected: the stored /config is invalid and no valid configuration is known (fix it with PUT /config)"
            )));
        }
        let sync_mode = self.dynamic_config_state.last_config.sync_mode();
        if sync_failover_allowed(candidate, sync_mode, self.cluster.sync_state.as_ref()) {
            // Under a quorum `/sync`, a candidate that cannot win the
            // vote is refused here, before the leader gives up the lock.
            return self
                .quorum_win_refusal(candidate)
                .map(CommandResponse::rejected);
        }
        Some(CommandResponse::rejected(format!(
            "Candidate '{candidate}' is not a synchronous standby (sync mode requires /sync membership)"
        )))
    }

    /// Shared candidate checks for switchover and failover: member exists,
    /// Running, not nofailover, not rewind-check marked, sync-eligible.
    fn reject_if_ineligible_candidate(&self, candidate: &str) -> Option<CommandResponse> {
        match self.cluster.get_member(candidate) {
            None => Some(CommandResponse::rejected(format!(
                "Candidate '{candidate}' not found"
            ))),
            Some(m) if m.is_nofailover() => Some(CommandResponse::rejected(format!(
                "Candidate '{candidate}' has nofailover tag"
            ))),
            // failover_priority 0 is the same "never promote" setting.
            Some(m) if m.failover_priority() == 0 => Some(CommandResponse::rejected(format!(
                "Candidate '{candidate}' has failover_priority 0"
            ))),
            Some(m) if m.state != crate::cluster::MemberState::Running => Some(
                CommandResponse::rejected(format!("Candidate '{candidate}' is not running")),
            ),
            Some(m) if m.rewind_check => Some(CommandResponse::rejected(marked_candidate_message(
                candidate,
            ))),
            Some(m) if m.watchdog_failed => Some(CommandResponse::rejected(format!(
                "Candidate '{candidate}' cannot use its required watchdog"
            ))),
            _ => self.reject_if_sync_ineligible_candidate(candidate),
        }
    }

    async fn handle_switchover_command(
        &mut self,
        leader: Option<String>,
        candidate: Option<String>,
        scheduled_at: Option<String>,
    ) -> CommandResponse {
        // Validate: must be the current leader to initiate switchover
        if !self.is_leader {
            return CommandResponse::rejected("This node is not the leader");
        }

        // Validate leader name if specified
        if let Some(ref expected_leader) = leader
            && expected_leader != &self.config.name
        {
            return CommandResponse::rejected(format!(
                "Leader mismatch: expected '{}', actual '{}'",
                expected_leader, self.config.name
            ));
        }

        // The leader is the node being demoted: it cannot be its own
        // successor. Accepting it would release the lock with nobody named
        // to take over.
        if candidate.as_deref() == Some(self.config.name.as_str()) {
            return CommandResponse::rejected(format!(
                "Candidate '{}' is the current leader; name another member as the candidate",
                self.config.name
            ));
        }

        if let Some(ref cand) = candidate
            && let Some(resp) = self.reject_if_ineligible_candidate(cand)
        {
            return resp;
        }

        // Scheduled switchover is not implemented (was only stored in memory
        // and never executed). Reject rather than report a false success.
        if scheduled_at.is_some() {
            return CommandResponse::rejected(
                "scheduled switchover is not implemented; omit scheduled_at for an immediate switchover",
            );
        }

        // No candidate: the election excludes this leader. Demoting when no
        // other member may campaign would leave the cluster with no primary
        // and a /failover key that only a successful acquisition clears.
        if candidate.is_none() && !self.has_switchover_successor() {
            if let Some(why) = self.switchover_quorum_refusal() {
                return CommandResponse::rejected(why);
            }
            return CommandResponse::rejected(
                "No other running member can take over; refusing switchover without a candidate",
            );
        }

        // Execute immediate switchover. The leader lock stays until PostgreSQL
        // has stopped, so another node cannot promote while this one is still
        // writable (L5). standby.signal is written before the stop (D2).
        info!(candidate = ?candidate, "Initiating switchover");
        let failover_value = serde_json::json!({
            "leader": self.config.name,
            "candidate": candidate,
        });
        if let Err(e) = self
            .dcs
            .set_failover_value(&failover_value.to_string())
            .await
        {
            return CommandResponse::error(format!(
                "Switchover aborted: failed to write /failover: {e}"
            ));
        }

        // The HA loop is blocked inside this command, so renew once before the
        // stop. The lease then covers ttl - safety_margin from here.
        if !self.renew_held_lock().await {
            let _ = self.fence_for_lost_lease().await;
            return CommandResponse::error(
                "Switchover aborted: leader lock renewal failed; pg-ha keeps fencing it and holds the leader lock",
            );
        }

        // With a candidate, point primary_conninfo at it; without one the new
        // leader is unknown, so primary_conninfo is removed (D3).
        let candidate_conn_url = candidate
            .as_deref()
            .and_then(|c| self.cluster.get_member(c))
            .map(|m| m.conn_url.clone());
        let write_error = self.prepare_demotion(candidate_conn_url, None).await.err();
        if let Some(we) = &write_error {
            error!(
                "Failed to write standby configuration before stopping PostgreSQL: {we}; stopping it anyway"
            );
        }
        let stop_error = self.stop_after_demotion_write("fast").await.err();
        self.postgresql.set_role(MemberRole::Replica);

        // A failed stop comes first: PostgreSQL may still be writable, so the
        // lock is kept and later cycles keep fencing (stop_pending).
        if let Some(e) = stop_error {
            let write = write_error.map_or(String::new(), |we| {
                format!("; writing standby configuration also failed: {we}")
            });
            return CommandResponse::error(format!(
                "Switchover initiated, but stopping PostgreSQL failed: {e}; pg-ha keeps fencing it and holds the leader lock{write}"
            ));
        }

        if !self.release_leader_lock_if_stopped().await {
            let write = write_error.map_or(String::new(), |we| {
                format!("; writing standby configuration also failed: {we}")
            });
            return CommandResponse::error(format!(
                "Switchover stopped PostgreSQL, but the leader lock was not released{write}"
            ));
        }

        if let Some(we) = write_error {
            return CommandResponse::error(format!(
                "Switchover initiated and PostgreSQL stopped, but writing standby configuration failed: {we}"
            ));
        }

        CommandResponse::accepted("Switchover initiated, leader lock released")
    }

    async fn handle_failover_command(&mut self, candidate: Option<String>) -> CommandResponse {
        // Failover can be initiated from any node — it writes /failover key
        if let Some(ref cand) = candidate
            && let Some(resp) = self.reject_if_ineligible_candidate(cand)
        {
            return resp;
        }

        info!(candidate = ?candidate, "Initiating manual failover");
        let failover_value = serde_json::json!({
            "candidate": candidate,
        });
        if let Err(e) = self
            .dcs
            .set_failover_value(&failover_value.to_string())
            .await
        {
            return CommandResponse::error(format!(
                "Failover aborted: failed to write /failover: {e}"
            ));
        }

        CommandResponse::accepted("Failover request submitted")
    }

    async fn handle_restart_command(&mut self) -> CommandResponse {
        // D5: a held node stays stopped until the operator reinitializes it.
        // D6 / 2A: data of an older history generation is never started.
        if self.data_generation_is_stale() {
            return CommandResponse::rejected(
                "Restart refused: this node's data belongs to an older history generation; POST /reinitialize it",
            );
        }
        if self.refresh_rewind_hold() {
            return CommandResponse::rejected(
                "PostgreSQL is held after a pg_rewind failure; use POST /reinitialize (see the ERROR log)",
            );
        }
        info!("Restarting PostgreSQL (requested via API)");
        // D1: pg-ha starts PostgreSQL as a primary only while holding the
        // leader lock. `is_leader` is last cycle's value (commands run before
        // get_cluster), so the lock must also be ours in the current view.
        if self.is_leader && self.is_lock_owner() {
            return self.restart_lock_holder().await;
        }
        let stopped = {
            // Prepare the standby start before touching PostgreSQL; if that
            // fails, leave it as it is.
            if let Err(e) = self.prepare_standby_start().await {
                error!(
                    "Not restarting PostgreSQL: could not write the standby configuration ({e})"
                );
                return CommandResponse::error(format!(
                    "Not restarting PostgreSQL: standby configuration could not be written: {e}"
                ));
            }
            // It may be a writable primary without the lock: a failed stop
            // keeps it fenced (stop_pending).
            self.stop_after_demotion_write("fast").await
        };
        if let Err(e) = stopped {
            return CommandResponse::error(format!("Stop failed: {e}"));
        }
        if let Err(e) = self.postgresql.start().await {
            return CommandResponse::error(format!("Start failed: {e}"));
        }
        // Clear pending_restart flag after successful restart
        self.dynamic_config_state.clear_pending_restart();
        CommandResponse::accepted("PostgreSQL restarted")
    }

    /// POST /restart on the lock holder: PostgreSQL restarts in place, in its
    /// original role, while the leader lock stays ours.
    ///
    /// The HA loop is blocked inside this command and `run_cycle_bounded`
    /// races it against the leader lease, so the lock is renewed before the
    /// stop, between the stop and the start, and after the start, and every
    /// wait is bounded by the lease of the renewal made just before it. A
    /// failed renewal never leads to PostgreSQL being started as a primary.
    async fn restart_lock_holder(&mut self) -> CommandResponse {
        // Before the stop: a renewal that fails here fences the node as at any
        // lost renewal (pause mode has no lease fence: leave it untouched).
        if !self.renew_held_lock().await {
            if self.is_paused {
                return CommandResponse::error(
                    "Restart aborted: leader lock renewal failed; PostgreSQL was not touched",
                );
            }
            let _ = self.fence_for_lost_lease().await;
            return CommandResponse::error(
                "Restart aborted: leader lock renewal failed; pg-ha keeps fencing it and holds the leader lock",
            );
        }
        self.reconcile_watchdog().await;
        let (fast_wait, _) = restart_budgets(self.lease_remaining());

        // Keep standby.signal absent (legitimate primary restart under the
        // lock), but stop advertising /primary before PostgreSQL may stop
        // being writable. A failed stop sets stop_pending so later cycles
        // keep fencing while the lock is held.
        self.publish_not_primary().await;
        let mut result = self.postgresql.stop_bounded("fast", fast_wait).await;
        if result.is_err()
            && self.postgresql.is_running()
            && !self.postgresql.last_stop_unacknowledged()
        {
            // The postmaster answered but the fast stop does not finish (it
            // waits for a walsender of a frozen standby). Waiting longer would
            // let the lease expire: escalate once.
            warn!(
                "pg_ctl stop -m fast did not finish within {}s during restart; escalating to -m immediate",
                fast_wait.as_secs()
            );
            let immediate_wait = self.lease_remaining();
            result = self
                .postgresql
                .stop_bounded("immediate", immediate_wait)
                .await;
        }
        self.publish_not_primary().await;
        self.stop_pending = result.is_err();
        // A stop the postmaster did not answer must not keep the lock.
        self.fenced_unconfirmed = result.is_err() && self.stop_left_unanswered();
        if let Err(e) = result {
            return CommandResponse::error(format!(
                "Stop failed: {e}; pg-ha keeps fencing it and holds the leader lock"
            ));
        }

        // Between stop and start. PostgreSQL is down, so a failed renewal has
        // nothing to fence; it must not be started as a primary. The next
        // cycle releases the lock and starts it as a standby.
        if !self.renew_held_lock().await {
            self.reconcile_watchdog().await;
            return CommandResponse::error(
                "Restart aborted: PostgreSQL was stopped but not started because the leader lock renewal failed; the next cycle releases the lock and starts it as a standby",
            );
        }
        self.reconcile_watchdog().await;
        let (_, start_wait) = restart_budgets(self.lease_remaining());
        if let Err(reason) = self.arm_watchdog() {
            return self.restart_start_failed(&reason).await;
        }
        let started = match tokio::time::timeout(start_wait, self.postgresql.start()).await {
            Ok(r) => r.map_err(|e| e.to_string()),
            // The dropped `pg_ctl start` is killed with its process group,
            // but a postmaster it already forked runs on (it has a session
            // of its own) and may not have written postmaster.pid yet;
            // `restart_start_failed` looks for it before the lock is given up.
            Err(_) => Err(format!(
                "PostgreSQL did not start within {}s",
                start_wait.as_secs()
            )),
        };
        if let Err(e) = started {
            return self.restart_start_failed(&e).await;
        }

        // After the start.
        self.reconcile_watchdog().await;
        if !self.renew_held_lock().await {
            let _ = self.fence_for_lost_lease().await;
            return CommandResponse::error(
                "Restart aborted: leader lock renewal failed after the start; PostgreSQL was fenced",
            );
        }
        self.reconcile_watchdog().await;
        self.dynamic_config_state.clear_pending_restart();
        CommandResponse::accepted("PostgreSQL restarted")
    }

    /// The restarted leader could not be started in time: never hold the lock
    /// with no running primary. Fence a postmaster that is coming up, then
    /// release the lock so a normal failover can happen.
    async fn restart_start_failed(&mut self, cause: &str) -> CommandResponse {
        error!("Restart of the leader failed to start PostgreSQL: {cause}");
        if !self.postgresql.is_running() && !self.postgresql.postmaster_processes().is_empty() {
            // A postmaster that has not written its pid file yet: give the
            // file a short bounded time, otherwise stop it by signal.
            let bound = std::time::Duration::from_secs(1).min(self.lease_remaining() / 2);
            if !self.postgresql.wait_for_postmaster_pid_file(bound).await {
                self.postgresql.quit_postmasters(bound).await;
            }
        }
        if self.postgresql.is_running() {
            let _ = self
                .fence_primary("immediate", RESTART_START_FAILED_REASON, None)
                .await;
        }
        // The lock is given up only when no postmaster of this data
        // directory exists, pid file or not.
        if self.postgresql.postmaster_processes().is_empty()
            && self.release_leader_lock_if_stopped().await
        {
            self.set_leader_lease(None);
            self.reconcile_watchdog().await;
            CommandResponse::error(format!(
                "Start failed: {cause}; the leader lock was released so another node can take over"
            ))
        } else {
            CommandResponse::error(format!(
                "Start failed: {cause}; the leader lock could not be released (it is retried next cycle or expires after its TTL)"
            ))
        }
    }

    /// What is left of the lease, zero without one.
    fn lease_remaining(&self) -> std::time::Duration {
        self.leader_lease
            .map_or(std::time::Duration::ZERO, |l| l.remaining())
    }

    async fn handle_reinitialize_command(&mut self) -> CommandResponse {
        if self.is_leader {
            return CommandResponse::rejected("Cannot reinitialize the leader node");
        }
        info!("Reinitializing node (requested via API)");
        if self.postgresql.is_running() && self.pg_identity() == PgIdentity::Primary {
            // A primary without the lock may be writable: write
            // standby.signal + marker first, and never delete the data
            // directory under a server that could not be stopped.
            if let Err(e) = self
                .fence_primary(
                    "immediate",
                    "stopped for reinitialize while running as a primary without the leader lock",
                    None,
                )
                .await
            {
                return CommandResponse::error(format!(
                    "Reinitialize: stopping PostgreSQL failed: {e}; data directory not removed (pg-ha keeps fencing it)"
                ));
            }
        } else if self.postgresql.is_running() {
            // A stopped node has nothing to stop (pg_ctl stop would fail
            // without a postmaster); a running one that cannot be stopped
            // keeps its data.
            if let Err(e) = self.postgresql.stop("immediate").await {
                return CommandResponse::error(format!(
                    "Reinitialize: stopping PostgreSQL failed: {e}; data directory not removed"
                ));
            }
        }
        if let Err(e) = self.wipe_data_directory() {
            return CommandResponse::error(format!("Remove data dir failed: {e}"));
        }
        // The hold file went with the data directory.
        self.clear_rewind_hold();
        CommandResponse::accepted("Node reinitialized, will clone on next cycle")
    }
}
