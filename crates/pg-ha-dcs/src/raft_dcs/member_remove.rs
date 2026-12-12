//! `member remove` on the Raft leader.
//!
//! The steps, each safe to repeat (see [`plan_remove`] for which of them a
//! call runs):
//!
//! 1. the health gates and the name check;
//! 2. the marker key `membership_change`, which makes `get_cluster()` show
//!    the node as `nosync` and `nofailover`;
//! 3. wait until the synchronous-replication state no longer counts the node
//!    (the quorum executor, not this code, takes it out of `/sync`; nothing
//!    here writes `/sync`);
//! 4. the gates again;
//! 5. the node's id into the removed-node record. From here on the removal
//!    only goes forward;
//! 6. the Raft membership change;
//! 7. the node's member record and the marker are deleted.
//!
//! When the node is the Raft leader itself, step 5 cannot come first: the
//! nodes would refuse the leader's own replication and the membership change
//! would hang. The change runs, the call answers, and the leader that follows
//! finishes 5 and 7: the next call of any membership operation does, or a
//! repeat of this one.
use std::collections::BTreeSet;

use openraft::ChangeMembers;
use serde_json::{Value, json};

use super::member_promote::in_progress;
use super::*;
use crate::membership::{
    ChangeKind, Marker, MarkerRead, MembershipState, RemoveKind, RemovePlan, RemoveStep,
    RemoveTarget, Tombstone, check_remove_preconditions, plan_remove,
};
use pg_ha_core::membership::{
    NOTICE_EVEN_VOTER_COUNT, NOTICE_REMOVAL_FINISHING, OUTCOME_ALREADY_REMOVED, OUTCOME_DRAINING,
    OUTCOME_FINISHING, OUTCOME_MEMBER_REMOVED, parse_node_id_hex,
};

/// How long one call waits for the drain, polling once per second.
const DRAIN_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
/// A shorter wait for tests that run the drain on purpose; 0 keeps
/// [`DRAIN_WAIT`].
#[cfg(test)]
pub(super) static DRAIN_WAIT_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
fn drain_wait() -> std::time::Duration {
    #[cfg(test)]
    {
        let ms = DRAIN_WAIT_MS.load(std::sync::atomic::Ordering::Relaxed);
        if ms > 0 {
            return std::time::Duration::from_millis(ms);
        }
    }
    DRAIN_WAIT
}
/// Attempts to write the removed-node record against concurrent writers.
const TOMBSTONE_ATTEMPTS: usize = 3;
/// Longest accepted `name` of a remove. Older members may have names the
/// strict rule for new members would refuse, so only the shape is checked.
const NAME_LIMIT: usize = 255;

fn invalid(field: &str, message: &str) -> MemberOpError {
    MemberOpError::new(
        MemberOpCode::InvalidRequest,
        message,
        json!({ "field": field }),
    )
}

fn write_conflict(message: impl Into<String>) -> MemberOpError {
    MemberOpError::with_reason(
        MemberOpCode::RaftUnavailable,
        "write_conflict",
        message,
        json!({}),
    )
}

/// How a run of steps ended.
enum Finished {
    /// Every step ran.
    Done,
    /// The node is the Raft leader that was removed: only the Raft change ran.
    LeaderStepsDown,
    /// The drain did not finish in time.
    Draining,
}

impl RaftDcs {
    fn own_id(&self) -> NodeId {
        self.raft.metrics().borrow().id
    }

    /// `member remove` on this node, which must be the Raft leader.
    pub(crate) async fn member_remove_local(
        &self,
        node_id: &str,
        name: &str,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        self.member_remove_inner(node_id, name, None).await
    }

    /// The remove, with an optional step to stop before. Only tests pass a
    /// step: the call then answers an error, as if the process had died there.
    pub(super) async fn member_remove_inner(
        &self,
        node_id: &str,
        name: &str,
        halt_before: Option<RemoveStep>,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        let target = parse_node_id_hex(node_id).ok_or_else(|| {
            invalid(
                "node_id",
                "node_id must be 16 hexadecimal digits and not zero",
            )
        })?;
        if name.is_empty()
            || name.chars().count() > NAME_LIMIT
            || name.chars().any(char::is_control)
        {
            return Err(invalid(
                "name",
                "name is required: the name of the node to remove (at most 255 characters)",
            ));
        }
        let Ok(_change) = self.membership_lock.try_lock() else {
            return Err(in_progress(
                "another membership change is running on this node",
            ));
        };
        self.ensure_leader().await?;
        // A removal of the previous Raft leader that is still to be finished
        // must not block this one.
        self.finish_pending_removal().await?;
        let state = self.membership_state();
        let marker = self.read_marker().await;
        let plan = plan_remove(
            target,
            &state,
            self.store.is_tombstoned(target),
            &marker,
            self.own_id(),
        )
        .map_err(|r| r.into_error())?;
        let record = self.record_of_node(target).await;
        if let Some((_, m)) = &record
            && !m.name.eq_ignore_ascii_case(name)
        {
            return Err(MemberOpError::with_reason(
                MemberOpCode::MemberConflict,
                "name",
                format!(
                    "node {} is named {}, not {name}",
                    fmt_node_id(target),
                    m.name
                ),
                json!({ "node_id": fmt_node_id(target), "name": m.name }),
            ));
        }
        let was_voter = state.voters().contains(&target);
        let finished = self
            .run_remove(target, name, &state, &plan, halt_before)
            .await?;
        let after = self.membership_state();
        let voters = after.voters().len();
        let role = if was_voter { "voter" } else { "learner" };
        let hex = fmt_node_id(target);
        let mut ok = MemberOpOk {
            code: OUTCOME_MEMBER_REMOVED.to_string(),
            message: String::new(),
            node_id: Some(hex.clone()),
            name: Some(name.to_string()),
            addr: state
                .nodes
                .contains(&target)
                .then(|| self.addr_of(target))
                .flatten(),
            role: Some(role.to_string()),
            change: None,
            notices: Vec::new(),
        };
        match finished {
            Finished::Draining => {
                ok.code = OUTCOME_DRAINING.to_string();
                ok.message = format!(
                    "node {name} is still counted by synchronous replication; repeat the command to continue"
                );
                ok.change = Some(self.change_json(&self.read_marker().await, &after).await);
            }
            Finished::LeaderStepsDown => {
                // Not done yet: the removed-node record is written by the
                // next leader. The answer says so (202) until a repeat
                // reports `already_removed`.
                ok.code = OUTCOME_FINISHING.to_string();
                ok.notices.push(NOTICE_REMOVAL_FINISHING.to_string());
                ok.message = format!(
                    "node {name} was the Raft leader and is out of the membership; the removal is \
                     not finished until the new leader records it as removed. Repeat the command \
                     against another node until it answers already_removed"
                );
                ok.change = Some(json!({
                    "op": "remove", "node_id": hex, "name": name, "phase": "finishing",
                }));
                Self::note_voters(&mut ok, voters);
            }
            Finished::Done => {
                if matches!(plan.kind, RemoveKind::AlreadyRemoved | RemoveKind::Finish) {
                    ok.code = OUTCOME_ALREADY_REMOVED.to_string();
                    ok.message = format!("node {name} is not a member of the cluster any more");
                } else {
                    ok.message = format!("node {name} was removed from the cluster");
                    info!(node_id = %hex, name = %name, "Removed node from the cluster");
                }
                Self::note_voters(&mut ok, voters);
            }
        }
        Ok(ok)
    }

    fn note_voters(ok: &mut MemberOpOk, voters: usize) {
        let majority = voters / 2 + 1;
        ok.message.push_str(&format!(
            "; the cluster has {voters} voting members and a majority of {majority}"
        ));
        if voters > 0 && voters.is_multiple_of(2) {
            ok.notices.push(NOTICE_EVEN_VOTER_COUNT.to_string());
        }
    }

    fn addr_of(&self, id: NodeId) -> Option<String> {
        self.raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .nodes()
            .find(|(n, _)| **n == id)
            .map(|(_, n)| n.addr.clone())
    }

    /// The key and record of the member record that carries `id`.
    async fn record_of_node(&self, id: NodeId) -> Option<(String, Member)> {
        let hex = fmt_node_id(id);
        self.store
            .get_prefix(&self.members_path())
            .await
            .into_iter()
            .find_map(|(key, e)| {
                let m = serde_json::from_str::<Member>(&e.value).ok()?;
                m.node_id
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(&hex))
                    .then_some((key, m))
            })
    }

    /// Run the steps of the plan in order.
    async fn run_remove(
        &self,
        target: NodeId,
        name: &str,
        state: &MembershipState,
        plan: &RemovePlan,
        halt_before: Option<RemoveStep>,
    ) -> std::result::Result<Finished, MemberOpError> {
        let remove_target = RemoveTarget {
            id: target,
            name: name.to_string(),
            is_voter: state.voters().contains(&target),
        };
        for step in &plan.steps {
            if halt_before == Some(*step) {
                return Err(raft_unavailable(format!("halted before {step:?}")));
            }
            match step {
                RemoveStep::Gates | RemoveStep::Recheck => {
                    self.check_gates(&remove_target).await?;
                }
                RemoveStep::CreateMarker => {
                    self.create_marker(target, name).await?;
                }
                RemoveStep::Drain => {
                    if !self.wait_for_drain(&remove_target).await? {
                        return Ok(Finished::Draining);
                    }
                }
                RemoveStep::Tombstone => {
                    // The drain can take a while and leadership may have moved
                    // on; `propose` would forward the write for a node that
                    // is no longer the leader. The marker stays and a repeat
                    // continues on the new leader.
                    self.ensure_leader().await?;
                    self.write_tombstone(target).await?;
                }
                RemoveStep::ChangeMembership => {
                    self.change_membership_for(target, plan.change).await?;
                }
                RemoveStep::DeleteRecord => self.delete_record(target).await,
                RemoveStep::DeleteMarker => self.delete_marker(target).await,
            }
        }
        let leader_removed =
            target == self.own_id() && plan.steps.last() == Some(&RemoveStep::ChangeMembership);
        Ok(if leader_removed {
            Finished::LeaderStepsDown
        } else {
            Finished::Done
        })
    }

    async fn check_gates(&self, target: &RemoveTarget) -> std::result::Result<(), MemberOpError> {
        let cluster = self
            .get_cluster()
            .await
            .map_err(|e| raft_unavailable(format!("cannot read the cluster state: {e}")))?;
        check_remove_preconditions(&cluster, &self.metrics_summary().await, target)
            .map_err(|r| r.into_error())
    }

    /// Create the marker; one that exists for the same node is the earlier
    /// call's, one for another node is a change in progress.
    async fn create_marker(
        &self,
        target: NodeId,
        name: &str,
    ) -> std::result::Result<(), MemberOpError> {
        let marker = Marker::remove(
            target,
            name,
            &self.addr_of(target).unwrap_or_default(),
            current_millis(),
        );
        let request = Request::Set {
            key: self.change_path(),
            value: serde_json::to_string(&marker).unwrap_or_default(),
            ttl: None,
            prev_exist: Some(false),
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };
        match self.propose(request).await {
            Ok(Response::Ok { .. }) => Ok(()),
            Ok(Response::NotChanged) => match self.read_marker().await {
                MarkerRead::Present { marker, .. } if marker.target() == Some(target) => Ok(()),
                _ => Err(in_progress("another membership change is in progress")),
            },
            Err(e) => Err(raft_unavailable(format!(
                "cannot write the membership-change marker: {e}"
            ))),
        }
    }

    /// Poll once a second until the node is out of the synchronous voter set
    /// and (quorum) the primary reports the state settled. `false` when the
    /// wait ran out.
    async fn wait_for_drain(
        &self,
        target: &RemoveTarget,
    ) -> std::result::Result<bool, MemberOpError> {
        let deadline = tokio::time::Instant::now() + drain_wait();
        loop {
            let cluster = self
                .get_cluster()
                .await
                .map_err(|e| raft_unavailable(format!("cannot read the cluster state: {e}")))?;
            if is_drained(&cluster, &target.name) {
                return Ok(true);
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(false);
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    }

    /// Add the id to the removed-node record, by compare-and-set against the
    /// version read.
    pub(super) async fn write_tombstone(
        &self,
        target: NodeId,
    ) -> std::result::Result<(), MemberOpError> {
        for _ in 0..TOMBSTONE_ATTEMPTS {
            let entry = self.store.get(&self.removed_path()).await;
            let (mut record, prev_exist, prev_version) = match &entry {
                None => (Tombstone::empty(), Some(false), None),
                Some(e) => (
                    Tombstone::parse(&e.value).map_err(|why| {
                        write_conflict(format!(
                            "the removed-node record cannot be read and is left alone: {why}"
                        ))
                    })?,
                    Some(true),
                    Some(e.version),
                ),
            };
            if !record.push(target) {
                return Ok(());
            }
            let request = Request::Set {
                key: self.removed_path(),
                value: record.render(),
                ttl: None,
                prev_exist,
                prev_value: None,
                prev_version,
                now: current_millis(),
            };
            match self.propose(request).await {
                Ok(Response::Ok { .. }) => return Ok(()),
                Ok(Response::NotChanged) => {}
                Err(e) => {
                    return Err(raft_unavailable(format!(
                        "cannot write the removed-node record: {e}"
                    )));
                }
            }
        }
        Err(write_conflict(
            "the removed-node record kept changing; repeat the command",
        ))
    }

    /// The Raft change. After any outcome the membership is read again: the
    /// answer of a call that failed or timed out does not say whether the
    /// entry was written.
    async fn change_membership_for(
        &self,
        target: NodeId,
        kind: ChangeKind,
    ) -> std::result::Result<(), MemberOpError> {
        let ids = BTreeSet::from([target]);
        let change = match kind {
            ChangeKind::RemoveVoter | ChangeKind::CompleteJoint => ChangeMembers::RemoveVoters(ids),
            ChangeKind::RemoveLearner => ChangeMembers::RemoveNodes(ids),
            ChangeKind::None => return Ok(()),
        };
        let failure = match tokio::time::timeout(
            self.write_timeout(),
            self.raft.change_membership(change, false),
        )
        .await
        {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(e)) => self.failed_change(Some(&e)),
            Err(_) => self.failed_change(None),
        };
        let now = self.membership_state();
        if now.committed && !now.is_joint() && !now.nodes.contains(&target) {
            return Ok(());
        }
        Err(failure)
    }

    /// Delete the node's member record (only the record that carries its id).
    /// A failure is logged: the record expires by its TTL.
    async fn delete_record(&self, target: NodeId) {
        let Some((key, _)) = self.record_of_node(target).await else {
            return;
        };
        let Some(entry) = self.store.get(&key).await else {
            return;
        };
        let request = Request::Delete {
            key,
            prev_value: Some(entry.value.clone()),
            recursive: false,
        };
        if let Err(e) = self.propose(request).await {
            warn!(node_id = %fmt_node_id(target), "Cannot delete the member record of a removed node: {e}");
        }
    }

    /// Delete the marker when it is the one of this node.
    async fn delete_marker(&self, target: NodeId) {
        let MarkerRead::Present { marker, raw } = self.read_marker().await else {
            return;
        };
        if marker.target() != Some(target) {
            return;
        }
        let request = Request::Delete {
            key: self.change_path(),
            prev_value: Some(raw),
            recursive: false,
        };
        if let Err(e) = self.propose(request).await {
            warn!(node_id = %fmt_node_id(target), "Cannot delete the membership-change marker: {e}");
        }
    }

    /// A removal whose Raft change is done and whose bookkeeping is not (the
    /// removed node was the Raft leader): write the record, delete the member
    /// record and the marker. Called before an add, a promote or a remove, so
    /// that the next membership operation never meets half a removal.
    pub(super) async fn finish_pending_removal(&self) -> std::result::Result<(), MemberOpError> {
        let MarkerRead::Present { marker, .. } = self.read_marker().await else {
            return Ok(());
        };
        let Some(target) = marker.target() else {
            return Ok(());
        };
        let state = self.membership_state();
        if !state.committed || state.is_joint() || state.nodes.contains(&target) {
            return Ok(());
        }
        info!(node_id = %fmt_node_id(target), "Finishing a removal that the previous Raft leader started");
        self.write_tombstone(target).await?;
        self.delete_record(target).await;
        self.delete_marker(target).await;
        Ok(())
    }

    /// `GET /cluster` `membership.change`.
    pub(super) async fn change_view(&self, records: &[Member], joint: bool) -> Option<Value> {
        let state = self.membership_state();
        match self.read_marker().await {
            MarkerRead::Unreadable { .. } => Some(json!({
                "op": null, "node_id": null, "name": null,
                "phase": "unreadable", "started_at_ms": null,
            })),
            marker @ MarkerRead::Present { .. } => Some(self.change_json(&marker, &state).await),
            MarkerRead::Absent if joint => {
                let remove = state.remove_target();
                let target = remove.or_else(|| state.promote_target());
                let hex = target.map(fmt_node_id);
                let name = hex.as_ref().and_then(|h| {
                    records
                        .iter()
                        .find(|m| m.node_id.as_deref() == Some(h.as_str()))
                        .map(|m| m.name.clone())
                });
                let op = if remove.is_some() {
                    Some("remove")
                } else {
                    target.map(|_| "promote")
                };
                Some(json!({
                    "op": op, "node_id": hex, "name": name, "phase": "joint",
                }))
            }
            MarkerRead::Absent => None,
        }
    }

    /// The change object of a readable marker.
    async fn change_json(&self, marker: &MarkerRead, state: &MembershipState) -> Value {
        let MarkerRead::Present { marker, .. } = marker else {
            return Value::Null;
        };
        let target = marker.target();
        let phase = if state.is_joint() {
            "joint"
        } else if target.is_some_and(|t| !state.nodes.contains(&t)) {
            "finishing"
        } else if target.is_some_and(|t| self.store.is_tombstoned(t)) {
            "removing"
        } else {
            "draining"
        };
        json!({
            "op": marker.op,
            "node_id": marker.node_id,
            "name": marker.name,
            "phase": phase,
            "started_at_ms": marker.started_at_ms,
        })
    }
}

/// The synchronous-replication state no longer counts `name`, and (quorum)
/// the primary reports it settled. No `/sync`, an empty one and an
/// asynchronous one have nothing to wait for.
fn is_drained(cluster: &Cluster, name: &str) -> bool {
    let Some(sync) = cluster.sync_state.as_ref().filter(|s| !s.is_empty()) else {
        return true;
    };
    if sync
        .sync_standby_names()
        .iter()
        .any(|n| n.eq_ignore_ascii_case(name))
    {
        return false;
    }
    if sync.kind != pg_ha_core::cluster::SyncKind::Quorum {
        return true;
    }
    cluster
        .leader_name()
        .and_then(|l| cluster.get_member(l))
        .is_some_and(|p| p.quorum_settled == Some(true))
}
