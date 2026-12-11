//! `member promote` and `member cancel` on the Raft leader.
//!
//! A promote is one `change_membership(AddVoterIds, retain = true)` call.
//! openraft turns it into two log entries: a joint configuration of the old
//! and the new voters, then the new voters alone. When the leader changes or
//! the call times out between the two, the group stays joint until someone
//! repeats the call with the same target, which writes the second entry.
//! Nothing completes it in the background, and the error of a failed call
//! does not say which step it stopped at, so a failure always reads the
//! membership again before it answers.
use std::collections::BTreeSet;

use openraft::ChangeMembers;
use openraft::error::{ChangeMembershipError, ClientWriteError, RaftError};
use serde_json::json;

use super::*;
use crate::membership::{
    CancelPlan, MembershipState, PromotePlan, check_promote_ready, plan_cancel, plan_promote,
};
use pg_ha_core::membership::{
    NOTICE_EVEN_VOTER_COUNT, OUTCOME_ALREADY_VOTER, OUTCOME_CHANGE_CANCELLED, OUTCOME_PROMOTED,
    parse_node_id_hex,
};

type WriteError = RaftError<NodeId, ClientWriteError<NodeId, BasicNode>>;

pub(super) fn in_progress(message: &str) -> MemberOpError {
    MemberOpError::with_reason(
        MemberOpCode::MemberChangeRefused,
        "change_in_progress",
        message,
        json!({}),
    )
}

impl RaftDcs {
    /// The effective membership as the promote and cancel rules read it.
    /// `committed` is true once the entry that holds it is applied; the
    /// effective membership alone also covers entries that are not committed.
    pub(super) fn membership_state(&self) -> MembershipState {
        let metrics = self.raft.metrics().borrow().clone();
        let stored = &metrics.membership_config;
        let committed = match (metrics.last_applied, stored.log_id()) {
            (_, None) => true,
            (Some(applied), Some(entry)) => applied.index >= entry.index,
            (None, Some(_)) => false,
        };
        let membership = stored.membership();
        MembershipState {
            nodes: membership.nodes().map(|(id, _)| *id).collect(),
            configs: membership.get_joint_config().clone(),
            committed,
        }
    }

    /// How far the leader's matched log of `id` trails its last entry; `None`
    /// while the leader has no acknowledgement from it.
    pub(super) fn matched_lag(&self, id: NodeId) -> Option<u64> {
        let metrics = self.raft.metrics().borrow().clone();
        let last = metrics.last_log_index.unwrap_or(0);
        metrics
            .replication
            .as_ref()
            .and_then(|r| r.get(&id))
            .and_then(|matched| matched.as_ref())
            .map(|m| last.saturating_sub(m.index))
    }

    /// Linearizable read of the leadership: `not_raft_leader` when another
    /// node leads.
    pub(super) async fn ensure_leader(&self) -> std::result::Result<(), MemberOpError> {
        match tokio::time::timeout(self.write_timeout(), self.raft.ensure_linearizable()).await {
            Err(_) => Err(raft_unavailable("the Raft leader check timed out")),
            Ok(Ok(_)) => Ok(()),
            Ok(Err(RaftError::APIError(openraft::error::CheckIsLeaderError::ForwardToLeader(
                _,
            )))) => Err(op_error(
                MemberOpCode::NotRaftLeader,
                "this node is not the Raft leader",
            )),
            Ok(Err(e)) => Err(raft_unavailable(format!("Raft leader check failed: {e}"))),
        }
    }

    /// `member promote` on this node, which must be the Raft leader.
    ///
    /// 1. leadership check;
    /// 2. a node that already votes answers `already_voter`; the joint step
    ///    of this very promote is completed without the health gates (the
    ///    node votes already and, after a leader change, the leader may not
    ///    know its progress yet); any other joint configuration is refused;
    /// 3. a learner passes the health gates and the catch-up check;
    /// 4. the membership change.
    pub(crate) async fn member_promote_local(
        &self,
        node_id: &str,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        let target = parse_node_id_hex(node_id).ok_or_else(|| {
            MemberOpError::new(
                MemberOpCode::InvalidRequest,
                "node_id must be 16 hexadecimal digits and not zero",
                json!({ "field": "node_id" }),
            )
        })?;
        let Ok(_change) = self.membership_lock.try_lock() else {
            return Err(in_progress(
                "another membership change is running on this node",
            ));
        };
        self.ensure_leader().await?;
        self.finish_pending_removal().await?;
        let state = self.membership_state();
        match plan_promote(target, &state).map_err(|r| r.into_error())? {
            PromotePlan::AlreadyVoter => {
                return Ok(self
                    .promote_reply(target, OUTCOME_ALREADY_VOTER, state.voters().len())
                    .await);
            }
            PromotePlan::CompleteJoint => {
                info!(
                    node_id = %fmt_node_id(target),
                    "Finishing the joint configuration of an earlier promote"
                );
            }
            PromotePlan::Start => {
                let cluster = self
                    .get_cluster()
                    .await
                    .map_err(|e| raft_unavailable(format!("cannot read the cluster state: {e}")))?;
                check_promote_ready(
                    &cluster,
                    &self.metrics_summary().await,
                    target,
                    self.matched_lag(target),
                )
                .map_err(|r| r.into_error())?;
            }
        }
        let change = ChangeMembers::AddVoterIds(BTreeSet::from([target]));
        match tokio::time::timeout(
            self.write_timeout(),
            self.raft.change_membership(change, true),
        )
        .await
        {
            Ok(Ok(resp)) => {
                let voters = resp.membership.as_ref().map_or_else(
                    || self.membership_state().voters().len(),
                    |m| m.voter_ids().count(),
                );
                info!(
                    node_id = %fmt_node_id(target),
                    voters,
                    "Promoted Raft learner to voting member"
                );
                Ok(self.promote_reply(target, OUTCOME_PROMOTED, voters).await)
            }
            Ok(Err(e)) => Err(self.failed_change(Some(&e))),
            Err(_) => Err(self.failed_change(None)),
        }
    }

    /// `member cancel` on this node, which must be the Raft leader: roll the
    /// joint step of a promote back to the old voters. The learner stays in
    /// the membership.
    pub(crate) async fn member_cancel_local(
        &self,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        let Ok(_change) = self.membership_lock.try_lock() else {
            return Err(in_progress(
                "another membership change is running on this node",
            ));
        };
        self.ensure_leader().await?;
        let marker = self.read_marker().await;
        let (old, target) = match plan_cancel(&self.membership_state(), &marker, &|id| {
            self.store.is_tombstoned(id)
        })
        .map_err(|r| r.into_error())?
        {
            CancelPlan::RollBackJoint { old, target } => (old, target),
            CancelPlan::ClearMarker { raw, marker } => {
                return self.clear_marker(raw, marker).await;
            }
        };
        let change = ChangeMembers::ReplaceAllVoters(old.clone());
        let failure = match tokio::time::timeout(
            self.write_timeout(),
            self.raft.change_membership(change, true),
        )
        .await
        {
            Ok(Ok(_)) => None,
            Ok(Err(e)) => Some(self.failed_change(Some(&e))),
            Err(_) => Some(self.failed_change(None)),
        };
        if let Some(err) = failure {
            // The entry may have been written although the call failed (the
            // answer got lost): voters that are the old ones again mean done.
            let state = self.membership_state();
            if !(state.committed && !state.is_joint() && state.voters() == old) {
                return Err(err);
            }
        }
        info!(
            node_id = %fmt_node_id(target),
            "Rolled back the joint configuration of a promote"
        );
        let mut ok = self
            .promote_reply(target, OUTCOME_CHANGE_CANCELLED, old.len())
            .await;
        ok.role = Some("learner".to_string());
        ok.message = format!(
            "the promote of node {} is rolled back; it is a learner again and the voting members are the {} before it",
            fmt_node_id(target),
            old.len()
        );
        ok.notices.clear();
        Ok(ok)
    }

    /// Delete a marker that is still before its point of no return. A marker
    /// somebody else deleted meanwhile counts as done.
    async fn clear_marker(
        &self,
        raw: String,
        marker: Option<crate::membership::Marker>,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        let request = Request::Delete {
            key: self.change_path(),
            prev_value: Some(raw),
            recursive: false,
        };
        self.propose(request)
            .await
            .map_err(|e| raft_unavailable(format!("cannot delete the marker: {e}")))?;
        let who = marker.as_ref().map_or_else(
            || "the unreadable marker".to_string(),
            |m| format!("the removal of node {}", m.name),
        );
        info!("Cancelled {who}");
        Ok(MemberOpOk {
            code: OUTCOME_CHANGE_CANCELLED.to_string(),
            message: marker.as_ref().map_or_else(
                || "the unreadable membership-change marker is deleted".to_string(),
                |m| {
                    format!(
                        "the removal of node {} is cancelled; it is still a member",
                        m.name
                    )
                },
            ),
            node_id: marker.as_ref().map(|m| m.node_id.clone()),
            name: marker.as_ref().map(|m| m.name.clone()),
            addr: marker.as_ref().map(|m| m.addr.clone()),
            role: None,
            change: None,
            notices: Vec::new(),
        })
    }

    /// The error of a membership change that did not return `Ok`; `None` is a
    /// timeout. `change_in_progress` and `member_not_found` are refusals
    /// without a side effect. Anything else could have written the first
    /// entry, so the membership is read again: a joint configuration is
    /// `membership_joint`, which names both voter sets.
    pub(super) fn failed_change(&self, err: Option<&WriteError>) -> MemberOpError {
        match err {
            Some(RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::InProgress(_),
            ))) => return in_progress("a membership change is still in progress"),
            Some(RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::LearnerNotFound(e),
            ))) => {
                return MemberOpError::with_reason(
                    MemberOpCode::MemberNotFound,
                    "not_a_member",
                    format!("the node is not in the Raft membership: {e}"),
                    json!({}),
                );
            }
            _ => {}
        }
        let state = self.membership_state();
        if state.is_joint() {
            let voters: Vec<Vec<String>> = state
                .configs
                .iter()
                .map(|c| c.iter().map(|id| fmt_node_id(*id)).collect())
                .collect();
            return MemberOpError::new(
                MemberOpCode::MembershipJoint,
                "the membership is in a joint configuration; repeat the command that started it to finish it, or cancel it",
                json!({ "joint_voters": voters }),
            );
        }
        match err {
            None => raft_unavailable("the membership change timed out"),
            Some(RaftError::APIError(ClientWriteError::ForwardToLeader(_))) => op_error(
                MemberOpCode::NotRaftLeader,
                "this node is not the Raft leader",
            ),
            Some(e) => raft_unavailable(format!("the membership change failed: {e}")),
        }
    }

    /// The success body of a promote or a cancel: `voters` is the number of
    /// voting members afterwards.
    async fn promote_reply(&self, target: NodeId, outcome: &str, voters: usize) -> MemberOpOk {
        let hex = fmt_node_id(target);
        let addr = self
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .nodes()
            .find(|(id, _)| **id == target)
            .map(|(_, n)| n.addr.clone());
        let name = self
            .store
            .get_prefix(&self.members_path())
            .await
            .values()
            .filter_map(|e| serde_json::from_str::<Member>(&e.value).ok())
            .find(|m| m.node_id.as_deref() == Some(hex.as_str()))
            .map(|m| m.name);
        let who = name.clone().unwrap_or_else(|| hex.clone());
        let majority = voters / 2 + 1;
        let mut notices = Vec::new();
        let mut message = if outcome == OUTCOME_ALREADY_VOTER {
            format!("node {who} is already a voting member")
        } else {
            format!("node {who} is now a voting member")
        };
        message.push_str(&format!(
            "; the cluster has {voters} voting members and a majority of {majority}"
        ));
        if voters > 0 && voters.is_multiple_of(2) {
            notices.push(NOTICE_EVEN_VOTER_COUNT.to_string());
            message.push_str(&format!(
                "; an even count tolerates no more failed voting members than {} voting members do",
                voters - 1
            ));
        }
        MemberOpOk {
            code: outcome.to_string(),
            message,
            node_id: Some(hex),
            name,
            addr,
            role: Some("voter".to_string()),
            change: None,
            notices,
        }
    }
}
