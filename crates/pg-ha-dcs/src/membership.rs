//! The rules of `member add` as pure functions over plain data: which health
//! conditions refuse the change, which names collide, and whether a request
//! repeats a node that is already a member. Nothing here touches Raft; the
//! caller reads the membership, the member records and the metrics and passes
//! them in.
//!
//! The health conditions are gates against changing an unhealthy cluster,
//! not safety arguments: the member records they read can be one HA cycle
//! old. Safety rests on Raft's own membership change and on the removed-node
//! record.
use pg_ha_core::cluster::{Cluster, Member, MemberRole, MemberState, SyncKind};
use pg_ha_core::membership::{AddMemberRequest, MemberOpCode, MemberOpError, normalize_addr};
use serde_json::{Value, json};

use crate::bootstrap::fmt_node_id;
use crate::store::NodeId;

/// A voter that trails the leader's log by more than this many entries is not
/// caught up.
pub const CATCH_UP_LAG: u64 = 100;
/// The most nodes (voters and learners) a cluster accepts.
pub const MEMBER_LIMIT: usize = 15;

/// Why a change is refused: the error code, the fixed `details.reason`, a
/// message and extra `details` keys.
#[derive(Debug, Clone, PartialEq)]
pub struct Refusal {
    pub code: MemberOpCode,
    pub reason: &'static str,
    pub message: String,
    pub details: Value,
}

impl Refusal {
    fn refused(reason: &'static str, message: impl Into<String>, details: Value) -> Self {
        Self {
            code: MemberOpCode::MemberChangeRefused,
            reason,
            message: message.into(),
            details,
        }
    }

    fn conflict(reason: &'static str, message: impl Into<String>, details: Value) -> Self {
        Self {
            code: MemberOpCode::MemberConflict,
            reason,
            message: message.into(),
            details,
        }
    }

    /// The REST error object.
    pub fn into_error(self) -> MemberOpError {
        MemberOpError::with_reason(self.code, self.reason, self.message, self.details)
    }
}

/// The request with its id parsed and its address normalized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddTarget {
    pub node_id: NodeId,
    pub name: String,
    /// The address as asked, kept for the Raft membership.
    pub addr: String,
    /// The address as compared (host in lower case).
    pub addr_key: String,
}

impl AddTarget {
    /// `None` when the request does not validate.
    pub fn from_request(req: &AddMemberRequest) -> Option<Self> {
        let node_id = req.node_id_value()?;
        Some(Self {
            node_id,
            name: req.name.clone(),
            addr: req.addr.clone(),
            addr_key: normalize_addr(&req.addr),
        })
    }
}

/// What the leader's Raft metrics say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsSummary {
    /// The membership is a joint configuration.
    pub joint: bool,
    /// Every voter and how far its matched log trails the leader's last
    /// entry; `None` while the leader has no acknowledgement from it.
    pub voters: Vec<(NodeId, Option<u64>)>,
    /// Voters plus learners.
    pub node_count: usize,
}

fn record_of(cluster: &Cluster, id: NodeId) -> Option<&Member> {
    let hex = fmt_node_id(id);
    cluster.members.iter().find(|m| {
        m.node_id
            .as_deref()
            .is_some_and(|n| n.eq_ignore_ascii_case(&hex))
    })
}

/// The record of the lock holder when it is a running primary.
fn running_primary(cluster: &Cluster) -> Option<&Member> {
    let holder = cluster.leader_name()?;
    cluster
        .get_member(holder)
        .filter(|m| m.state == MemberState::Running && m.role == MemberRole::Primary)
}

/// The health gates of an add, in this order; the first that fails is
/// returned: `change_in_progress`, `voter_offline`, `voter_not_caught_up`,
/// `no_primary`, `cluster_paused`, `recovery_grant_active`,
/// `switchover_pending`, `sync_not_settled`, `member_limit`.
pub fn check_add_preconditions(cluster: &Cluster, metrics: &MetricsSummary) -> Result<(), Refusal> {
    if metrics.joint {
        return Err(Refusal::refused(
            "change_in_progress",
            "a membership change is still in progress",
            json!({}),
        ));
    }
    for (id, _) in &metrics.voters {
        if record_of(cluster, *id).is_none() {
            return Err(Refusal::refused(
                "voter_offline",
                format!(
                    "voting member {} has no live member record",
                    fmt_node_id(*id)
                ),
                json!({ "node_id": fmt_node_id(*id) }),
            ));
        }
    }
    for (id, lag) in &metrics.voters {
        if lag.is_none_or(|l| l > CATCH_UP_LAG) {
            return Err(Refusal::refused(
                "voter_not_caught_up",
                format!(
                    "voting member {} is more than {CATCH_UP_LAG} log entries behind",
                    fmt_node_id(*id)
                ),
                json!({ "node_id": fmt_node_id(*id), "lag_entries": lag }),
            ));
        }
    }
    let primary = running_primary(cluster);
    if primary.is_none() {
        return Err(Refusal::refused(
            "no_primary",
            "no running PostgreSQL primary holds the leader lock",
            json!({ "leader": cluster.leader_name() }),
        ));
    }
    if cluster
        .config
        .as_ref()
        .and_then(|c| c.data.get("pause"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err(Refusal::refused(
            "cluster_paused",
            "the cluster is paused",
            json!({}),
        ));
    }
    if cluster.recovery.is_some() {
        return Err(Refusal::refused(
            "recovery_grant_active",
            "a quorum recovery grant is active",
            json!({}),
        ));
    }
    if cluster.failover.is_some() {
        return Err(Refusal::refused(
            "switchover_pending",
            "a switchover or failover request is pending",
            json!({}),
        ));
    }
    let quorum_mode = cluster
        .sync_state
        .as_ref()
        .is_some_and(|s| !s.is_empty() && s.kind == SyncKind::Quorum);
    if quorum_mode && primary.and_then(|p| p.quorum_settled) != Some(true) {
        return Err(Refusal::refused(
            "sync_not_settled",
            "the quorum synchronous state is not settled yet",
            json!({ "quorum_settled": primary.and_then(|p| p.quorum_settled) }),
        ));
    }
    if metrics.node_count >= MEMBER_LIMIT {
        return Err(Refusal::refused(
            "member_limit",
            format!("the cluster already has {MEMBER_LIMIT} nodes"),
            json!({ "limit": MEMBER_LIMIT, "nodes": metrics.node_count }),
        ));
    }
    Ok(())
}

/// Collisions of the request with the cluster, in this order:
/// `node_id_removed`, `node_id_in_use`, `addr_in_use`, `name_in_use`.
///
/// `nodes` is the Raft membership (id, address). A name only collides with a
/// live record of another node: the record of the same id, or of an id in
/// the removed-node record, does not count. A repeat of an add is handled by
/// [`is_replay`] before this runs.
pub fn check_conflicts(
    target: &AddTarget,
    nodes: &[(NodeId, String)],
    members: &[Member],
    is_tombstoned: &dyn Fn(NodeId) -> bool,
) -> Result<(), Refusal> {
    if is_tombstoned(target.node_id) {
        return Err(Refusal::conflict(
            "node_id_removed",
            format!(
                "node id {} was removed from this cluster and cannot be added again; \
                 start the node with an empty Raft data directory to get a new id",
                fmt_node_id(target.node_id)
            ),
            json!({ "node_id": fmt_node_id(target.node_id) }),
        ));
    }
    if let Some((_, addr)) = nodes.iter().find(|(id, _)| *id == target.node_id) {
        return Err(Refusal::conflict(
            "node_id_in_use",
            format!(
                "node id {} is already a member at {addr}",
                fmt_node_id(target.node_id)
            ),
            json!({ "node_id": fmt_node_id(target.node_id), "addr": addr }),
        ));
    }
    if let Some((id, addr)) = nodes
        .iter()
        .find(|(_, addr)| normalize_addr(addr) == target.addr_key)
    {
        return Err(Refusal::conflict(
            "addr_in_use",
            format!("address {addr} belongs to member {}", fmt_node_id(*id)),
            json!({ "addr": addr, "node_id": fmt_node_id(*id) }),
        ));
    }
    let holder = members.iter().find(|m| {
        m.name.eq_ignore_ascii_case(&target.name)
            && match m
                .node_id
                .as_deref()
                .and_then(crate::bootstrap::parse_node_id)
            {
                Some(id) => id != target.node_id && !is_tombstoned(id),
                None => true,
            }
    });
    if let Some(m) = holder {
        return Err(Refusal::conflict(
            "name_in_use",
            format!("the name {} is used by a live member record", m.name),
            json!({ "name": m.name, "node_id": m.node_id }),
        ));
    }
    Ok(())
}

/// Does the request repeat a node that is already in the membership: same id
/// and same address, and no record of that id under another name?
pub fn is_replay(target: &AddTarget, nodes: &[(NodeId, String)], members: &[Member]) -> bool {
    let same = nodes
        .iter()
        .any(|(id, addr)| *id == target.node_id && normalize_addr(addr) == target.addr_key);
    if !same {
        return false;
    }
    let hex = fmt_node_id(target.node_id);
    let renamed = members.iter().any(|m| {
        m.node_id
            .as_deref()
            .is_some_and(|n| n.eq_ignore_ascii_case(&hex))
            && !m.name.eq_ignore_ascii_case(&target.name)
    });
    !renamed
}

#[cfg(test)]
mod tests;
