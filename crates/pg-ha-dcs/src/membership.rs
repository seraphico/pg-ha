//! The rules of `member add`, `member promote`, `member remove` and `member cancel` as pure functions over plain data: which health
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
use pg_ha_core::dynamic_config::GlobalConfig;
use pg_ha_core::membership::{
    AddMemberRequest, MemberOpCode, MemberOpError, normalize_addr, parse_node_id_hex,
};
use pg_ha_core::synchronous_mode::SynchronousMode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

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

    fn not_found(reason: &'static str, message: impl Into<String>, details: Value) -> Self {
        Self {
            code: MemberOpCode::MemberNotFound,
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
    /// The membership-change marker key.
    pub marker: MarkerRead,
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
    check_health(cluster, metrics, &HealthScope::CHANGE)?;
    if metrics.node_count >= MEMBER_LIMIT {
        return Err(Refusal::refused(
            "member_limit",
            format!("the cluster already has {MEMBER_LIMIT} nodes"),
            json!({ "limit": MEMBER_LIMIT, "nodes": metrics.node_count }),
        ));
    }
    Ok(())
}
/// Which of the shared gates apply.
struct HealthScope {
    /// A marker key (or one that cannot be read) is a change in progress.
    marker_blocks: bool,
    /// The voters that must be online and caught up: none for a learner
    /// that is removed.
    check_voters: bool,
    /// A voter that is not asked about: the node that is removed.
    skip: Option<NodeId>,
}
impl HealthScope {
    /// Add and promote.
    const CHANGE: HealthScope = HealthScope {
        marker_blocks: true,
        check_voters: true,
        skip: None,
    };
}
/// The health gates every membership change shares, in the order of
/// [`check_add_preconditions`] without `member_limit`.
fn check_health(
    cluster: &Cluster,
    metrics: &MetricsSummary,
    scope: &HealthScope,
) -> Result<(), Refusal> {
    if metrics.joint {
        return Err(Refusal::refused(
            "change_in_progress",
            "a membership change is still in progress",
            json!({}),
        ));
    }
    if scope.marker_blocks && !matches!(metrics.marker, MarkerRead::Absent) {
        return Err(Refusal::refused(
            "change_in_progress",
            "a node removal is in progress; repeat it or cancel it first",
            json!({ "change": metrics.marker.summary() }),
        ));
    }
    let asked = |id: &NodeId| scope.check_voters && scope.skip != Some(*id);
    for (id, _) in metrics.voters.iter().filter(|(id, _)| asked(id)) {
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
    for (id, lag) in metrics.voters.iter().filter(|(id, _)| asked(id)) {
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

/// The Raft membership as the promote and cancel rules read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MembershipState {
    /// Every node: voters and learners.
    pub nodes: BTreeSet<NodeId>,
    /// The voter sets of the configuration: one, or two while joint (the
    /// old set first).
    pub configs: Vec<BTreeSet<NodeId>>,
    /// The configuration is committed and applied.
    pub committed: bool,
}
impl MembershipState {
    pub fn is_joint(&self) -> bool {
        self.configs.len() > 1
    }
    /// Voters of the configuration; during a joint configuration the voters
    /// of both sets.
    pub fn voters(&self) -> BTreeSet<NodeId> {
        self.configs.iter().flatten().copied().collect()
    }
    /// The node a remove is taking out, when the configuration is the joint
    /// step of a remove: the old voters, and the new voters that are the old
    /// ones less exactly one id.
    pub fn remove_target(&self) -> Option<NodeId> {
        let [old, new] = self.configs.as_slice() else {
            return None;
        };
        if !new.is_subset(old) {
            return None;
        }
        let mut gone = old.difference(new);
        match (gone.next(), gone.next()) {
            (Some(id), None) => Some(*id),
            _ => None,
        }
    }
    /// The node a promote is adding, when the configuration is the joint step
    /// of a promote: the old voters plus exactly one id.
    pub fn promote_target(&self) -> Option<NodeId> {
        let [old, new] = self.configs.as_slice() else {
            return None;
        };
        if !old.is_subset(new) {
            return None;
        }
        let mut added = new.difference(old);
        match (added.next(), added.next()) {
            (Some(id), None) => Some(*id),
            _ => None,
        }
    }
}
/// What `member promote` has to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromotePlan {
    /// The node already votes and the configuration is settled.
    AlreadyVoter,
    /// The configuration is the joint step of this very promote: finish it.
    /// The health gates and the catch-up check do not apply any more.
    CompleteJoint,
    /// A learner to promote: check health and catch-up, then change.
    Start,
}
fn change_in_progress(message: impl Into<String>, details: Value) -> Refusal {
    Refusal::refused("change_in_progress", message, details)
}
/// Decide what a promote of `target` does, from the membership alone.
/// Nothing is changed by a refusal.
pub fn plan_promote(target: NodeId, state: &MembershipState) -> Result<PromotePlan, Refusal> {
    let hex = fmt_node_id(target);
    if !state.nodes.contains(&target) {
        return Err(Refusal::not_found(
            "not_a_member",
            format!("node {hex} is not in the Raft membership; add it first"),
            json!({ "node_id": hex }),
        ));
    }
    if !state.committed {
        return Err(change_in_progress(
            "a membership change is still in progress",
            json!({}),
        ));
    }
    if state.is_joint() {
        return match state.promote_target() {
            Some(t) if t == target => Ok(PromotePlan::CompleteJoint),
            Some(t) => Err(change_in_progress(
                format!(
                    "the promote of node {} is unfinished; repeat that promote or cancel it first",
                    fmt_node_id(t)
                ),
                json!({ "joint_target": fmt_node_id(t) }),
            )),
            None => Err(change_in_progress(
                "another membership change is in progress",
                json!({}),
            )),
        };
    }
    if state.voters().contains(&target) {
        Ok(PromotePlan::AlreadyVoter)
    } else {
        Ok(PromotePlan::Start)
    }
}
/// The gates before a new promote: the health conditions of every change,
/// then `learner_not_caught_up`. `lag` is how far the learner's matched log
/// trails the leader's last entry; `None` while the leader has no
/// acknowledgement from it, which also counts as not caught up.
pub fn check_promote_ready(
    cluster: &Cluster,
    metrics: &MetricsSummary,
    target: NodeId,
    lag: Option<u64>,
) -> Result<(), Refusal> {
    check_health(cluster, metrics, &HealthScope::CHANGE)?;
    if lag.is_none_or(|l| l > CATCH_UP_LAG) {
        return Err(Refusal::refused(
            "learner_not_caught_up",
            format!(
                "node {} is not within {CATCH_UP_LAG} log entries of the leader yet",
                fmt_node_id(target)
            ),
            json!({ "node_id": fmt_node_id(target), "lag_entries": lag }),
        ));
    }
    Ok(())
}
/// The value of the `removed_nodes` key, read strictly for a write: the ids
/// of nodes that were removed, oldest first. (The reader in the store is
/// lenient on purpose: a damaged record must not lock healthy nodes out. A
/// writer must not overwrite what it cannot read.)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tombstone {
    ids: Vec<NodeId>,
}
/// The most ids a tombstone keeps; the oldest are dropped.
pub const TOMBSTONE_LIMIT: usize = 1000;
#[derive(Deserialize)]
struct TombstoneWire {
    format_version: u64,
    ids: Vec<String>,
}
impl Tombstone {
    pub fn empty() -> Self {
        Self { ids: Vec::new() }
    }
    /// `Err` for anything but `{"format_version":1,"ids":[<16 hex>...]}`
    /// without repeated ids.
    pub fn parse(value: &str) -> Result<Self, String> {
        let wire: TombstoneWire =
            serde_json::from_str(value).map_err(|e| format!("not a removed-node record: {e}"))?;
        if wire.format_version != 1 {
            return Err(format!(
                "unsupported removed-node record version {}",
                wire.format_version
            ));
        }
        let mut ids = Vec::with_capacity(wire.ids.len());
        for text in &wire.ids {
            let id = crate::bootstrap::parse_node_id(text)
                .ok_or_else(|| format!("{text:?} is not a node id"))?;
            if ids.contains(&id) {
                return Err(format!("node id {text} is listed twice"));
            }
            ids.push(id);
        }
        Ok(Self { ids })
    }
    pub fn contains(&self, id: NodeId) -> bool {
        self.ids.contains(&id)
    }
    /// Add `id`; `false` when it was in the record already. Above
    /// [`TOMBSTONE_LIMIT`] ids the oldest are dropped.
    pub fn push(&mut self, id: NodeId) -> bool {
        if self.contains(id) {
            return false;
        }
        self.ids.push(id);
        if self.ids.len() > TOMBSTONE_LIMIT {
            let excess = self.ids.len() - TOMBSTONE_LIMIT;
            self.ids.drain(..excess);
        }
        true
    }
    pub fn len(&self) -> usize {
        self.ids.len()
    }
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
    pub fn render(&self) -> String {
        json!({
            "format_version": 1,
            "ids": self.ids.iter().map(|id| fmt_node_id(*id)).collect::<Vec<_>>(),
        })
        .to_string()
    }
}
/// The value of the `membership_change` key: the removal in progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Marker {
    pub format_version: u64,
    /// Always `remove` in this version.
    pub op: String,
    pub node_id: String,
    pub name: String,
    pub addr: String,
    pub started_at_ms: u64,
}
impl Marker {
    pub fn remove(node_id: NodeId, name: &str, addr: &str, started_at_ms: u64) -> Self {
        Self {
            format_version: 1,
            op: "remove".to_string(),
            node_id: fmt_node_id(node_id),
            name: name.to_string(),
            addr: addr.to_string(),
            started_at_ms,
        }
    }
    /// The node the marker is about.
    pub fn target(&self) -> Option<NodeId> {
        parse_node_id_hex(&self.node_id)
    }
}
/// What the `membership_change` key holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkerRead {
    Absent,
    /// A marker this version understands; `raw` is the stored text, for a
    /// compare-and-delete.
    Present {
        marker: Marker,
        raw: String,
    },
    /// The key exists but is not a marker this version understands. It counts
    /// as a change in progress, never as none.
    Unreadable {
        raw: String,
    },
}
impl MarkerRead {
    /// Parse the stored text.
    pub fn parse(raw: &str) -> Self {
        match serde_json::from_str::<Marker>(raw) {
            Ok(marker)
                if marker.format_version == 1
                    && marker.op == "remove"
                    && marker.target().is_some() =>
            {
                Self::Present {
                    marker,
                    raw: raw.to_string(),
                }
            }
            _ => Self::Unreadable {
                raw: raw.to_string(),
            },
        }
    }
    /// The node of a readable marker.
    pub fn target(&self) -> Option<NodeId> {
        match self {
            Self::Present { marker, .. } => marker.target(),
            _ => None,
        }
    }
    fn summary(&self) -> Value {
        match self {
            Self::Absent => Value::Null,
            Self::Present { marker, .. } => json!({
                "op": marker.op, "node_id": marker.node_id, "name": marker.name,
            }),
            Self::Unreadable { .. } => json!({ "op": null, "unreadable": true }),
        }
    }
}
/// One step of a remove, in the order they run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoveStep {
    /// The health gates and the name check.
    Gates,
    /// Create the `membership_change` marker.
    CreateMarker,
    /// Wait until the synchronous-replication state no longer counts the node.
    Drain,
    /// The gates again, after the wait.
    Recheck,
    /// Add the id to the removed-node record: the point of no return.
    Tombstone,
    /// The Raft membership change.
    ChangeMembership,
    /// Delete the node's member record.
    DeleteRecord,
    /// Delete the marker.
    DeleteMarker,
}
/// What the request found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoveKind {
    /// Nothing started: the whole sequence.
    Fresh,
    /// Continues an earlier call.
    Resume,
    /// The node left the membership, the bookkeeping is unfinished.
    Finish,
    /// Everything is done.
    AlreadyRemoved,
}
/// The Raft change a remove makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeKind {
    /// `RemoveVoters`, keeping no learner.
    RemoveVoter,
    /// `RemoveNodes`.
    RemoveLearner,
    /// The joint configuration of an earlier remove: finish it with the same
    /// call.
    CompleteJoint,
    /// No Raft change (the node is out already).
    None,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovePlan {
    pub kind: RemoveKind,
    pub change: ChangeKind,
    pub steps: Vec<RemoveStep>,
}
/// Decide what a remove of `target` has to do, from the membership, the
/// removed-node record and the marker alone. `self_id` is the node that
/// executes it (the Raft leader).
///
/// A target that is the executing leader goes out in another order: it steps
/// down once the membership without it is applied, and the nodes refuse its
/// Raft traffic as soon as the removed-node record has its id, which would
/// stop it from replicating the very change that removes it. So the change
/// comes first and the record, the member record and the marker are left to
/// the next leader (a repeat of the command, or the next membership
/// operation).
pub fn plan_remove(
    target: NodeId,
    state: &MembershipState,
    tombstoned: bool,
    marker: &MarkerRead,
    self_id: NodeId,
) -> Result<RemovePlan, Refusal> {
    use RemoveStep::*;
    if matches!(marker, MarkerRead::Unreadable { .. }) {
        return Err(change_in_progress(
            "the membership-change marker cannot be read; cancel it first",
            json!({}),
        ));
    }
    if !state.committed {
        return Err(change_in_progress(
            "a membership change is still in progress",
            json!({}),
        ));
    }
    let hex = fmt_node_id(target);
    let is_self = target == self_id;
    let marker_id = marker.target();
    // Steps that follow the Raft change.
    let tail = |steps: &mut Vec<RemoveStep>| {
        if !is_self {
            steps.extend([DeleteRecord, DeleteMarker]);
        }
    };
    if state.is_joint() {
        if state.remove_target() != Some(target) {
            return Err(change_in_progress(
                "another membership change is in progress",
                json!({ "joint_voters": state.configs.iter()
                    .map(|c| c.iter().map(|id| fmt_node_id(*id)).collect::<Vec<_>>())
                    .collect::<Vec<_>>() }),
            ));
        }
        let mut steps = Vec::new();
        if !is_self && !tombstoned {
            steps.push(Tombstone);
        }
        steps.push(ChangeMembership);
        tail(&mut steps);
        return Ok(RemovePlan {
            kind: RemoveKind::Resume,
            change: ChangeKind::CompleteJoint,
            steps,
        });
    }
    if !state.nodes.contains(&target) {
        return if tombstoned {
            Ok(RemovePlan {
                kind: RemoveKind::AlreadyRemoved,
                change: ChangeKind::None,
                steps: vec![DeleteRecord, DeleteMarker],
            })
        } else if marker_id == Some(target) {
            Ok(RemovePlan {
                kind: RemoveKind::Finish,
                change: ChangeKind::None,
                steps: vec![Tombstone, DeleteRecord, DeleteMarker],
            })
        } else {
            Err(Refusal::not_found(
                "not_a_member",
                format!("node {hex} is not a member of this cluster"),
                json!({ "node_id": hex }),
            ))
        };
    }
    if let Some(other) = marker_id.filter(|m| *m != target) {
        return Err(change_in_progress(
            format!(
                "the removal of node {} is in progress; repeat it or cancel it first",
                fmt_node_id(other)
            ),
            json!({ "change_node_id": fmt_node_id(other) }),
        ));
    }
    let change = if state.voters().contains(&target) {
        ChangeKind::RemoveVoter
    } else {
        ChangeKind::RemoveLearner
    };
    let mut steps = Vec::new();
    let kind = if tombstoned {
        steps.push(ChangeMembership);
        RemoveKind::Resume
    } else {
        if marker_id.is_some() {
            steps.extend([Drain, Recheck]);
        } else {
            steps.extend([Gates, CreateMarker, Drain, Recheck]);
        }
        if !is_self {
            steps.push(Tombstone);
        }
        steps.push(ChangeMembership);
        if marker_id.is_some() {
            RemoveKind::Resume
        } else {
            RemoveKind::Fresh
        }
    };
    tail(&mut steps);
    Ok(RemovePlan {
        kind,
        change,
        steps,
    })
}
/// The node a remove takes out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveTarget {
    pub id: NodeId,
    pub name: String,
    /// The node votes.
    pub is_voter: bool,
}
/// The gates of a fresh remove, and again after the wait for the drain. The
/// first that fails is returned: `change_in_progress`, `voter_offline`,
/// `voter_not_caught_up`, `no_primary`, `cluster_paused`,
/// `recovery_grant_active`, `switchover_pending`, `sync_not_settled`,
/// `target_holds_leader_lock`, `target_is_sync_leader`, `cascade_source`,
/// `sync_would_degrade`, `would_leave_no_voters`.
///
/// The other voters must be online and caught up, except when the target is
/// a learner: a learner is not part of any quorum, so taking it out cannot
/// cost the cluster its majority. A voter that is offline itself may be
/// removed when every other voter is online and caught up and at least two
/// voters remain: a voter that cannot be reached is exactly why an operator
/// removes it, and one remaining voter is a cluster that no longer survives
/// the loss of any node.
///
/// These are health gates, not safety arguments (see the module comment).
pub fn check_remove_preconditions(
    cluster: &Cluster,
    metrics: &MetricsSummary,
    target: &RemoveTarget,
) -> Result<(), Refusal> {
    check_health(
        cluster,
        metrics,
        &HealthScope {
            // The marker is the remove's own; `plan_remove` judged it.
            marker_blocks: false,
            check_voters: target.is_voter,
            skip: Some(target.id),
        },
    )?;
    let record = record_of(cluster, target.id);
    let holder = cluster.leader_name();
    let named = |n: &str| {
        target.name.eq_ignore_ascii_case(n)
            || record.is_some_and(|r| r.name.eq_ignore_ascii_case(n))
    };
    if holder.is_some_and(named) {
        return Err(Refusal::refused(
            "target_holds_leader_lock",
            format!(
                "{} holds the leader lock; switch over to another node first",
                target.name
            ),
            json!({ "leader": holder }),
        ));
    }
    if let Some(sync) = cluster.sync_state.as_ref().filter(|s| !s.is_empty())
        && named(&sync.leader)
    {
        return Err(Refusal::refused(
            "target_is_sync_leader",
            format!(
                "{} is named as the synchronous-replication leader; switch over to another node first",
                target.name
            ),
            json!({ "sync_leader": sync.leader }),
        ));
    }
    let followers: Vec<&str> = cluster
        .members
        .iter()
        .filter(|m| !named(&m.name))
        .filter(|m| {
            m.tags
                .get("replicatefrom")
                .and_then(Value::as_str)
                .is_some_and(named)
        })
        .map(|m| m.name.as_str())
        .collect();
    if !followers.is_empty() {
        return Err(Refusal::refused(
            "cascade_source",
            format!(
                "{} replicates from {}; change their replicatefrom tag first",
                followers.join(", "),
                target.name
            ),
            json!({ "followers": followers }),
        ));
    }
    let cfg = cluster.config.as_ref().and_then(|c| {
        serde_json::from_value::<GlobalConfig>(Value::Object(
            c.data.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        ))
        .ok()
    });
    let mode = cfg
        .as_ref()
        .map(GlobalConfig::sync_mode)
        .unwrap_or_default();
    if matches!(mode, SynchronousMode::Sync | SynchronousMode::Quorum) {
        let wanted = cfg
            .as_ref()
            .and_then(|c| c.synchronous_node_count)
            .unwrap_or(1) as usize;
        let eligible = cluster
            .members
            .iter()
            .filter(|m| !named(&m.name))
            .filter(|m| m.state == MemberState::Running && m.role == MemberRole::Replica)
            .filter(|m| Some(m.name.as_str()) != holder)
            .filter(|m| {
                !m.tags
                    .get("nosync")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            })
            .count();
        if eligible < wanted {
            return Err(Refusal::refused(
                "sync_would_degrade",
                format!(
                    "without {} only {eligible} node(s) could be synchronous standbys; {wanted} are configured",
                    target.name
                ),
                json!({ "eligible": eligible, "synchronous_node_count": wanted }),
            ));
        }
    }
    if target.is_voter {
        let others = metrics
            .voters
            .iter()
            .filter(|(id, _)| *id != target.id)
            .count();
        let required = if record.is_none() { 2 } else { 1 };
        if others < required {
            return Err(Refusal::refused(
                "would_leave_no_voters",
                format!(
                    "{others} voting member(s) would remain; at least {required} are needed{}",
                    if record.is_none() {
                        " while the node is offline"
                    } else {
                        ""
                    }
                ),
                json!({ "remaining": others, "required": required }),
            ));
        }
    }
    Ok(())
}
/// What `member cancel` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelPlan {
    /// Change the voters back to `old`: the joint step of a promote.
    RollBackJoint {
        old: BTreeSet<NodeId>,
        /// The node whose promote is rolled back.
        target: NodeId,
    },
    /// Delete the marker of a removal that has not reached the removed-node
    /// record. `raw` is the stored text for a compare-and-delete; `marker` is
    /// `None` when it could not be read.
    ClearMarker { raw: String, marker: Option<Marker> },
}
/// Decide what a cancel does, in this order: a removal past its point of no
/// return (`change_past_point_of_no_return`: its id is in the removed-node
/// record, or out of the membership, or the membership is the joint step of a
/// remove); a marker that is still before that point (`ClearMarker`); no joint
/// configuration (`no_change`); not committed yet or not the joint step of a
/// promote (`change_in_progress`).
pub fn plan_cancel(
    state: &MembershipState,
    marker: &MarkerRead,
    is_tombstoned: &dyn Fn(NodeId) -> bool,
) -> Result<CancelPlan, Refusal> {
    let past_point = |id: NodeId| Refusal {
        code: MemberOpCode::ChangePastPointOfNoReturn,
        reason: "removed_node_involved",
        message: format!(
            "node {} is being removed from this cluster; the removal can only be completed: \
             run `member remove` for it again",
            fmt_node_id(id)
        ),
        details: json!({ "node_id": fmt_node_id(id) }),
    };
    if let Some(id) = state.remove_target() {
        return Err(past_point(id));
    }
    match marker {
        MarkerRead::Present { marker: m, raw } => {
            // A marker is always written with a valid id.
            let id = m.target().unwrap_or(0);
            if is_tombstoned(id) || !state.nodes.contains(&id) {
                return Err(past_point(id));
            }
            if !state.is_joint() {
                if !state.committed {
                    return Err(change_in_progress(
                        "a membership change is still in progress",
                        json!({}),
                    ));
                }
                return Ok(CancelPlan::ClearMarker {
                    raw: raw.clone(),
                    marker: Some(m.clone()),
                });
            }
        }
        MarkerRead::Unreadable { raw } => {
            if !state.is_joint() {
                return Ok(CancelPlan::ClearMarker {
                    raw: raw.clone(),
                    marker: None,
                });
            }
        }
        MarkerRead::Absent => {}
    }
    if !state.is_joint() {
        return Err(Refusal::not_found(
            "no_change",
            "there is no membership change to cancel",
            json!({}),
        ));
    }
    if let Some(id) = state.voters().into_iter().find(|id| is_tombstoned(*id)) {
        return Err(past_point(id));
    }
    if !state.committed {
        return Err(change_in_progress(
            "a membership change is still in progress",
            json!({}),
        ));
    }
    match state.promote_target() {
        Some(target) => Ok(CancelPlan::RollBackJoint {
            old: state.configs[0].clone(),
            target,
        }),
        None => Err(change_in_progress(
            "the joint configuration is not the step of a promote; only a promote can be cancelled",
            json!({}),
        )),
    }
}
#[cfg(test)]
mod remove_flow_tests;
#[cfg(test)]
mod tests;
