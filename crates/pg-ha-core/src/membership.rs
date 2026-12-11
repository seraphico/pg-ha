//! Types of the online membership operations: the `member add` request and
//! its validation, the reply and error shapes, and the membership view that
//! `GET /cluster` shows.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Longest accepted member name.
const NAME_MAX: usize = 63;
/// Longest accepted address.
const ADDR_MAX: usize = 255;

/// Body of `POST /member`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddMemberRequest {
    /// Name of the joining node (its `name` setting).
    pub name: String,
    /// Raft address of the joining node, `host:port`.
    pub addr: String,
    /// The node id the joining node logs at start: 16 hex digits.
    pub node_id: String,
}

impl AddMemberRequest {
    /// Check the three fields. The error is `invalid_request` and names the
    /// field in `details.field`.
    pub fn validate(&self) -> Result<(), MemberOpError> {
        if !valid_name(&self.name) {
            return Err(invalid(
                "name",
                "name must start with a letter or digit and contain only letters, digits, '.', '_' and '-' (at most 63 characters)",
            ));
        }
        if let Err(why) = check_addr(&self.addr) {
            return Err(invalid("addr", why));
        }
        if self.node_id_value().is_none() {
            return Err(invalid(
                "node_id",
                "node_id must be 16 hexadecimal digits and not zero",
            ));
        }
        Ok(())
    }

    /// The node id as a number; `None` unless it is 16 hex digits and not 0.
    pub fn node_id_value(&self) -> Option<u64> {
        parse_node_id_hex(&self.node_id)
    }
}

fn invalid(field: &str, message: &str) -> MemberOpError {
    MemberOpError::new(
        MemberOpCode::InvalidRequest,
        message,
        json!({ "field": field }),
    )
}

fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let Some(first) = bytes.first() else {
        return false;
    };
    bytes.len() <= NAME_MAX
        && first.is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn check_addr(addr: &str) -> Result<(), &'static str> {
    const SHAPE: &str = "addr must be host:port with a port from 1 to 65535";
    if addr.len() > ADDR_MAX {
        return Err("addr is longer than 255 characters");
    }
    if addr.contains("://") {
        return Err("addr must not contain a scheme");
    }
    if addr.chars().any(char::is_whitespace) {
        return Err("addr must not contain whitespace");
    }
    let (host, port) = addr.rsplit_once(':').ok_or(SHAPE)?;
    if host.is_empty() {
        return Err(SHAPE);
    }
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(SHAPE);
    }
    match port.parse::<u32>() {
        Ok(p) if (1..=65535).contains(&p) => Ok(()),
        _ => Err(SHAPE),
    }
}

/// A node id as written in URLs and logs: 16 hex digits, not zero.
pub fn parse_node_id_hex(text: &str) -> Option<u64> {
    if text.len() != 16 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(text, 16).ok().filter(|id| *id != 0)
}
/// The address in the form used to compare two addresses: the host is
/// case-insensitive, the port is not changed. No name resolution happens, so
/// an IP address and a name for the same machine stay different.
pub fn normalize_addr(addr: &str) -> String {
    match addr.rsplit_once(':') {
        Some((host, port)) => format!("{}:{port}", host.to_ascii_lowercase()),
        None => addr.to_ascii_lowercase(),
    }
}

/// Reason class of a refused membership operation. The string form is the
/// `code` of the REST error object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberOpCode {
    InvalidRequest,
    /// A health or limit condition refuses the change; `details.reason` says which.
    MemberChangeRefused,
    /// The id, address or name collides with a member; `details.reason` says which.
    MemberConflict,
    /// The joining node answered, but not as the request said.
    JoinerMismatch,
    /// The joining node did not answer, or not in a way this build understands.
    JoinerUnreachable,
    /// No Raft leader appeared in time.
    NoRaftLeader,
    /// The Raft leader could not be reached or did not finish in time.
    RaftUnavailable,
    /// The node asked is not the Raft leader. Internal: the forwarding node
    /// retries on it and never shows it.
    NotRaftLeader,
    /// This DCS has no membership operations.
    DcsUnavailable,
    /// The node asked for is not in the Raft membership.
    MemberNotFound,
    /// The membership is in a joint configuration after an interrupted
    /// change; repeating the operation completes it.
    MembershipJoint,
    /// The change cannot be undone any more.
    ChangePastPointOfNoReturn,
    /// This node was removed from the cluster: a forwarded operation is
    /// refused by the removed-node record. Ask another node.
    NodeRemoved,
}

impl MemberOpCode {
    pub const ALL: [MemberOpCode; 13] = [
        Self::InvalidRequest,
        Self::MemberChangeRefused,
        Self::MemberConflict,
        Self::JoinerMismatch,
        Self::JoinerUnreachable,
        Self::NoRaftLeader,
        Self::RaftUnavailable,
        Self::NotRaftLeader,
        Self::DcsUnavailable,
        Self::MemberNotFound,
        Self::MembershipJoint,
        Self::ChangePastPointOfNoReturn,
        Self::NodeRemoved,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::MemberChangeRefused => "member_change_refused",
            Self::MemberConflict => "member_conflict",
            Self::JoinerMismatch => "joiner_mismatch",
            Self::JoinerUnreachable => "joiner_unreachable",
            Self::NoRaftLeader => "no_raft_leader",
            Self::RaftUnavailable => "raft_unavailable",
            Self::NotRaftLeader => "not_raft_leader",
            Self::DcsUnavailable => "dcs_unavailable",
            Self::MemberNotFound => "member_not_found",
            Self::MembershipJoint => "membership_joint",
            Self::ChangePastPointOfNoReturn => "change_past_point_of_no_return",
            Self::NodeRemoved => "node_removed",
        }
    }

    /// HTTP status of the error object.
    pub fn http_status(&self) -> u16 {
        match self {
            Self::InvalidRequest => 400,
            Self::MemberChangeRefused
            | Self::MemberConflict
            | Self::JoinerMismatch
            | Self::ChangePastPointOfNoReturn
            | Self::NodeRemoved => 409,
            Self::MemberNotFound => 404,
            Self::JoinerUnreachable => 502,
            Self::NoRaftLeader
            | Self::RaftUnavailable
            | Self::NotRaftLeader
            | Self::DcsUnavailable
            | Self::MembershipJoint => 503,
        }
    }
}

/// A refused or failed membership operation: the REST error object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberOpError {
    pub code: MemberOpCode,
    pub message: String,
    /// Always present; `null` when there is nothing to add.
    #[serde(default)]
    pub details: Value,
}

impl MemberOpError {
    pub fn new(code: MemberOpCode, message: impl Into<String>, details: Value) -> Self {
        Self {
            code,
            message: message.into(),
            details,
        }
    }

    /// An error of `code` whose `details` is `{"reason": reason, ..extra}`.
    pub fn with_reason(
        code: MemberOpCode,
        reason: &str,
        message: impl Into<String>,
        extra: Value,
    ) -> Self {
        let mut details = json!({ "reason": reason });
        if let (Some(obj), Some(more)) = (details.as_object_mut(), extra.as_object()) {
            for (k, v) in more {
                obj.insert(k.clone(), v.clone());
            }
        }
        Self::new(code, message, details)
    }

    pub fn http_status(&self) -> u16 {
        self.code.http_status()
    }

    /// `details.reason`, when there is one.
    pub fn reason(&self) -> Option<&str> {
        self.details.get("reason").and_then(Value::as_str)
    }
}

impl std::fmt::Display for MemberOpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.message)
    }
}

impl std::error::Error for MemberOpError {}

/// `code` of a first-time add.
pub const OUTCOME_ADDED: &str = "member_added";
/// `code` of a repeated add of a node that is already a member.
pub const OUTCOME_ALREADY_MEMBER: &str = "already_member";

/// `code` of a promote that made a learner a voting member.
pub const OUTCOME_PROMOTED: &str = "member_promoted";
/// `code` of a promote of a node that already votes.
pub const OUTCOME_ALREADY_VOTER: &str = "already_voter";
/// `code` of a cancelled joint configuration.
pub const OUTCOME_CHANGE_CANCELLED: &str = "change_cancelled";
/// `code` of a remove that took the node out of the cluster.
pub const OUTCOME_MEMBER_REMOVED: &str = "member_removed";
/// `code` of a remove of a node that is gone already.
pub const OUTCOME_ALREADY_REMOVED: &str = "already_removed";
/// `code` (HTTP 202) of a remove that waits for the synchronous-replication
/// state to stop counting the node; repeat the command.
pub const OUTCOME_DRAINING: &str = "drain_in_progress";
/// `code` (HTTP 202) of a remove of the Raft leader itself: the node is out
/// of the membership, and the new leader still has to write the
/// removed-node record and clean up. Repeat the command against another
/// node until it answers `already_removed`.
pub const OUTCOME_FINISHING: &str = "removal_finishing";
/// Notice: the removed node was the Raft leader, so the last bookkeeping
/// steps are finished by the new leader.
pub const NOTICE_REMOVAL_FINISHING: &str = "removal_finishing";
/// Notice: the voting members are an even number.
pub const NOTICE_EVEN_VOTER_COUNT: &str = "even_voter_count";
/// Success body of a membership operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberOpOk {
    /// What happened: [`OUTCOME_ADDED`], [`OUTCOME_ALREADY_MEMBER`],
    /// [`OUTCOME_PROMOTED`], [`OUTCOME_ALREADY_VOTER`],
    /// [`OUTCOME_CHANGE_CANCELLED`], [`OUTCOME_MEMBER_REMOVED`],
    /// [`OUTCOME_ALREADY_REMOVED`], [`OUTCOME_DRAINING`] or
    /// [`OUTCOME_FINISHING`].
    pub code: String,
    pub message: String,
    pub node_id: Option<String>,
    pub name: Option<String>,
    pub addr: Option<String>,
    /// `learner` or `voter`.
    pub role: Option<String>,
    /// The change in progress, when the operation leaves one.
    pub change: Option<Value>,
    pub notices: Vec<String>,
}

/// The Raft membership as `GET /cluster` shows it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MembershipView {
    pub raft_leader: Option<String>,
    pub voters: Vec<String>,
    pub learners: Vec<String>,
    /// The membership is in a joint configuration.
    pub joint: bool,
    pub nodes: Vec<MembershipNode>,
    /// The change in progress: a joint configuration, or none.
    pub change: Option<Value>,
    pub notices: Vec<String>,
}

/// One node of the Raft membership.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MembershipNode {
    pub node_id: String,
    pub addr: String,
    /// The name in the node's member record; `None` while it has none.
    pub name: Option<String>,
    /// `voter` or `learner`.
    pub role: String,
    /// Known only on the Raft leader.
    pub caught_up: Option<bool>,
    /// Known only on the Raft leader.
    pub lag_entries: Option<u64>,
}

#[cfg(test)]
mod tests;
