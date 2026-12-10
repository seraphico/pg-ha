//! First bootstrap of a new cluster.
//!
//! Every pristine node asks all configured partners for `GET /raft/identify`.
//! Only when all N nodes answered, report the same address list, no cluster
//! id and no Raft state does the node with the smallest id generate the
//! cluster id and call `initialize` once, with all N ids and addresses. The
//! other nodes wait and adopt the cluster id from the first Raft RPC of the
//! leader. [`decide`] is the pure part of that rule.

use pg_ha_core::membership::{AddMemberRequest, MemberOpCode, MemberOpError};
use serde::{Deserialize, Serialize};

use crate::store::NodeId;

/// `format_version` of the identify answer.
pub const IDENTIFY_FORMAT_VERSION: u32 = 1;

/// Body of `GET /raft/identify`. Ids are hex strings (16 digits for a node id,
/// 32 for a cluster id), because JSON numbers above 2^53 lose precision in
/// many readers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentifyResponse {
    pub format_version: u32,
    pub node_id: String,
    /// The node's name in the cluster. Empty in the answer of a node that
    /// predates this field.
    #[serde(default)]
    pub name: String,
    pub cluster_id: Option<String>,
    /// The node holds no Raft state (no vote, log, snapshot).
    pub pristine: bool,
    /// The node's configured Raft addresses, itself included, sorted.
    pub addrs: Vec<String>,
    /// Node ids in the node's Raft membership; `None` while it has none.
    pub member_ids: Option<Vec<String>>,
}

/// A peer's answer with the ids parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerView {
    pub addr: String,
    pub node_id: NodeId,
    pub cluster_id: Option<u128>,
    pub pristine: bool,
    pub addrs: Vec<String>,
    pub member_ids: Option<Vec<NodeId>>,
}

/// What this node knows about itself.
#[derive(Debug, Clone)]
pub struct LocalView {
    pub node_id: NodeId,
    pub cluster_id: Option<u128>,
    pub self_addr: String,
    /// Configured addresses, itself included, sorted.
    pub addrs: Vec<String>,
}

/// Outcome of one round of the bootstrap rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Nothing to do yet; the text says why.
    Wait(String),
    /// A cluster exists and does not list this node: keep polling until a
    /// member adds it (the leader's first RPC ends the wait). Not an error.
    WaitForAdd(String),
    /// Stop: the configuration or the data directory is wrong.
    Refuse(String),
    /// This node must record the cluster id and call `initialize` with these
    /// `(node_id, address)` members.
    Initialize(Vec<(NodeId, String)>),
}

/// Hex form of a node id, as in REST and logs.
pub fn fmt_node_id(id: NodeId) -> String {
    format!("{id:016x}")
}

/// Hex form of a cluster id.
pub fn fmt_cluster_id(id: u128) -> String {
    format!("{id:032x}")
}

fn parse_hex<T>(s: &str, digits: usize, parse: fn(&str) -> Option<T>) -> Option<T> {
    if s.len() == digits && s.bytes().all(|b| b.is_ascii_hexdigit()) {
        parse(s)
    } else {
        None
    }
}

/// Parse a 16-digit node id.
pub fn parse_node_id(s: &str) -> Option<NodeId> {
    parse_hex(s, 16, |s| u64::from_str_radix(s, 16).ok())
}

/// Parse a 32-digit cluster id.
pub fn parse_cluster_id(s: &str) -> Option<u128> {
    parse_hex(s, 32, |s| u128::from_str_radix(s, 16).ok())
}

impl IdentifyResponse {
    /// Validate and parse the answer of the peer at `addr`.
    pub fn parse(&self, addr: &str) -> Result<PeerView, String> {
        let bad = |what: &str| format!("invalid identify answer from {addr}: {what}");
        let node_id = parse_node_id(&self.node_id).ok_or_else(|| bad("node_id"))?;
        if node_id == 0 {
            return Err(bad("node_id is 0"));
        }
        let cluster_id = match &self.cluster_id {
            Some(c) => Some(parse_cluster_id(c).ok_or_else(|| bad("cluster_id"))?),
            None => None,
        };
        let member_ids = match &self.member_ids {
            Some(ids) => Some(
                ids.iter()
                    .map(|i| parse_node_id(i).ok_or_else(|| bad("member_ids")))
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            None => None,
        };
        Ok(PeerView {
            addr: addr.to_string(),
            node_id,
            cluster_id,
            pristine: self.pristine,
            addrs: self.addrs.clone(),
            member_ids,
        })
    }
}

/// Apply the bootstrap rule to the answers of one polling round.
///
/// `answers` holds one entry per configured partner: the address asked and
/// the answer, `None` when it did not answer (or answered with something this
/// build does not understand).
pub fn decide(local: &LocalView, answers: &[(String, Option<IdentifyResponse>)]) -> Decision {
    let mut peers = Vec::new();
    let mut unanswered = Vec::new();
    for (addr, answer) in answers {
        match answer {
            None => unanswered.push(addr.as_str()),
            Some(a) if a.format_version != IDENTIFY_FORMAT_VERSION => {
                unanswered.push(addr.as_str());
            }
            Some(a) => match a.parse(addr) {
                Ok(p) => peers.push(p),
                Err(e) => return Decision::Refuse(e),
            },
        }
    }

    // 1. Node ids must be unique (a copied data directory repeats one).
    for (i, p) in peers.iter().enumerate() {
        if p.node_id == local.node_id {
            return Decision::Refuse(format!(
                "node_id collision with {}: both use {}. A data directory was probably copied",
                p.addr,
                fmt_node_id(p.node_id)
            ));
        }
        if let Some(q) = peers[..i].iter().find(|q| q.node_id == p.node_id) {
            return Decision::Refuse(format!(
                "node_id collision between {} and {}: both use {}. A data directory was probably copied",
                q.addr,
                p.addr,
                fmt_node_id(p.node_id)
            ));
        }
    }
    // 2. A cluster that already exists must be one this node can wait for.
    let mut existing: Option<(u128, &PeerView)> = None;
    for p in &peers {
        let Some(c) = p.cluster_id else { continue };
        if let Some(mine) = local.cluster_id
            && mine != c
        {
            return Decision::Refuse(format!(
                "this data directory belongs to cluster {} but {} reports cluster {}",
                fmt_cluster_id(mine),
                p.addr,
                fmt_cluster_id(c)
            ));
        }
        match existing {
            Some((e, q)) if e != c => {
                return Decision::Refuse(format!(
                    "{} reports cluster {} but {} reports cluster {}",
                    q.addr,
                    fmt_cluster_id(e),
                    p.addr,
                    fmt_cluster_id(c)
                ));
            }
            Some(_) => {}
            None => existing = Some((c, p)),
        }
    }
    if let Some((c, _)) = existing {
        // A listed node waits for the leader's RPCs, which carry the cluster
        // id. An unlisted one waits to be added by an operator. Neither checks
        // the address lists: a joiner's list differs from the cluster's.
        let not_listed = peers.iter().any(|p| {
            p.cluster_id == Some(c)
                && p.member_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&local.node_id))
        });
        if not_listed {
            return Decision::WaitForAdd(format!(
                "cluster {} exists and node {} is not a member; waiting to be added",
                fmt_cluster_id(c),
                fmt_node_id(local.node_id)
            ));
        }
        return Decision::Wait(format!(
            "cluster {} exists; waiting for its leader to contact this node",
            fmt_cluster_id(c)
        ));
    }
    // 3. No cluster exists yet: all nodes must be configured with the same
    // address list.
    for p in &peers {
        if p.addrs != local.addrs {
            return Decision::Refuse(format!(
                "raft address lists differ: this node lists {:?}, {} lists {:?}",
                local.addrs, p.addr, p.addrs
            ));
        }
    }
    // 4. Bootstrap only with every node present, pristine and cluster-less.
    if !unanswered.is_empty() {
        return Decision::Wait(format!(
            "no identify answer yet from {}",
            unanswered.join(", ")
        ));
    }
    if let Some(p) = peers.iter().find(|p| !p.pristine) {
        return Decision::Wait(format!("{} already holds Raft state", p.addr));
    }
    let smallest = peers.iter().all(|p| local.node_id < p.node_id);
    if !smallest {
        return Decision::Wait("another node has the smallest id and bootstraps".to_string());
    }
    let mut members: Vec<(NodeId, String)> = peers
        .iter()
        .map(|p| (p.node_id, p.addr.clone()))
        .chain(std::iter::once((local.node_id, local.self_addr.clone())))
        .collect();
    members.sort();
    Decision::Initialize(members)
}

/// Startup check of a node that has a cluster id: its own entry in the local
/// membership must carry the configured `self_addr`. A node whose address
/// changed, or whose data directory was copied to another machine, would
/// otherwise run under an address that the other members do not use for it.
/// A membership that does not list the node (none stored yet) passes.
pub fn check_own_address(
    node_id: NodeId,
    self_addr: &str,
    membership: &[(NodeId, String)],
) -> Result<(), String> {
    match membership.iter().find(|(id, _)| *id == node_id) {
        Some((_, addr)) if addr != self_addr => Err(format!(
            "membership lists node {} at {addr} but raft.self_addr is {self_addr}; \
             changing a node's address is not supported yet",
            fmt_node_id(node_id)
        )),
        _ => Ok(()),
    }
}

/// Startup check of a node that has a cluster id against the identify
/// answers of its partners: a partner in another cluster means this data
/// directory belongs elsewhere. Partners that did not answer, or answered
/// with a format this build does not know, are skipped: a restart must not
/// depend on the others being up.
pub fn check_cluster_id(
    local: u128,
    answers: &[(String, Option<IdentifyResponse>)],
) -> Result<(), String> {
    for (addr, answer) in answers {
        let Some(a) = answer else { continue };
        if a.format_version != IDENTIFY_FORMAT_VERSION {
            continue;
        }
        let peer = a.parse(addr)?;
        if let Some(remote) = peer.cluster_id
            && remote != local
        {
            return Err(format!(
                "this data directory belongs to cluster {} but {addr} reports cluster {}; \
                 refusing to start. Point raft.data_dir at the right directory or rebuild this node",
                fmt_cluster_id(local),
                fmt_cluster_id(remote)
            ));
        }
    }
    Ok(())
}

/// What [`check_joiner`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinerVerdict {
    /// A pristine node that waits to be added.
    Fresh,
    /// The node already is a learner of this cluster: the add repeats.
    AlreadyLearner,
}

/// Judge the identify answer of the node an add is meant for.
///
/// An answer this build cannot read is `joiner_unreachable`. Otherwise the
/// first difference wins: `node_id` (not the id in the request), `name`,
/// `other_cluster` (a cluster id that is not `local_cluster_id`). A node that
/// reports this cluster's id while `is_learner` is a repeat of an add. Last,
/// `not_pristine`: a copied data directory or a half-finished earlier join.
/// All of these but the first are `joiner_mismatch` with the reason in
/// `details.reason`.
pub fn check_joiner(
    answer: &IdentifyResponse,
    req: &AddMemberRequest,
    local_cluster_id: Option<u128>,
    is_learner: bool,
) -> Result<JoinerVerdict, MemberOpError> {
    let unreadable = |why: String| {
        MemberOpError::new(
            MemberOpCode::JoinerUnreachable,
            format!(
                "the node at {} gave an answer this version cannot use: {why}",
                req.addr
            ),
            serde_json::json!({ "addr": req.addr }),
        )
    };
    if answer.format_version != IDENTIFY_FORMAT_VERSION {
        return Err(unreadable(format!(
            "identify format version {}",
            answer.format_version
        )));
    }
    let peer = answer.parse(&req.addr).map_err(unreadable)?;
    let mismatch = |reason: &str, message: String, extra: serde_json::Value| {
        MemberOpError::with_reason(MemberOpCode::JoinerMismatch, reason, message, extra)
    };
    if req.node_id_value() != Some(peer.node_id) {
        return Err(mismatch(
            "node_id",
            format!(
                "the node at {} has node id {}, not {}",
                req.addr,
                fmt_node_id(peer.node_id),
                req.node_id
            ),
            serde_json::json!({ "expected": req.node_id, "actual": fmt_node_id(peer.node_id) }),
        ));
    }
    if answer.name != req.name {
        return Err(mismatch(
            "name",
            format!(
                "the node at {} is named {:?}, not {:?}",
                req.addr, answer.name, req.name
            ),
            serde_json::json!({ "expected": req.name, "actual": answer.name }),
        ));
    }
    if let (Some(theirs), Some(ours)) = (peer.cluster_id, local_cluster_id) {
        if theirs != ours {
            return Err(mismatch(
                "other_cluster",
                format!(
                    "the node at {} belongs to cluster {}, not {}",
                    req.addr,
                    fmt_cluster_id(theirs),
                    fmt_cluster_id(ours)
                ),
                serde_json::json!({
                    "expected": fmt_cluster_id(ours),
                    "actual": fmt_cluster_id(theirs),
                }),
            ));
        }
        if is_learner {
            return Ok(JoinerVerdict::AlreadyLearner);
        }
    }
    if !peer.pristine {
        return Err(mismatch(
            "not_pristine",
            format!(
                "the node at {} already holds Raft state; a node must start with an empty Raft data directory to be added",
                req.addr
            ),
            serde_json::json!({ "addr": req.addr }),
        ));
    }
    Ok(JoinerVerdict::Fresh)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ADDRS: [&str; 3] = ["a:1", "b:1", "c:1"];

    fn addrs() -> Vec<String> {
        ADDRS.iter().map(|s| s.to_string()).collect()
    }

    fn local(id: NodeId) -> LocalView {
        LocalView {
            node_id: id,
            cluster_id: None,
            self_addr: "a:1".into(),
            addrs: addrs(),
        }
    }

    fn answer(id: NodeId) -> IdentifyResponse {
        IdentifyResponse {
            format_version: IDENTIFY_FORMAT_VERSION,
            node_id: fmt_node_id(id),
            name: String::new(),
            cluster_id: None,
            pristine: true,
            addrs: addrs(),
            member_ids: None,
        }
    }

    fn round(ids: [NodeId; 2]) -> Vec<(String, Option<IdentifyResponse>)> {
        vec![
            ("b:1".into(), Some(answer(ids[0]))),
            ("c:1".into(), Some(answer(ids[1]))),
        ]
    }

    #[test]
    fn smallest_id_initializes_with_all_members() {
        let big = u64::MAX - 5;
        let d = decide(&local(7), &round([big, big - 1]));
        assert_eq!(
            d,
            Decision::Initialize(vec![
                (7, "a:1".into()),
                (big - 1, "c:1".into()),
                (big, "b:1".into())
            ])
        );
    }

    #[test]
    fn a_node_that_is_not_the_smallest_waits() {
        let d = decide(&local(100), &round([7, 200]));
        assert!(
            matches!(d, Decision::Wait(ref m) if m.contains("smallest")),
            "{d:?}"
        );
    }

    #[test]
    fn missing_peer_blocks_bootstrap() {
        let mut r = round([10, 11]);
        r[1].1 = None;
        let d = decide(&local(1), &r);
        assert!(
            matches!(d, Decision::Wait(ref m) if m.contains("c:1")),
            "{d:?}"
        );
    }

    #[test]
    fn unknown_identify_version_counts_as_missing() {
        let mut r = round([10, 11]);
        r[0].1.as_mut().unwrap().format_version = 99;
        assert!(matches!(decide(&local(1), &r), Decision::Wait(_)));
    }

    #[test]
    fn peer_with_raft_state_blocks_bootstrap() {
        let mut r = round([10, 11]);
        r[0].1.as_mut().unwrap().pristine = false;
        assert!(matches!(decide(&local(1), &r), Decision::Wait(_)));
    }

    #[test]
    fn different_address_lists_are_refused() {
        let mut r = round([10, 11]);
        r[1].1.as_mut().unwrap().addrs = vec!["a:1".into(), "b:1".into(), "d:1".into()];
        let d = decide(&local(1), &r);
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("address lists differ")),
            "{d:?}"
        );
    }

    /// Answers of an existing cluster of three that does not list a joiner,
    /// whose own address list (itself and the three) differs from theirs.
    fn existing_cluster_round() -> Vec<(String, Option<IdentifyResponse>)> {
        let mut r = round([10, 11]);
        for (_, a) in &mut r {
            let a = a.as_mut().unwrap();
            a.cluster_id = Some(fmt_cluster_id(9));
            a.pristine = false;
            a.member_ids = Some(vec![fmt_node_id(5), fmt_node_id(10), fmt_node_id(11)]);
        }
        r
    }

    #[test]
    fn a_joiner_with_a_different_address_list_waits_to_be_added() {
        let mut l = local(1);
        l.addrs = vec!["a:1".into(), "b:1".into(), "c:1".into(), "d:1".into()];
        let d = decide(&l, &existing_cluster_round());
        assert!(
            matches!(d, Decision::WaitForAdd(ref m) if m.contains("is not a member")),
            "{d:?}"
        );
        // A listed node with a different list waits for the leader too.
        let mut r = existing_cluster_round();
        for (_, a) in &mut r {
            a.as_mut().unwrap().member_ids =
                Some(vec![fmt_node_id(1), fmt_node_id(10), fmt_node_id(11)]);
        }
        assert!(matches!(decide(&l, &r), Decision::Wait(_)));
    }

    #[test]
    fn an_existing_cluster_still_refuses_collisions_and_other_clusters() {
        let mut l = local(1);
        l.addrs = vec!["a:1".into(), "z:1".into()];
        // Same node id as a member.
        l.node_id = 10;
        let d = decide(&l, &existing_cluster_round());
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("collision with b:1")),
            "{d:?}"
        );
        // The node's own cluster id differs.
        let mut l = local(1);
        l.cluster_id = Some(3);
        let d = decide(&l, &existing_cluster_round());
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("belongs to cluster")),
            "{d:?}"
        );
        // Peers disagree on the cluster.
        let mut r = existing_cluster_round();
        r[1].1.as_mut().unwrap().cluster_id = Some(fmt_cluster_id(8));
        let d = decide(&local(1), &r);
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("reports cluster")),
            "{d:?}"
        );
    }

    #[test]
    fn equal_ids_are_refused() {
        let d = decide(&local(10), &round([10, 11]));
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("collision with b:1")),
            "{d:?}"
        );
        let d = decide(&local(1), &round([11, 11]));
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("collision between")),
            "{d:?}"
        );
    }

    #[test]
    fn conflicting_cluster_ids_are_refused() {
        let mut r = round([10, 11]);
        r[0].1.as_mut().unwrap().cluster_id = Some(fmt_cluster_id(1));
        r[1].1.as_mut().unwrap().cluster_id = Some(fmt_cluster_id(2));
        let d = decide(&local(1), &r);
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("reports cluster")),
            "{d:?}"
        );
        // The node's own cluster id against a peer's.
        let mut l = local(1);
        l.cluster_id = Some(3);
        let mut r = round([10, 11]);
        r[0].1.as_mut().unwrap().cluster_id = Some(fmt_cluster_id(1));
        let d = decide(&l, &r);
        assert!(
            matches!(d, Decision::Refuse(ref m) if m.contains("belongs to cluster")),
            "{d:?}"
        );
    }

    #[test]
    fn existing_cluster_listing_this_node_waits_and_unlisted_waits_for_add() {
        let mut r = round([10, 11]);
        let c = Some(fmt_cluster_id(9));
        for (_, a) in &mut r {
            a.as_mut().unwrap().cluster_id = c.clone();
            a.as_mut().unwrap().pristine = false;
            a.as_mut().unwrap().member_ids =
                Some(vec![fmt_node_id(1), fmt_node_id(10), fmt_node_id(11)]);
        }
        assert!(matches!(decide(&local(1), &r), Decision::Wait(_)));
        let d = decide(&local(2), &r);
        assert!(
            matches!(d, Decision::WaitForAdd(ref m) if m.contains("is not a member")),
            "{d:?}"
        );
        // No membership yet (the leader has not initialized): keep waiting.
        for (_, a) in &mut r {
            a.as_mut().unwrap().member_ids = None;
        }
        assert!(matches!(decide(&local(2), &r), Decision::Wait(_)));
    }

    #[test]
    fn own_cluster_id_from_an_interrupted_bootstrap_is_reused() {
        let mut l = local(1);
        l.cluster_id = Some(5);
        assert!(matches!(
            decide(&l, &round([10, 11])),
            Decision::Initialize(_)
        ));
    }

    #[test]
    fn own_address_must_match_the_membership() {
        let m = vec![(1, "a:1".to_string()), (2, "b:1".to_string())];
        assert!(check_own_address(1, "a:1", &m).is_ok());
        let e = check_own_address(1, "z:9", &m).unwrap_err();
        assert!(e.contains("lists node 0000000000000001 at a:1 but raft.self_addr is z:9"));
        // Nothing stored, or the node is not listed: nothing to compare.
        assert!(check_own_address(1, "z:9", &[]).is_ok());
        assert!(check_own_address(3, "z:9", &m).is_ok());
    }

    #[test]
    fn startup_cluster_id_check_skips_silent_peers_and_refuses_a_foreign_one() {
        let mut r = round([10, 11]);
        r[0].1.as_mut().unwrap().cluster_id = Some(fmt_cluster_id(7));
        r[1].1 = None;
        assert!(check_cluster_id(7, &r).is_ok());
        let e = check_cluster_id(8, &r).unwrap_err();
        assert!(
            e.contains("belongs to cluster") && e.contains("refusing to start"),
            "{e}"
        );
        // No peer answered: starts.
        assert!(check_cluster_id(8, &[("b:1".into(), None)]).is_ok());
        // A peer without a cluster id says nothing.
        assert!(check_cluster_id(8, &round([10, 11])).is_ok());
    }

    #[test]
    fn malformed_answers_are_refused() {
        let mut r = round([10, 11]);
        r[0].1.as_mut().unwrap().node_id = "xyz".into();
        assert!(matches!(decide(&local(1), &r), Decision::Refuse(_)));
        assert_eq!(parse_node_id("ffffffffffffffff"), Some(u64::MAX));
        assert_eq!(parse_node_id("fffffffffffffff"), None);
        assert_eq!(
            parse_cluster_id(&fmt_cluster_id(u128::MAX)),
            Some(u128::MAX)
        );
    }
}
