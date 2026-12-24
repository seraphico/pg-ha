//! Raft RPC server endpoints (axum router)
//!
//! These endpoints handle incoming Raft RPCs from other cluster nodes:
//! - POST /raft/vote — RequestVote RPC
//! - POST /raft/append — AppendEntries RPC
//! - POST /raft/snapshot — InstallSnapshot (full snapshot transfer)
//! - POST /raft/client-write — a write forwarded to the leader
//! - POST /raft/member-op — a membership operation forwarded to the leader
//! - GET /raft/identify — read-only identity exchange for the first bootstrap

use std::collections::HashMap;
use std::io::Cursor;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    extract::{ConnectInfo, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use openraft::BasicNode;
use tracing::{error, warn};

use crate::bootstrap::{
    IDENTIFY_FORMAT_VERSION, IdentifyResponse, fmt_cluster_id, fmt_node_id, parse_cluster_id,
    parse_node_id,
};
use crate::network::{CLUSTER_ID_HEADER, REMOVED_PREFIX, SENDER_ID_HEADER, TARGET_ID_HEADER};
use crate::raft_dcs::RaftDcs;
use crate::store::{AdoptError, MemStore, NodeId, Raft, TypeConfig};
use pg_ha_core::membership::{AddMemberRequest, MemberOpCode, MemberOpError};

/// Shortest time between two server-side ERROR lines about the same peer.
pub(crate) const REJECT_LOG_INTERVAL: Duration = Duration::from_secs(30);

/// Limits the ERROR line for rejected RPCs to one per peer per interval: a
/// rejected leader retries every 500 ms and would flood the log.
#[derive(Debug)]
pub(crate) struct RejectLog {
    interval: Duration,
    last: Mutex<HashMap<String, Instant>>,
    logged: AtomicU64,
    suppressed: AtomicU64,
}

impl RejectLog {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: Mutex::new(HashMap::new()),
            logged: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
        }
    }

    /// True when a rejection from `peer` at `now` may be logged. The caller
    /// logs it; a rejection inside the interval is only counted.
    pub(crate) fn should_log(&self, peer: &str, now: Instant) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if last.len() > 1024 {
            last.retain(|_, t| now.saturating_duration_since(*t) < self.interval);
        }
        let allowed = last
            .get(peer)
            .is_none_or(|t| now.saturating_duration_since(*t) >= self.interval);
        if allowed {
            last.insert(peer.to_string(), now);
            self.logged.fetch_add(1, Ordering::Relaxed);
        } else {
            self.suppressed.fetch_add(1, Ordering::Relaxed);
        }
        allowed
    }

    /// ERROR lines allowed so far.
    #[cfg(test)]
    pub(crate) fn logged(&self) -> u64 {
        self.logged.load(Ordering::Relaxed)
    }

    /// Rejections left out of the log so far.
    #[cfg(test)]
    pub(crate) fn suppressed(&self) -> u64 {
        self.suppressed.load(Ordering::Relaxed)
    }
}

/// Shared state for the Raft RPC server
#[derive(Clone)]
pub struct RaftState {
    raft: Arc<Raft>,
    store: Arc<MemStore>,
    /// Configured Raft addresses (own included), sorted; reported by identify.
    addrs: Arc<Vec<String>>,
    rejects: Arc<RejectLog>,
    /// The node's DCS, for the membership operations; `None` in a router
    /// that serves Raft RPCs only.
    dcs: Option<Arc<RaftDcs>>,
}

/// Build the axum router for Raft RPC endpoints.
///
/// `store` is the node's store (identity and adoption of the cluster id) and
/// `addrs` its configured Raft addresses, itself included, sorted. Serve it
/// with `into_make_service_with_connect_info::<SocketAddr>()` so rejections
/// are rate-limited per peer address; without connection info they share one
/// bucket.
pub fn raft_router(raft: Arc<Raft>, store: Arc<MemStore>, addrs: Vec<String>) -> Router {
    raft_router_with(
        raft,
        store,
        addrs,
        Arc::new(RejectLog::new(REJECT_LOG_INTERVAL)),
    )
}

pub(crate) fn raft_router_with(
    raft: Arc<Raft>,
    store: Arc<MemStore>,
    addrs: Vec<String>,
    rejects: Arc<RejectLog>,
) -> Router {
    build_router(raft, store, addrs, rejects, None)
}

/// The router of [`raft_router`] plus `POST /raft/member-op`, which runs a
/// membership operation on this node as Raft leader. A node that is not the
/// leader answers `not_raft_leader`.
///
/// The route sits behind the same identity check as the Raft RPCs (target
/// node id, cluster id, removed-sender check) and has no other
/// authentication: the caller is a cluster member that holds a certificate
/// the Raft port accepts, the trust `/raft/client-write` already relies on.
/// The REST API checks the operator's credentials before it forwards.
pub fn raft_router_with_member_ops(dcs: Arc<RaftDcs>, addrs: Vec<String>) -> Router {
    build_router(
        dcs.raft().clone(),
        dcs.store().clone(),
        addrs,
        Arc::new(RejectLog::new(REJECT_LOG_INTERVAL)),
        Some(dcs),
    )
}

fn build_router(
    raft: Arc<Raft>,
    store: Arc<MemStore>,
    addrs: Vec<String>,
    rejects: Arc<RejectLog>,
    dcs: Option<Arc<RaftDcs>>,
) -> Router {
    let state = RaftState {
        raft,
        store,
        addrs: Arc::new(addrs),
        rejects,
        dcs,
    };
    Router::new()
        .route("/raft/vote", post(handle_vote))
        .route("/raft/append", post(handle_append))
        .route("/raft/snapshot", post(handle_snapshot))
        .route("/raft/client-write", post(handle_client_write))
        .route("/raft/member-op", post(handle_member_op))
        // Applies to the routes above only: identify is read-only and must
        // answer before the node belongs to a cluster, and without headers.
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            check_identity,
        ))
        .route("/raft/identify", get(handle_identify))
        .with_state(state)
}

/// Why a request is refused.
enum Refusal {
    /// The request is malformed (400): no rate-limited ERROR.
    Malformed(&'static str),
    /// The request is for another node or cluster (409).
    Conflict(String),
    /// The sender was removed from the cluster (409, body starts with
    /// [`REMOVED_PREFIX`]); logged as a WARN, not an ERROR.
    Removed(String),
}

/// Checks the identity headers of a Raft RPC before openraft sees it.
///
/// Order matters: the target id comes first, so a node that lost its data
/// directory (new random id) never adopts the cluster id of a leader that
/// still addresses its old id. Then the cluster id: a node holding one
/// accepts only that one; a node with neither a cluster id nor Raft state
/// adopts the first it is offered, fsynced before the request goes on; a node
/// with Raft state but no cluster id refuses everything. A missing target or
/// cluster header is a refusal like a wrong one. Last, a sender whose id is in
/// the removed-node record is refused; a request without the sender header
/// (from a node that predates it) skips only this check.
async fn check_identity(State(state): State<RaftState>, req: Request, next: Next) -> Response {
    let peer = req
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map_or_else(|| "unknown".to_string(), |c| c.0.ip().to_string());
    // Copy the header values out: the request body is not `Sync` and must not
    // be held across the awaits in `verify`.
    let (target, cluster, sender, path) = {
        let header = |name: &str| {
            req.headers()
                .get(name)
                .map(|v| v.to_str().ok().map(str::to_owned))
        };
        (
            header(TARGET_ID_HEADER),
            header(CLUSTER_ID_HEADER),
            header(SENDER_ID_HEADER),
            req.uri().path().to_owned(),
        )
    };
    match verify(&state, target, cluster, sender).await {
        Ok(()) => next.run(req).await,
        Err(Refusal::Malformed(why)) => (StatusCode::BAD_REQUEST, why).into_response(),
        Err(Refusal::Conflict(why)) => {
            if state.rejects.should_log(&peer, Instant::now()) {
                error!(
                    %peer,
                    "Rejected Raft RPC {} from {peer}: {why} (further rejections from this peer \
                     are not logged for {:?})",
                    path,
                    state.rejects.interval
                );
            }
            (StatusCode::CONFLICT, why).into_response()
        }
        Err(Refusal::Removed(why)) => {
            if state.rejects.should_log(&peer, Instant::now()) {
                warn!(
                    %peer,
                    "Rejected Raft RPC {} from {peer}: {why} (further rejections from this peer \
                     are not logged for {:?})",
                    path,
                    state.rejects.interval
                );
            }
            (StatusCode::CONFLICT, why).into_response()
        }
    }
}

/// `None`: header absent; `Some(None)`: present but not text.
type HeaderValue = Option<Option<String>>;

async fn verify(
    state: &RaftState,
    target: HeaderValue,
    cluster: HeaderValue,
    sender: HeaderValue,
) -> Result<(), Refusal> {
    let own = state.store.identity().node_id;
    let target =
        target.ok_or_else(|| Refusal::Conflict(format!("missing {TARGET_ID_HEADER} header")))?;
    let target = target
        .as_deref()
        .and_then(parse_node_id)
        .ok_or(Refusal::Malformed("invalid target id header"))?;
    if target != own {
        return Err(Refusal::Conflict(format!(
            "target node id mismatch: the request is for node {} but this node is {}",
            fmt_node_id(target),
            fmt_node_id(own)
        )));
    }
    let offered =
        cluster.ok_or_else(|| Refusal::Conflict(format!("missing {CLUSTER_ID_HEADER} header")))?;
    let offered = offered
        .as_deref()
        .and_then(parse_cluster_id)
        .ok_or(Refusal::Malformed("invalid cluster id header"))?;
    match state.store.adopt_cluster_id(offered).await {
        Ok(()) => check_not_removed(state, sender),
        Err(AdoptError::Mismatch { have, offered }) => Err(Refusal::Conflict(format!(
            "cluster id mismatch: this node belongs to cluster {} but the sender is in cluster {}",
            fmt_cluster_id(have),
            fmt_cluster_id(offered)
        ))),
        Err(AdoptError::NotPristine) => Err(Refusal::Conflict(
            "this node has Raft state but no cluster id; it cannot adopt cluster ".to_string()
                + &fmt_cluster_id(offered),
        )),
        Err(e @ AdoptError::Io(_)) => {
            // A failed append may leave partial bytes in the WAL; the node
            // must not go on and append after them.
            error!(
                "cannot record cluster_id {}: {e}; exiting",
                fmt_cluster_id(offered)
            );
            // A test binary exits here without libtest's captured output, so
            // name the cause on raw stderr.
            #[cfg(test)]
            eprintln!(
                "EXIT cannot record cluster_id {}: {e} (node {})",
                fmt_cluster_id(offered),
                fmt_node_id(state.store.identity().node_id)
            );
            std::process::exit(1);
        }
    }
}

/// Refuse a sender that the cluster removed (its id is in the removed-node
/// record).
fn check_not_removed(state: &RaftState, sender: HeaderValue) -> Result<(), Refusal> {
    // A malformed sender id is refused like the other headers; an absent one
    // skips the check.
    let sender = match sender {
        None => None,
        Some(v) => Some(
            v.as_deref()
                .and_then(parse_node_id)
                .ok_or(Refusal::Malformed("invalid sender id header"))?,
        ),
    };
    match sender {
        Some(id) if state.store.is_tombstoned(id) => Err(Refusal::Removed(format!(
            "{REMOVED_PREFIX} node {} was removed from this cluster",
            fmt_node_id(id)
        ))),
        _ => Ok(()),
    }
}
async fn handle_identify(State(state): State<RaftState>) -> Json<IdentifyResponse> {
    let identity = state.store.identity();
    let member_ids: Vec<String> = state
        .raft
        .metrics()
        .borrow()
        .membership_config
        .membership()
        .nodes()
        .map(|(id, _)| fmt_node_id(*id))
        .collect();
    Json(IdentifyResponse {
        format_version: IDENTIFY_FORMAT_VERSION,
        node_id: fmt_node_id(identity.node_id),
        name: state.store.node_name(),
        cluster_id: identity.cluster_id.map(fmt_cluster_id),
        pristine: state.store.is_pristine().await,
        addrs: state.addrs.as_ref().clone(),
        member_ids: (!member_ids.is_empty()).then_some(member_ids),
    })
}

async fn handle_vote(
    State(state): State<RaftState>,
    Json(req): Json<openraft::raft::VoteRequest<NodeId>>,
) -> impl IntoResponse {
    match state.raft.vote(req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("vote error: {e}"),
        )
            .into_response(),
    }
}

async fn handle_append(
    State(state): State<RaftState>,
    Json(req): Json<openraft::raft::AppendEntriesRequest<TypeConfig>>,
) -> impl IntoResponse {
    match state.raft.append_entries(req).await {
        Ok(resp) => {
            // Any answer but a higher vote came from the current leader.
            if !matches!(resp, openraft::raft::AppendEntriesResponse::HigherVote(_)) {
                state.store.note_leader_contact();
            }
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("append error: {e}"),
        )
            .into_response(),
    }
}

/// Snapshot request payload (full snapshot in one message)
#[derive(serde::Deserialize)]
struct SnapshotRequest {
    vote: openraft::Vote<NodeId>,
    meta: openraft::SnapshotMeta<NodeId, BasicNode>,
    data: Vec<u8>,
}

async fn handle_snapshot(
    State(state): State<RaftState>,
    Json(req): Json<SnapshotRequest>,
) -> impl IntoResponse {
    let snapshot = openraft::storage::Snapshot {
        meta: req.meta,
        snapshot: Box::new(Cursor::new(req.data)),
    };

    match state.raft.install_full_snapshot(req.vote, snapshot).await {
        Ok(resp) => {
            state.store.note_leader_contact();
            (StatusCode::OK, Json(resp)).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("snapshot error: {e}"),
        )
            .into_response(),
    }
}

/// Handle forwarded client write requests from non-leader nodes
async fn handle_client_write(
    State(state): State<RaftState>,
    Json(req): Json<crate::state_machine::Request>,
) -> impl IntoResponse {
    let req = crate::state_machine::stamp_leader_time(req, crate::state_machine::current_millis());
    match state.raft.client_write(req).await {
        Ok(resp) => (StatusCode::OK, Json(resp.data)).into_response(),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("client write error: {e}"),
        )
            .into_response(),
    }
}

/// Body of `POST /raft/member-op`: the operation, tagged by `op`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum MemberOpRequest {
    Add(AddMemberRequest),
    /// Make the learner `node_id` (16 hex digits) a voting member.
    Promote {
        node_id: String,
    },
    /// Remove the node `node_id`, named `name`.
    Remove {
        node_id: String,
        name: String,
    },
    /// Roll back an interrupted promote, or cancel a removal that has not
    /// reached its point of no return.
    Cancel,
}

/// Run a membership operation forwarded by another member. The answer is the
/// leader's own: 200 with the success body, or the error's status with its
/// `{code, message, details}` object.
async fn handle_member_op(
    State(state): State<RaftState>,
    Json(req): Json<MemberOpRequest>,
) -> Response {
    let Some(dcs) = state.dcs.clone() else {
        return member_op_error(MemberOpError::new(
            MemberOpCode::DcsUnavailable,
            "this node does not serve membership operations",
            serde_json::Value::Null,
        ));
    };
    let result = dcs.member_op_local(&req).await;
    match result {
        Ok(ok) => (StatusCode::OK, Json(ok)).into_response(),
        Err(e) => member_op_error(e),
    }
}

fn member_op_error(e: MemberOpError) -> Response {
    let status = StatusCode::from_u16(e.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(e)).into_response()
}
