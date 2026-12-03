//! Raft RPC server endpoints (axum router)
//!
//! These endpoints handle incoming Raft RPCs from other cluster nodes:
//! - POST /raft/vote — RequestVote RPC
//! - POST /raft/append — AppendEntries RPC
//! - POST /raft/snapshot — InstallSnapshot (full snapshot transfer)
//! - POST /raft/client-write — a write forwarded to the leader
//! - GET /raft/identify — read-only identity exchange for the first bootstrap

use std::io::Cursor;
use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Request, State},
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
use crate::network::{CLUSTER_ID_HEADER, TARGET_ID_HEADER};
use crate::store::{AdoptError, MemStore, NodeId, Raft, TypeConfig};

/// Shared state for the Raft RPC server
#[derive(Clone)]
pub struct RaftState {
    raft: Arc<Raft>,
    store: Arc<MemStore>,
    /// Configured Raft addresses (own included), sorted; reported by identify.
    addrs: Arc<Vec<String>>,
}

/// Build the axum router for Raft RPC endpoints.
///
/// `store` is the node's store (identity and adoption of the cluster id) and
/// `addrs` its configured Raft addresses, itself included, sorted.
pub fn raft_router(raft: Arc<Raft>, store: Arc<MemStore>, addrs: Vec<String>) -> Router {
    let state = RaftState {
        raft,
        store,
        addrs: Arc::new(addrs),
    };
    Router::new()
        .route("/raft/vote", post(handle_vote))
        .route("/raft/append", post(handle_append))
        .route("/raft/snapshot", post(handle_snapshot))
        .route("/raft/client-write", post(handle_client_write))
        // Applies to the routes above only: identify is read-only and must
        // answer before the node belongs to a cluster.
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            adopt_cluster_id,
        ))
        .route("/raft/identify", get(handle_identify))
        .with_state(state)
}

/// Checks the identity headers of a Raft RPC before openraft sees it.
///
/// A target id that is not this node's id is refused. A node without a
/// cluster id and without Raft state adopts the cluster id of the first RPC
/// that carries one; the id is on disk (fsynced) before the request reaches
/// openraft, so Raft state never exists without it. A node that has a cluster
/// id refuses another one. Requests without the headers pass for now.
async fn adopt_cluster_id(State(state): State<RaftState>, req: Request, next: Next) -> Response {
    if let Some(target) = req.headers().get(TARGET_ID_HEADER) {
        let own = state.store.identity().node_id;
        if target.to_str().ok().and_then(parse_node_id) != Some(own) {
            warn!(
                "rejecting Raft RPC meant for another node (this node is {})",
                fmt_node_id(own)
            );
            return (StatusCode::CONFLICT, "target node id mismatch").into_response();
        }
    }
    let Some(value) = req.headers().get(CLUSTER_ID_HEADER) else {
        return next.run(req).await;
    };
    let Some(offered) = value.to_str().ok().and_then(parse_cluster_id) else {
        return (StatusCode::BAD_REQUEST, "invalid cluster id header").into_response();
    };
    match state.store.adopt_cluster_id(offered).await {
        Ok(()) => next.run(req).await,
        Err(e @ AdoptError::Io(_)) => {
            // A failed append may leave partial bytes in the WAL; the node
            // must not go on and append after them.
            error!(
                "cannot record cluster_id {}: {e}; exiting",
                fmt_cluster_id(offered)
            );
            std::process::exit(1);
        }
        Err(e) => {
            warn!("rejecting Raft RPC: {e}");
            (StatusCode::CONFLICT, e.to_string()).into_response()
        }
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
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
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
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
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
