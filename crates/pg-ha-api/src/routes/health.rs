//! Health check handlers for the router.

use super::error::{ApiError, ApiQuery};
use super::fmt::{lsn_opt, lsn_string};
use super::router_state::{ReplicaQuery, RouterState};
use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use pg_ha_core::cluster::{MemberRole, MemberState};
use serde_json::json;

/// The body every health check returns, 200 and 503 alike. `reason` is null
/// on 200 and a fixed code on 503; `lag_limit_bytes` is the `?lag=` of
/// `/replica`, null otherwise.
fn health_body(
    s: &crate::state::NodeState,
    lag_limit: Option<u64>,
    reason: Option<&str>,
) -> serde_json::Value {
    json!({
        "name": s.name,
        "role": s.role.as_str(),
        "state": s.state.as_str(),
        "timeline": s.timeline,
        "wal_position": lsn_opt(s.wal_position),
        "replication_lag_bytes": s.replication_lag,
        "lag_limit_bytes": lag_limit,
        "reason": reason,
    })
}
/// `ha_loop_stalled` when the HA loop has not run within the TTL (the rule
/// `/liveness` uses). Every role check answers from state the loop published,
/// so a stale loop must not be taken for a healthy node: these checks fail
/// closed.
fn loop_block(s: &crate::state::NodeState) -> Option<&'static str> {
    (!s.is_live()).then_some("ha_loop_stalled")
}
/// 200 when `reason` is `None`, else 503 with the reason code.
fn health_response(
    s: &crate::state::NodeState,
    lag_limit: Option<u64>,
    reason: Option<&str>,
) -> (StatusCode, Json<serde_json::Value>) {
    let status = if reason.is_none() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(health_body(s, lag_limit, reason)))
}
/// GET /primary, GET /, GET /read-write
/// Returns 200 if this node is the primary with the leader lock.
pub(crate) async fn health_primary(State(state): State<RouterState>) -> impl IntoResponse {
    let s = state.app.read().await;
    let reason = if let Some(reason) = loop_block(&s) {
        Some(reason)
    } else if s.is_primary_with_lock() {
        None
    } else if let Some(reason) = process_block(&s) {
        Some(reason)
    } else if s.shutting_down
        && s.is_leader
        && s.role == MemberRole::Primary
        && s.pg_in_recovery == Some(false)
    {
        Some("shutting_down")
    } else {
        Some("not_primary")
    };
    health_response(&s, None, reason)
}
/// Where an operator is sent while the election is stuck.
const ELECTION_STUCK_HINT: &str = "pg-ha-ctl recover";
/// `/cluster` `election` object: whether this node sees the cluster stuck
/// without a leader, and whether its own votes are refused. `hint` is null
/// unless the cluster is stuck.
fn election_json(s: &crate::state::NodeState) -> serde_json::Value {
    json!({
        "stalled": s.election_stalled,
        "leaderless_stuck": s.leaderless_stuck,
        "hint": s.leaderless_stuck.then_some(ELECTION_STUCK_HINT),
    })
}
/// `pg_not_running` when the PostgreSQL process is down; `pg_not_ready` when
/// it is alive but its advertised state is not `running` (starting, or a
/// server pg-ha cannot vouch for).
fn process_block(s: &crate::state::NodeState) -> Option<&'static str> {
    if s.state == MemberState::Running {
        None
    } else if s.pg_running {
        Some("pg_not_ready")
    } else {
        Some("pg_not_running")
    }
}
/// Why this node is not a healthy replica, in the order the checks apply
/// (a stalled HA loop first).
/// Shared by `/replica`, `/sync` and `/async`.
fn replica_block(s: &crate::state::NodeState) -> Option<&'static str> {
    if let Some(reason) = loop_block(s) {
        Some(reason)
    } else if s.insufficient_parameters.is_some() {
        // PostgreSQL is down because of a parameter lower than the primary's.
        // More specific than `pg_not_running`, and the only reason that can
        // meet `replay_stuck` is a node that is not running, so it goes first.
        Some("insufficient_parameters")
    } else if s.replay_stuck {
        // Before process_block: a stuck node is advertised `unknown`, which
        // would otherwise read as `pg_not_ready` and hide the real reason.
        Some("replay_stuck")
    } else if let Some(reason) = process_block(s) {
        Some(reason)
    } else if s.role != MemberRole::Replica || s.pg_in_recovery != Some(true) {
        Some("not_replica")
    } else if s.rewind_check {
        Some("rewind_check_pending")
    } else if s.leaderless_stuck {
        Some("leaderless_stuck")
    } else {
        None
    }
}
/// GET /replica?lag=<max_lag_bytes>
/// Returns 200 if this node is a healthy replica (optionally with lag check).
pub(crate) async fn health_replica(
    State(state): State<RouterState>,
    ApiQuery(params): ApiQuery<ReplicaQuery>,
) -> impl IntoResponse {
    let s = state.app.read().await;
    // Fail-open: an unknown lag (no leader record, missing position) never
    // rejects; only a known lag above the limit does.
    let lag_exceeded = matches!(
        (params.lag, s.replication_lag),
        (Some(max), Some(lag)) if lag > max
    );
    let reason = replica_block(&s).or(if s.is_noloadbalance() {
        Some("noloadbalance")
    } else if lag_exceeded {
        Some("lag_exceeds_threshold")
    } else {
        None
    });
    health_response(&s, params.lag, reason)
}
/// GET /health
/// Returns 200 if the PostgreSQL process is running, whatever its HA role.
pub(crate) async fn health_check(State(state): State<RouterState>) -> impl IntoResponse {
    let s = state.app.read().await;
    let reason = (!s.pg_running).then_some("pg_not_running");
    health_response(&s, None, reason)
}
/// GET /liveness
/// Returns 200 if the HA loop has executed within the TTL period.
pub(crate) async fn liveness(State(state): State<RouterState>) -> impl IntoResponse {
    let s = state.app.read().await;
    let reason = (!s.is_live()).then_some("ha_loop_stalled");
    health_response(&s, None, reason)
}
/// GET /standby-leader
/// Returns 200 only if this node is a standby leader.
pub(crate) async fn health_standby_leader(State(state): State<RouterState>) -> impl IntoResponse {
    let s = state.app.read().await;
    let reason = loop_block(&s).or((!s.is_standby_leader()).then_some("not_standby_leader"));
    health_response(&s, None, reason)
}
/// 从 DCS /sync 判断该节点是否是同步备库
async fn is_sync_standby(state: &RouterState, node_name: &str) -> bool {
    let Some(dcs) = state.app.dcs() else {
        return false;
    };
    match dcs.get_cluster().await {
        Ok(cluster) => cluster
            .sync_state
            .as_ref()
            .is_some_and(|sync| sync.matches(node_name)),
        Err(_) => false,
    }
}
/// GET /synchronous, GET /sync
/// Returns 200 if this node is a synchronous standby.
pub(crate) async fn health_sync(State(state): State<RouterState>) -> impl IntoResponse {
    let name = state.app.read().await.name.clone();
    let is_sync = is_sync_standby(&state, &name).await;
    let s = state.app.read().await;
    let reason = replica_block(&s).or((!is_sync).then_some("not_sync_standby"));
    health_response(&s, None, reason)
}
/// GET /asynchronous, GET /async
/// Returns 200 if this node is an asynchronous standby.
pub(crate) async fn health_async(State(state): State<RouterState>) -> impl IntoResponse {
    let name = state.app.read().await.name.clone();
    let is_sync = is_sync_standby(&state, &name).await;
    let s = state.app.read().await;
    let reason = replica_block(&s).or(is_sync.then_some("is_sync_standby"));
    health_response(&s, None, reason)
}
fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
/// What to do about a parameter that differs from the configured one, in
/// plain words; null when nothing is pending.
fn parameter_next_step(s: &crate::state::NodeState) -> Option<String> {
    if s.role == pg_ha_core::cluster::MemberRole::Primary
        && (s.pending_restart || !s.parameter_overrides.is_empty())
    {
        return Some(
            "Restart this primary to apply the changed parameters. `pg-ha-ctl restart --pending` restarts every node that needs it, the standbys first and this primary after them."
                .to_string(),
        );
    }
    if let Some(p) = &s.insufficient_parameters {
        Some(format!(
            "PostgreSQL cannot start: {} is {} here but the primary needs {}. Restart this node after the primary has been restarted with the lower value and this node has replayed the change. `pg-ha-ctl restart --pending` does this in order.",
            p.name, p.local, p.required
        ))
    } else if !s.parameter_overrides.is_empty() {
        Some(
            "Restart this node after the primary has been restarted with the lower value and this node has replayed the change. `pg-ha-ctl restart --pending` does this in order."
                .to_string(),
        )
    } else {
        None
    }
}
/// GET /node — Full status of this node
pub(crate) async fn node_status(State(state): State<RouterState>) -> impl IntoResponse {
    let s = state.app.read().await;
    let identity = state.app.dcs().and_then(|d| d.node_identity());
    Json(json!({
        "name": s.name,
        "scope": s.scope,
        "node_id": identity.as_ref().map(|i| i.node_id.as_str()),
        "cluster_id": identity.as_ref().and_then(|i| i.cluster_id.as_deref()),
        "raft_role": state.app.dcs().and_then(|d| d.raft_role_name()),
        "raft_removed": state.app.dcs().is_some_and(|d| d.raft_removed()),
        "role": s.role.as_str(),
        "state": s.state.as_str(),
        "timeline": s.timeline,
        "wal_position": lsn_opt(s.wal_position),
        "replication_lag_bytes": s.replication_lag,
        "paused": s.is_paused,
        "pending_restart": s.pending_restart,
        "pg_in_recovery": s.pg_in_recovery,
        "tags": s.tags,
        "replay_stuck": s.replay_stuck,
        "parameter_overrides": s.parameter_overrides.iter().map(|o| json!({
            "name": o.name,
            "configured": o.configured,
            "running": o.used,
        })).collect::<Vec<_>>(),
        "overrides_replayed": s.overrides_replayed,
        "insufficient_parameters": s.insufficient_parameters.as_ref().map(|p| json!({
            "name": p.name,
            "configured": p.local,
            "required": p.required,
        })),
        "next_step": parameter_next_step(&s),
    }))
}
/// The `sync` object of `GET /cluster`, from a fresh `/sync` read.
///
/// `kind` is `priority` or `quorum`; `voters` are the names in `/sync`;
/// `quorum` is `q` and is null for `priority` (the field is legacy there).
/// `n` (as `SHOW synchronous_standby_names` reported it) and `settled`
/// (`q == |voters| - n`) are known only to the leader's executor, so they are
/// null on other nodes, on a priority `/sync`, and before the first read.
fn sync_json(
    sync: Option<&pg_ha_core::cluster::SyncState>,
    observed_n: Option<usize>,
) -> serde_json::Value {
    use pg_ha_core::cluster::SyncKind;
    let Some(sync) = sync.filter(|s| !s.is_empty()) else {
        return serde_json::Value::Null;
    };
    let quorum = sync.kind == SyncKind::Quorum;
    json!({
        "kind": if quorum { "quorum" } else { "priority" },
        "voters": sync.sync_standby_names(),
        "quorum": quorum.then_some(sync.quorum),
        "n": if quorum { observed_n } else { None },
        "settled": sync.quorum_settled(observed_n),
    })
}

/// The `recovery` object of `GET /cluster`: the quorum recovery grant,
/// or null.
fn recovery_json(r: Option<&pg_ha_core::cluster::Recovery>) -> serde_json::Value {
    let Some(r) = r else {
        return serde_json::Value::Null;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    json!({
        "candidate": r.candidate,
        "lost": r.lost,
        "timeline_loss": r.timeline_loss,
        "named_online": r.named_online,
        "expires_in_ms": r.expire_at_ms.map(|at| at.saturating_sub(now)),
    })
}
/// The `members` array of `GET /cluster`: the cascade topology with each
/// member's `raft_role` (`voter` or `learner`). It is `null` for a member
/// whose record has no node id and for an id that is not in the Raft
/// membership (a record that outlived its node), and everywhere when the DCS
/// has no membership.
pub(crate) fn members_json(
    topology: &[pg_ha_core::cascading::CascadeNode],
    membership: Option<&pg_ha_core::MembershipView>,
) -> serde_json::Value {
    let members = topology
        .iter()
        .map(|node| {
            let mut value = serde_json::to_value(node).unwrap_or(serde_json::Value::Null);
            let role = membership.and_then(|m| {
                let id = node.node_id.as_deref()?;
                m.nodes
                    .iter()
                    .find(|n| n.node_id.eq_ignore_ascii_case(id))
                    .map(|n| n.role.clone())
            });
            if let Some(obj) = value.as_object_mut() {
                obj.insert("raft_role".to_string(), json!(role));
            }
            value
        })
        .collect::<Vec<_>>();
    serde_json::Value::Array(members)
}
/// GET /cluster — Cluster members summary with cascade topology
pub(crate) async fn get_cluster(State(state): State<RouterState>) -> impl IntoResponse {
    // Copy what the body needs and release the lock before any DCS await: a
    // waiting writer (the HA loop's update) would otherwise block every new
    // reader behind it for as long as the DCS read takes.
    let (scope, quorum_n, election) = {
        let s = state.app.read().await;
        (s.scope.clone(), s.quorum_n, election_json(&s))
    };

    // If DCS is available, fetch the full cluster state for topology
    if let Some(dcs) = state.app.dcs() {
        match dcs.get_cluster().await {
            Ok(cluster) => {
                let cluster_id = dcs.node_identity().and_then(|i| i.cluster_id);
                let topology = pg_ha_core::CascadeManager::build_cascade_topology(&cluster);
                let membership = dcs.membership_view().await;
                return Json(json!({
                    "scope": scope,
                    "cluster_id": cluster_id,
                    "members": members_json(&topology, membership.as_ref()),
                    "sync": sync_json(cluster.sync_state.as_ref(), quorum_n),
                    "election": election,
                    "recovery": recovery_json(cluster.recovery.as_ref()),
                    "restart_plan": cluster
                        .restart_plan
                        .as_ref()
                        .map(|(plan, _)| plan.to_api_json(now_millis())),
                    "membership": membership,
                }))
                .into_response();
            }
            Err(e) => {
                return ApiError::dcs_unavailable(format!("cannot read the cluster: {e}"))
                    .into_response();
            }
        }
    }

    Json(json!({
        "scope": scope,
        "cluster_id": null,
        "members": [],
        "sync": null,
        "election": election,
        "recovery": null,
        "restart_plan": null,
        "membership": null,
    }))
    .into_response()
}

/// The body of `GET /wal` and `POST /vote`: one fixed shape, every key always
/// present. LSNs are PostgreSQL strings. `timeline_history` is always an
/// array: `[]` means this node has no history file to report (timeline 1, or
/// the file is missing or unreadable), which a reader treats as "no
/// ancestors known" (the prefix rule then counts no older-timeline voter).
fn wal_body(
    name: &str,
    scope: &str,
    wal: &pg_ha_core::WalStatus,
    history: Vec<(u64, u64)>,
    fenced: bool,
) -> serde_json::Value {
    json!({
        "name": name,
        "scope": scope,
        "timeline": wal.timeline,
        "wal_position": lsn_string(wal.wal_position),
        "pg_in_recovery": wal.in_recovery,
        "pg_ha_version": pg_ha_core::VERSION,
        "fenced": fenced,
        "timeline_history": history
            .into_iter()
            .map(|(timeline, switchpoint)| {
                json!({"timeline": timeline, "switchpoint": lsn_string(switchpoint)})
            })
            .collect::<Vec<_>>(),
    })
}

/// GET /wal
/// Live WAL position and timeline of this node, read from PostgreSQL now (not
/// the published copy). Open like the other health routes; peers call it
/// during a quorum election. 503 when unavailable, busy, slow or failing.
pub(crate) async fn wal_endpoint(State(state): State<RouterState>) -> impl IntoResponse {
    let unavailable = |code: &'static str, msg: String| {
        ApiError::new(StatusCode::SERVICE_UNAVAILABLE, code, msg).into_response()
    };
    let Some(probe) = state.app.wal_probe().cloned() else {
        return unavailable("wal_unavailable", "live WAL probe not available".into());
    };
    let Some(_permit) = state.app.try_wal_permit() else {
        return unavailable("busy", "busy".into());
    };
    let wal = match tokio::time::timeout(state.app.wal_timeout(), probe.probe()).await {
        Ok(Ok(wal)) => wal,
        Ok(Err(err)) => return unavailable("wal_unavailable", err.to_string()),
        Err(_) => return unavailable("timeout", "live WAL read timed out".into()),
    };
    if wal.timeline.is_none() {
        return unavailable("wal_unavailable", "timeline unknown".into());
    }
    let (name, scope) = {
        let s = state.app.read().await;
        (s.name.clone(), s.scope.clone())
    };
    // This node's own history file for its timeline, so that a
    // `recover` explain served by another node counts voters with the same
    // prefix rule as this node's own vote. `[]` when there is none.
    let history = match wal.timeline {
        Some(timeline) => probe.timeline_history(timeline).await.unwrap_or_default(),
        None => Vec::new(),
    };
    (
        StatusCode::OK,
        Json(wal_body(&name, &scope, &wal, history, false)),
    )
        .into_response()
}

/// POST /vote
/// A quorum candidate asks for this node's vote. Before answering, the
/// node stops streaming from its upstream and confirms it (see
/// [`pg_ha_core::VoteFencer`]); the answer has the same body as `GET /wal`.
/// Any failure is a 503, which the candidate counts as "no vote".
///
/// It changes configuration, so it is only served while the leader lock is
/// free in the DCS (a candidate asks only then). It is a mutating endpoint, so
/// it sits behind the same Basic Auth as `/switchover` (open when no REST
/// credentials are configured); `GET /wal` stays open.
pub(crate) async fn vote_endpoint(State(state): State<RouterState>) -> impl IntoResponse {
    let refuse = |status: StatusCode, code: &'static str, msg: String| {
        ApiError::new(status, code, msg).into_response()
    };
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    let Some(fencer) = state.app.vote_fencer().cloned() else {
        return refuse(
            unavailable,
            "wal_unavailable",
            "vote fence not available".into(),
        );
    };
    if let Some(dcs) = state.app.dcs() {
        match dcs.get_cluster().await {
            Ok(cluster) if cluster.leader.is_some() => {
                return refuse(
                    StatusCode::CONFLICT,
                    "leader_lock_held",
                    "leader lock is held".into(),
                );
            }
            Ok(_) => {}
            Err(err) => {
                return refuse(
                    unavailable,
                    "dcs_unavailable",
                    format!("DCS unavailable: {err}"),
                );
            }
        }
    }
    let Some(_permit) = state.app.try_wal_permit() else {
        return refuse(unavailable, "busy", "busy".into());
    };
    let wal = match tokio::time::timeout(state.app.wal_timeout(), fencer.fence_and_read()).await {
        Ok(Ok(wal)) => wal,
        Ok(Err(err)) => return refuse(unavailable, "wal_unavailable", err.to_string()),
        Err(_) => return refuse(unavailable, "timeout", "vote fence timed out".into()),
    };
    if wal.timeline.is_none() {
        return refuse(unavailable, "wal_unavailable", "timeline unknown".into());
    }
    let (name, scope) = {
        let s = state.app.read().await;
        (s.name.clone(), s.scope.clone())
    };
    // The fence answer carries this node's history like `GET /wal` does.
    let history = match (wal.timeline, state.app.wal_probe()) {
        (Some(timeline), Some(probe)) => probe.timeline_history(timeline).await.unwrap_or_default(),
        _ => Vec::new(),
    };
    (
        StatusCode::OK,
        Json(wal_body(&name, &scope, &wal, history, true)),
    )
        .into_response()
}
