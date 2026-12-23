//! Management/command handlers for the router.

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;

use super::error::{ApiError, ApiJson};
use super::fmt::lsn_opt;
use super::router_state::RouterState;
use pg_ha_core::AddMemberRequest;
use pg_ha_core::commands::{CommandResponse, CommandStatus, ManagementCommand};
use pg_ha_core::quorum::recovery::{Assessment, Outcome};

// ─────────────────── Management Endpoints ───────────────────

#[derive(Debug, Deserialize)]
pub(crate) struct SwitchoverRequest {
    leader: Option<String>,
    candidate: Option<String>,
    scheduled_at: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct FailoverRequest {
    candidate: Option<String>,
}

/// Send a command to the HA loop and await the reply. An accepted command
/// is `Ok`; every other outcome is the error to answer with.
async fn run_command(
    state: RouterState,
    cmd: ManagementCommand,
) -> Result<CommandResponse, ApiError> {
    let Some(cmd_tx) = state.cmd_tx.clone() else {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ha_loop_unavailable",
            "Command channel not available",
        ));
    };
    let (reply_tx, mut reply_rx) = mpsc::channel(1);
    if cmd_tx.send((cmd, reply_tx)).await.is_err() {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ha_loop_unavailable",
            "Failed to send command to HA loop",
        ));
    }
    match reply_rx.recv().await {
        Some(resp) => match resp.status {
            CommandStatus::Accepted => Ok(resp),
            CommandStatus::Rejected => {
                let (status, code) = (StatusCode::CONFLICT, "command_rejected");
                Err(command_error(status, code, resp.message, resp.data))
            }
            CommandStatus::Error => {
                let (status, code) = (StatusCode::INTERNAL_SERVER_ERROR, "command_failed");
                Err(command_error(status, code, resp.message, resp.data))
            }
        },
        None => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ha_loop_unavailable",
            "No response from HA loop",
        )),
    }
}

/// Send a command; the success reply is `{"message": ...}` with status `ok`
/// (RFC 9110: 202 when the work finishes after the reply, 200 when it is done).
async fn send_command(
    state: RouterState,
    cmd: ManagementCommand,
    ok: StatusCode,
) -> axum::response::Response {
    match run_command(state, cmd).await {
        Ok(resp) => (ok, Json(json!({"message": resp.message}))).into_response(),
        Err(err) => err.into_response(),
    }
}

/// Error object for a command the HA loop answered with a non-accepted
/// status. Structured data (the recovery assessment) is the `details` object.
fn command_error(
    status: StatusCode,
    code: &'static str,
    message: String,
    data: Option<serde_json::Value>,
) -> ApiError {
    let mut err = ApiError::new(status, code, message);
    if let Some(data) = data {
        err = err.with_details(assessment_body(&data).unwrap_or(data));
    }
    err
}

/// The recovery assessment with every key present (`null` where the outcome
/// does not have it). `None` when `data` is not an assessment.
fn assessment_body(data: &serde_json::Value) -> Option<serde_json::Value> {
    let a: Assessment = serde_json::from_value(data.clone()).ok()?;
    let (candidate, lost, risk, digest, reason) = match &a.outcome {
        Outcome::NothingToDo { reason } | Outcome::Blocked { reason } => {
            (None, None, None, None, Some(reason))
        }
        Outcome::WillHeal { candidate, reason } => {
            (Some(candidate), None, None, None, Some(reason))
        }
        Outcome::NeedsAcceptance {
            candidate,
            lost,
            risk,
            digest,
        } => (Some(candidate), Some(lost), Some(risk), Some(digest), None),
    };
    let outcome = serde_json::to_value(&a.outcome).ok()?["outcome"].clone();
    let voters: Vec<_> = a
        .voters
        .iter()
        .map(|v| {
            json!({
                "name": v.name,
                "timeline": v.timeline,
                "lsn": lsn_opt(v.lsn),
                "status": v.status,
            })
        })
        .collect();
    let grant = a.grant.as_ref().map(|g| {
        json!({
            "candidate": g.candidate,
            "lost": g.lost,
            "expires_in_ms": g.expires_in_ms,
            "current": g.current,
        })
    });
    Some(json!({
        "outcome": outcome,
        "candidate": candidate,
        "lost": lost,
        "risk": risk,
        "digest": digest,
        "reason": reason,
        "voters": voters,
        "quorum": a.quorum,
        "grant": grant,
    }))
}

/// POST /switchover
pub(crate) async fn post_switchover(
    State(state): State<RouterState>,
    ApiJson(body): ApiJson<SwitchoverRequest>,
) -> impl IntoResponse {
    let cmd = ManagementCommand::Switchover {
        leader: body.leader,
        candidate: body.candidate,
        scheduled_at: body.scheduled_at,
    };
    send_command(state, cmd, StatusCode::ACCEPTED).await
}

/// DELETE /switchover — cancel scheduled switchover
pub(crate) async fn delete_switchover(State(state): State<RouterState>) -> impl IntoResponse {
    send_command(state, ManagementCommand::CancelSwitchover, StatusCode::OK).await
}

/// POST /failover
pub(crate) async fn post_failover(
    State(state): State<RouterState>,
    ApiJson(body): ApiJson<FailoverRequest>,
) -> impl IntoResponse {
    let cmd = ManagementCommand::Failover {
        candidate: body.candidate,
    };
    send_command(state, cmd, StatusCode::ACCEPTED).await
}

/// POST /restart
pub(crate) async fn post_restart(State(state): State<RouterState>) -> impl IntoResponse {
    send_command(state, ManagementCommand::Restart, StatusCode::OK).await
}

/// `POST /cluster/restart` body. Unknown fields are refused.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClusterRestartRequest {
    #[serde(default)]
    dry_run: bool,
}
fn plan_json(plan: &pg_ha_core::rolling_restart::PlanPreview) -> serde_json::Value {
    json!({
        "id": plan.id,
        "primary": plan.primary,
        "timeline": plan.timeline,
        "steps": plan.steps,
    })
}
/// POST /cluster/restart — restart every node with `pending_restart` in an
/// order PostgreSQL accepts, one at a time, checking the cluster after each.
/// The plan runs in the background on this node; progress is `restart_plan`
/// in `GET /cluster`. `dry_run` only returns the plan.
pub(crate) async fn post_cluster_restart(
    State(state): State<RouterState>,
    ApiJson(body): ApiJson<serde_json::Value>,
) -> axum::response::Response {
    // Unknown or mistyped fields are 400 like every other bad value.
    let body: ClusterRestartRequest = match serde_json::from_value(body) {
        Ok(b) => b,
        Err(e) => return bad_request(format!("invalid body: {e}")),
    };
    let Some(restart) = state.app.cluster_restart().cloned() else {
        return ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "ha_loop_unavailable",
            "the rolling restart is not available on this node",
        )
        .into_response();
    };
    let refused = |message: String| {
        ApiError::new(StatusCode::CONFLICT, "command_rejected", message).into_response()
    };
    if body.dry_run {
        return match restart.preview().await {
            Ok(plan) if plan.steps.is_empty() => (
                StatusCode::OK,
                Json(json!({
                    "dry_run": true,
                    "message": "Nothing to restart: no node has pending_restart.",
                    "plan": plan_json(&plan),
                })),
            )
                .into_response(),
            Ok(plan) => (
                StatusCode::OK,
                Json(json!({
                    "dry_run": true,
                    "message": "Nothing was restarted.",
                    "note": "Standbys that still run a lowered value after their restart are restarted once more after the primary; the nodes report that only then, so those steps are not listed yet.",
                    "plan": plan_json(&plan),
                })),
            )
                .into_response(),
            Err(why) => refused(why),
        };
    }
    match restart.start().await {
        Ok(plan) if plan.steps.is_empty() => (
            StatusCode::OK,
            Json(json!({
                "dry_run": false,
                "message": "Nothing to restart: no node has pending_restart.",
                "plan": plan_json(&plan),
            })),
        )
            .into_response(),
        Ok(plan) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "dry_run": false,
                "message": "Rolling restart started; follow it in GET /cluster (restart_plan).",
                "plan": plan_json(&plan),
            })),
        )
            .into_response(),
        Err(why) => refused(why),
    }
}
/// POST /reinitialize
pub(crate) async fn post_reinitialize(State(state): State<RouterState>) -> impl IntoResponse {
    send_command(state, ManagementCommand::Reinitialize, StatusCode::ACCEPTED).await
}

/// `POST /recovery` body. Unknown fields are refused.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecoveryRequest {
    lost: Vec<String>,
    digest: String,
}

fn bad_request(message: impl Into<String>) -> axum::response::Response {
    ApiError::invalid_request(message).into_response()
}

/// Validate a `POST /recovery` body: 1 or more distinct non-empty names
/// (compared case-insensitively, passed on lower-cased) and a 64-hex digest.
fn validate_recovery(body: RecoveryRequest) -> Result<(Vec<String>, String), String> {
    let mut lost: Vec<String> = Vec::with_capacity(body.lost.len());
    for name in &body.lost {
        let n = name.trim().to_ascii_lowercase();
        if n.is_empty() {
            return Err("lost: empty name".into());
        }
        if lost.contains(&n) {
            return Err(format!("lost: {n} named twice"));
        }
        lost.push(n);
    }
    if lost.is_empty() {
        return Err("lost: name at least one voter".into());
    }
    if !pg_ha_core::quorum::recovery::is_digest(&body.digest) {
        return Err("digest: must be exactly 64 hexadecimal characters".into());
    }
    Ok((lost, body.digest.to_ascii_lowercase()))
}

/// GET /recovery — read-only quorum recovery assessment. It reads every
/// member's `GET /wal`, so it is behind the management authentication.
pub(crate) async fn get_recovery(State(state): State<RouterState>) -> axum::response::Response {
    let resp = match run_command(state, ManagementCommand::RecoveryExplain).await {
        Ok(resp) => resp,
        Err(err) => return err.into_response(),
    };
    match resp.data.as_ref().and_then(assessment_body) {
        Some(body) => (StatusCode::OK, Json(body)).into_response(),
        None => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "the HA loop returned no recovery assessment",
        )
        .into_response(),
    }
}

/// POST /recovery — authorize the recovery the explain proposed.
pub(crate) async fn post_recovery(
    State(state): State<RouterState>,
    body: Result<Json<RecoveryRequest>, axum::extract::rejection::JsonRejection>,
) -> axum::response::Response {
    let body = match body {
        Ok(Json(b)) => b,
        Err(e) => return bad_request(format!("invalid body: {}", e.body_text())),
    };
    match validate_recovery(body) {
        Ok((lost, digest)) => {
            match run_command(state, ManagementCommand::RecoveryGrant { lost, digest }).await {
                Ok(resp) => {
                    let candidate = resp
                        .data
                        .as_ref()
                        .and_then(assessment_body)
                        .map_or(serde_json::Value::Null, |a| a["candidate"].clone());
                    (
                        StatusCode::OK,
                        Json(json!({"message": resp.message, "candidate": candidate})),
                    )
                        .into_response()
                }
                Err(err) => err.into_response(),
            }
        }
        Err(e) => bad_request(e),
    }
}

/// DELETE /recovery — delete an unused grant.
pub(crate) async fn delete_recovery(State(state): State<RouterState>) -> impl IntoResponse {
    send_command(state, ManagementCommand::RecoveryCancel, StatusCode::OK).await
}

/// POST /member — add a node to the Raft membership as a learner.
///
/// The body is validated here, then handed to the DCS, which runs the checks
/// that need the cluster state (the leader does, and a follower forwards).
/// Errors keep the DCS's code, message and details unchanged.
pub(crate) async fn post_member(
    State(state): State<RouterState>,
    ApiJson(body): ApiJson<serde_json::Value>,
) -> Result<Json<pg_ha_core::MemberOpOk>, ApiError> {
    // Missing, unknown or mistyped fields are 400 like every other bad value.
    let req: AddMemberRequest = serde_json::from_value(body)
        .map_err(|e| ApiError::invalid_request(format!("invalid body: {e}")))?;
    req.validate().map_err(member_error)?;
    let Some(dcs) = state.app.dcs() else {
        return Err(ApiError::dcs_unavailable("DCS not available"));
    };
    dcs.member_add(&req).await.map(Json).map_err(member_error)
}

/// POST /member/{node_id}/promote — make a learner a voting member.
///
/// The id is checked here; the DCS runs the checks that need the cluster
/// state on the Raft leader. Repeating the call after an interruption
/// completes the change.
pub(crate) async fn post_member_promote(
    State(state): State<RouterState>,
    Path(node_id): Path<String>,
) -> Result<Json<pg_ha_core::MemberOpOk>, ApiError> {
    if pg_ha_core::membership::parse_node_id_hex(&node_id).is_none() {
        return Err(member_error(pg_ha_core::MemberOpError::new(
            pg_ha_core::MemberOpCode::InvalidRequest,
            "node_id must be 16 hexadecimal digits and not zero",
            json!({ "field": "node_id" }),
        )));
    }
    let Some(dcs) = state.app.dcs() else {
        return Err(ApiError::dcs_unavailable("DCS not available"));
    };
    dcs.member_promote(&node_id)
        .await
        .map(Json)
        .map_err(member_error)
}
/// Query of `DELETE /member/{node_id}`.
#[derive(serde::Deserialize)]
pub(crate) struct RemoveQuery {
    name: Option<String>,
}
/// DELETE /member/{node_id}?name=<name> — remove a node from the cluster.
///
/// The id and the name are checked here; the DCS runs the checks that need
/// the cluster state on the Raft leader. 200 when the node is removed or was
/// already; 202 while the wait for the synchronous-replication state goes on,
/// and when the removed node was the Raft leader and the new leader has not
/// finished the removal yet.
/// Repeating the call after an interruption continues the removal.
pub(crate) async fn delete_member(
    State(state): State<RouterState>,
    Path(node_id): Path<String>,
    axum::extract::Query(query): axum::extract::Query<RemoveQuery>,
) -> Result<(StatusCode, Json<pg_ha_core::MemberOpOk>), ApiError> {
    if pg_ha_core::membership::parse_node_id_hex(&node_id).is_none() {
        return Err(member_error(pg_ha_core::MemberOpError::new(
            pg_ha_core::MemberOpCode::InvalidRequest,
            "node_id must be 16 hexadecimal digits and not zero",
            json!({ "field": "node_id" }),
        )));
    }
    let name = query.name.unwrap_or_default();
    if name.is_empty() || name.chars().count() > 255 || name.chars().any(char::is_control) {
        return Err(member_error(pg_ha_core::MemberOpError::new(
            pg_ha_core::MemberOpCode::InvalidRequest,
            "name is required: the name of the node to remove (at most 255 characters)",
            json!({ "field": "name" }),
        )));
    }
    let Some(dcs) = state.app.dcs() else {
        return Err(ApiError::dcs_unavailable("DCS not available"));
    };
    let ok = dcs
        .member_remove(&node_id, &name)
        .await
        .map_err(member_error)?;
    let status = if ok.code == pg_ha_core::membership::OUTCOME_DRAINING
        || ok.code == pg_ha_core::membership::OUTCOME_FINISHING
    {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(ok)))
}
/// DELETE /membership/change — roll back an interrupted promote, or cancel a
/// removal that has not reached its point of no return.
pub(crate) async fn delete_membership_change(
    State(state): State<RouterState>,
) -> Result<Json<pg_ha_core::MemberOpOk>, ApiError> {
    let Some(dcs) = state.app.dcs() else {
        return Err(ApiError::dcs_unavailable("DCS not available"));
    };
    dcs.member_cancel().await.map(Json).map_err(member_error)
}
fn member_error(err: pg_ha_core::MemberOpError) -> ApiError {
    let status = StatusCode::from_u16(err.http_status()).unwrap_or(StatusCode::BAD_GATEWAY);
    ApiError::new(status, err.code.as_str(), err.message).with_details(err.details)
}
