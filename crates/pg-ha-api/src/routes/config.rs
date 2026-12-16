//! Configuration handlers for the router.

use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use serde_json::json;

use super::error::{ApiError, ApiJson};
use super::router_state::RouterState;
use pg_ha_core::dynamic_config::{
    GlobalConfig, check_lease_timing_change, patch_config, pg_parameter_rejection,
};

// ─────────────────── Config Endpoints ───────────────────

/// GET /config — Read dynamic configuration from DCS
pub(crate) async fn get_config(State(state): State<RouterState>) -> impl IntoResponse {
    let dcs = match state.app.dcs() {
        Some(dcs) => dcs.clone(),
        None => {
            return ApiError::dcs_unavailable("DCS not available").into_response();
        }
    };

    match dcs.get_config_value().await {
        Ok(Some(value)) => match serde_json::from_str::<GlobalConfig>(&value) {
            Ok(config) => (StatusCode::OK, Json(config_body(&config))).into_response(),
            Err(e) => ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "stored_config_invalid",
                format!("stored /config is invalid ({e}); fix it with PUT /config"),
            )
            .into_response(),
        },
        Ok(None) => (StatusCode::OK, Json(config_body(&GlobalConfig::default()))).into_response(),
        Err(e) => ApiError::dcs_unavailable(format!("Failed to read config from DCS: {e}"))
            .into_response(),
    }
}

/// The `/config` body: every known key is present, `null` when not set (the
/// same meaning as `null` in a PATCH, which removes the key). The keys are
/// the YAML configuration keys, so `ttl`, `loop_wait` and `retry_timeout`
/// stay in seconds. `postgresql.parameters` is user data and stays a map.
/// This is only the API rendering; the document stored in the DCS keeps its
/// own format.
fn config_body(c: &GlobalConfig) -> serde_json::Value {
    json!({
        "loop_wait": c.loop_wait,
        "ttl": c.ttl,
        "retry_timeout": c.retry_timeout,
        "maximum_lag_on_failover": c.maximum_lag_on_failover,
        "maximum_lag_on_syncnode": c.maximum_lag_on_syncnode,
        "synchronous_mode": c.synchronous_mode,
        "synchronous_mode_strict": c.synchronous_mode_strict,
        "synchronous_node_count": c.synchronous_node_count,
        "failsafe_mode": c.failsafe_mode,
        "pause": c.pause,
        "postgresql": c.postgresql.as_ref().map(|p| json!({"parameters": p.parameters})),
        "standby_cluster": c.standby_cluster.as_ref().map(|s| json!({
            "host": s.host,
            "port": s.port,
            "primary_slot_name": s.primary_slot_name,
            "restore_command": s.restore_command,
            "create_replica_methods": s.create_replica_methods,
        })),
    })
}

/// PUT /config — Full replacement of dynamic configuration
pub(crate) async fn put_config(
    State(state): State<RouterState>,
    ApiJson(body): ApiJson<serde_json::Value>,
) -> impl IntoResponse {
    let dcs = match state.app.dcs() {
        Some(dcs) => dcs.clone(),
        None => {
            return ApiError::dcs_unavailable("DCS not available").into_response();
        }
    };

    // Validate that the body can be parsed as a GlobalConfig
    let config: GlobalConfig = match serde_json::from_value(body.clone()) {
        Ok(c) => c,
        Err(e) => {
            return ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_config",
                format!("Invalid config: {e}"),
            )
            .into_response();
        }
    };

    // PUT replaces the whole document, so a stored document that does not
    // parse is no obstacle (it is how an operator repairs one). It only
    // serves as the "current" side of the lease timing check, where the
    // default configuration is the right stand-in.
    let current_config: GlobalConfig = match dcs.get_config_value().await {
        Ok(Some(value)) => serde_json::from_str(&value).unwrap_or_default(),
        Ok(None) => GlobalConfig::default(),
        Err(e) => {
            return ApiError::dcs_unavailable(format!("Failed to read current config: {e}"))
                .into_response();
        }
    };
    if let Some(rejected) = reject_lease_timing(&state, &current_config, &config) {
        return rejected;
    }
    if let Some(rejected) = reject_pg_parameters(&current_config, &config) {
        return rejected;
    }
    // Serialize and write to DCS
    let value = serde_json::to_string(&config).unwrap_or_default();
    match dcs.set_config_value(&value).await {
        Ok(true) => (StatusCode::OK, Json(config_body(&config))).into_response(),
        Ok(false) => ApiError::new(
            StatusCode::CONFLICT,
            "write_conflict",
            "Failed to write config to DCS",
        )
        .into_response(),
        Err(e) => ApiError::dcs_unavailable(format!("DCS write failed: {e}")).into_response(),
    }
}

/// PATCH /config — Partial update of dynamic configuration.
/// Keys set to null are removed from the configuration.
pub(crate) async fn patch_config_endpoint(
    State(state): State<RouterState>,
    ApiJson(body): ApiJson<serde_json::Value>,
) -> impl IntoResponse {
    let dcs = match state.app.dcs() {
        Some(dcs) => dcs.clone(),
        None => {
            return ApiError::dcs_unavailable("DCS not available").into_response();
        }
    };

    // Read current config from DCS. A stored document that does not parse is
    // NOT replaced by the defaults: patching on top of them would drop every
    // other stored key and silently switch synchronous replication off. The
    // operator repairs it with PUT /config.
    let current_config: GlobalConfig = match dcs.get_config_value().await {
        Ok(Some(value)) => match serde_json::from_str(&value) {
            Ok(c) => c,
            Err(e) => {
                return ApiError::new(
                    StatusCode::CONFLICT,
                    "stored_config_invalid",
                    format!("stored /config is invalid ({e}); fix it with PUT /config"),
                )
                .into_response();
            }
        },
        Ok(None) => GlobalConfig::default(),
        Err(e) => {
            return ApiError::dcs_unavailable(format!("Failed to read current config: {e}"))
                .into_response();
        }
    };

    // Apply patch
    let patched = match patch_config(&current_config, &body) {
        Ok(c) => c,
        Err(e) => {
            return ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_config",
                format!("Invalid patch: {e}"),
            )
            .into_response();
        }
    };

    if let Some(rejected) = reject_lease_timing(&state, &current_config, &patched) {
        return rejected;
    }
    if let Some(rejected) = reject_pg_parameters(&current_config, &patched) {
        return rejected;
    }
    // Write back to DCS
    let value = serde_json::to_string(&patched).unwrap_or_default();
    match dcs.set_config_value(&value).await {
        Ok(true) => (StatusCode::OK, Json(config_body(&patched))).into_response(),
        Ok(false) => ApiError::new(
            StatusCode::CONFLICT,
            "write_conflict",
            "Failed to write config to DCS",
        )
        .into_response(),
        Err(e) => ApiError::dcs_unavailable(format!("DCS write failed: {e}")).into_response(),
    }
}
/// 400 when the update adds or changes a `postgresql.parameters` entry that
/// pg-ha cannot apply (a name that is not a PostgreSQL setting name, or a
/// setting pg-ha manages itself). The update is not written.
fn reject_pg_parameters(
    current: &GlobalConfig,
    new: &GlobalConfig,
) -> Option<axum::response::Response> {
    let problem = pg_parameter_rejection(current, new)?;
    Some(
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "pg_parameter_rejected",
            format!("Rejected, configuration not changed: {problem}"),
        )
        .into_response(),
    )
}

/// 400 when the update changes `ttl` / `loop_wait` / `retry_timeout` to
/// values that break `ttl >= loop_wait + retry_timeout + safety_margin` on
/// this node. The update is not written.
fn reject_lease_timing(
    state: &RouterState,
    current: &GlobalConfig,
    new: &GlobalConfig,
) -> Option<axum::response::Response> {
    let base = state.app.lease_timing()?;
    let problem = check_lease_timing_change(current, new, base).err()?;
    Some(
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "lease_timing_rejected",
            format!("Rejected, configuration not changed: {problem}"),
        )
        .into_response(),
    )
}
