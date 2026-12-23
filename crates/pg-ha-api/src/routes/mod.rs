//! REST API routes for health checks and management.

use axum::{
    Router,
    routing::{delete, get, post},
};

use crate::state::AppState;

mod auth;
mod config;
mod error;
mod fmt;
mod health;
mod management;
mod observability;
mod router_state;

use auth::basic_auth_middleware;
use config::{get_config, patch_config_endpoint, put_config};
use health::{
    get_cluster, health_async, health_check, health_primary, health_replica, health_standby_leader,
    health_sync, liveness, node_status, vote_endpoint, wal_endpoint,
};
use management::{
    delete_member, delete_membership_change, delete_recovery, delete_switchover, get_recovery,
    post_cluster_restart, post_failover, post_member, post_member_promote, post_recovery,
    post_reinitialize, post_restart, post_switchover,
};
use observability::{get_history, get_metrics};
use router_state::RouterState;
pub use router_state::{AuthConfig, CommandSender};

/// Build the full API router (without command channel, for tests)
pub fn build_router(state: AppState) -> Router {
    build_router_with_commands(
        state,
        None,
        AuthConfig {
            username: None,
            password: None,
        },
    )
}

/// Build the full API router with command channel and auth config
pub fn build_router_with_commands(
    state: AppState,
    cmd_tx: Option<CommandSender>,
    auth: AuthConfig,
) -> Router {
    let router_state = RouterState {
        app: state,
        cmd_tx,
        auth,
    };

    // Health check endpoints (open, no auth) — used by load balancers
    let health_routes = Router::new()
        .route("/primary", get(health_primary))
        .route("/", get(health_primary))
        .route("/read-write", get(health_primary))
        .route("/replica", get(health_replica))
        .route("/health", get(health_check))
        .route("/liveness", get(liveness))
        .route("/standby-leader", get(health_standby_leader))
        .route("/synchronous", get(health_sync))
        .route("/sync", get(health_sync))
        .route("/asynchronous", get(health_async))
        .route("/async", get(health_async))
        .route("/node", get(node_status))
        .route("/cluster", get(get_cluster))
        .route("/metrics", get(get_metrics))
        .route("/history", get(get_history))
        .route("/wal", get(wal_endpoint));

    // Management endpoints (protected by Basic Auth if configured)
    let mgmt_routes = Router::new()
        .route(
            "/switchover",
            post(post_switchover).delete(delete_switchover),
        )
        .route("/failover", post(post_failover))
        .route("/vote", post(vote_endpoint))
        .route("/member", post(post_member))
        .route("/member/{node_id}/promote", post(post_member_promote))
        .route("/member/{node_id}", delete(delete_member))
        .route("/membership/change", delete(delete_membership_change))
        .route("/restart", post(post_restart))
        .route("/cluster/restart", post(post_cluster_restart))
        .route("/reinitialize", post(post_reinitialize))
        .route(
            "/recovery",
            get(get_recovery)
                .post(post_recovery)
                .delete(delete_recovery),
        )
        .route(
            "/config",
            get(get_config).put(put_config).patch(patch_config_endpoint),
        )
        .layer(axum::middleware::from_fn_with_state(
            router_state.clone(),
            basic_auth_middleware,
        ));

    health_routes
        .merge(mgmt_routes)
        .fallback(error::not_found)
        .method_not_allowed_fallback(error::method_not_allowed)
        .with_state(router_state)
}

#[cfg(test)]
mod tests;
