//! pg-ha-api: REST API for health checks and cluster management
//!
//! Health checks, node and cluster status, and management over REST for pg-ha
//! and HAProxy-style load balancers.

pub mod routes;
pub mod state;

pub use routes::{AuthConfig, CommandSender, build_router, build_router_with_commands};
pub use state::AppState;
