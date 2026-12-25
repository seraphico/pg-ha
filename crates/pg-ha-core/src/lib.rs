//! pg-ha-core: Core HA logic for PostgreSQL High Availability
//!
//! This crate provides:
//! - Configuration parsing and validation
//! - Cluster state types (Cluster, Leader, Member, SyncState, etc.)
//! - DCS adapter trait (implemented by pg-ha-dcs)
//! - HA decision engine (the loop that manages failover/promotion)
//! - PostgreSQL lifecycle management (start/stop/promote/rewind)
//! - Watchdog integration
//! - Synchronous replication management

/// This pg-ha build's version (every node of a cluster must run the same).
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub mod bootstrap;
pub mod cascading;
pub mod cluster;
pub mod commands;
pub mod config;
pub mod dcs;
pub mod dynamic_config;
pub mod error;
pub mod ha;
pub mod history;
pub mod live_wal;
pub mod membership;
// Not used yet: the callers move over in the following commits.
#[allow(dead_code)]
pub mod node_state;
pub mod peer_http;
pub(crate) mod pg_conn;
pub mod postgresql;
pub mod quorum;
pub mod restart_plan;
pub mod restart_planning;
pub mod rolling_restart;
pub mod standby_cluster;
pub(crate) mod standby_config;
pub mod sync;
pub mod sync_value;
pub mod synchronous_mode;
pub(crate) mod timeline_files;
pub mod watchdog;

pub use bootstrap::{Bootstrap, BootstrapResult};
pub use cascading::{CascadeManager, CascadeNode};
pub use cluster::{
    Cluster, ClusterConfig, Failover, Leader, Member, MemberRole, MemberState, SyncKind, SyncState,
};
pub use commands::{CommandResponse, CommandStatus, ManagementCommand};
pub use config::Config;
pub use dcs::{DcsAdapter, NodeIdentityInfo};
pub use dynamic_config::{
    ConfigChanges, DynamicConfigState, GlobalConfig, PgParamClassification,
    PostgresqlDynamicConfig, classify_pg_param, detect_changes, patch_config,
};
pub use error::{Error, Result};
pub use ha::{ApiSnapshot, CommandSender, CycleResult, Ha, ShutdownOutcome, StatePublisher};
pub use history::{History, HistoryEntry, HistoryEventType};
pub use live_wal::{LiveWalProbe, VoteFencer};
pub use membership::{
    AddMemberRequest, MemberOpCode, MemberOpError, MemberOpOk, MembershipNode, MembershipView,
};
pub use postgresql::{PgLiveWalProbe, PgState, Postgresql, WalStatus, format_lsn, parse_lsn};
pub use standby_cluster::{StandbyCluster, StandbyClusterConfig};
pub use synchronous_mode::SynchronousMode;
pub use watchdog::Watchdog;
