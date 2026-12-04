//! Dynamic Configuration Management
//!
//! Handles cluster-wide configuration stored in the DCS /config key.
//! Changes are detected each HA cycle and applied:
//! - HA parameters (loop_wait, ttl, etc.) apply immediately
//! - PG parameters that need only a reload are applied via pg_ctl reload
//! - PG parameters that need a restart set a pending_restart flag

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tracing::{info, warn};

use crate::config::LeaseTiming;
use crate::standby_cluster::StandbyClusterConfig;
use crate::synchronous_mode::SynchronousMode;

/// Dynamic cluster-wide configuration stored in DCS /config key.
///
/// This supplements the static YAML config with runtime-adjustable parameters.
/// All cluster members read this and apply changes each HA cycle.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GlobalConfig {
    /// HA loop interval in seconds
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loop_wait: Option<u64>,

    /// Leader lock TTL in seconds
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<u64>,

    /// Timeout for retrying DCS/PG operations in seconds
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_timeout: Option<u64>,

    /// Maximum replication lag (bytes) for failover candidates
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum_lag_on_failover: Option<u64>,

    /// Maximum replication lag (bytes) tolerated on a synchronous standby
    /// before it is excluded from the synchronous set.
    ///
    /// `None` = off: because `u64` cannot be negative there is no numeric
    /// "disable" sentinel, so `None` is the only off state. Units are bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum_lag_on_syncnode: Option<u64>,

    /// Synchronous replication mode: `"async"` (default), `"sync"` or
    /// `"quorum"`. Anything else is rejected when the document is parsed.
    /// An explicit `null` is rejected (it would silently mean `async`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::synchronous_mode::deserialize_present"
    )]
    pub synchronous_mode: Option<SynchronousMode>,

    /// Strict synchronous mode (no async fallback)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synchronous_mode_strict: Option<bool>,

    /// Number of synchronous standbys required
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synchronous_node_count: Option<u32>,

    /// Accepted for backward compatibility but ignored. Failsafe mode is not
    /// applicable under pg-ha's embedded RaftDcs (unreachable-consensus is
    /// handled by lease-expiry fencing, R19); see docs/invariants.md P3.
    /// Existing configs that set it keep parsing; the value has no effect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failsafe_mode: Option<bool>,

    /// Whether the cluster is paused
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause: Option<bool>,

    /// PostgreSQL parameters section
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub postgresql: Option<PostgresqlDynamicConfig>,

    /// Standby cluster configuration (when present, cluster operates in standby mode)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_cluster: Option<StandbyClusterConfig>,
}

/// Dynamic PostgreSQL parameter configuration
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PostgresqlDynamicConfig {
    /// PostgreSQL parameters (name -> value)
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub parameters: HashMap<String, String>,
}

/// Classification of how a PostgreSQL parameter change must be applied
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgParamClassification {
    /// Parameter can be applied with pg_ctl reload (SIGHUP)
    NeedsReload,
    /// Parameter requires a full PostgreSQL restart
    NeedsRestart,
}

/// Known PostgreSQL parameters that require a restart (postmaster context).
/// These cannot be changed without stopping and restarting PostgreSQL.
const RESTART_PARAMS: &[&str] = &[
    "shared_buffers",
    "max_connections",
    "max_prepared_transactions",
    "max_worker_processes",
    "max_wal_senders",
    "max_replication_slots",
    "wal_level",
    "wal_buffers",
    "max_locks_per_transaction",
    "max_pred_locks_per_transaction",
    "track_commit_timestamp",
    "shared_preload_libraries",
    "listen_addresses",
    "port",
    "superuser_reserved_connections",
    "unix_socket_directories",
    "huge_pages",
    "cluster_name",
    "bonjour",
    "bonjour_name",
    "ssl",
    "ssl_ca_file",
    "ssl_cert_file",
    "ssl_key_file",
    "ssl_crl_file",
    "password_encryption",
    "hot_standby",
    "max_files_per_process",
    "archive_mode",
    "restore_command",
    "recovery_target",
    "recovery_target_name",
    "recovery_target_time",
    "recovery_target_xid",
    "recovery_target_lsn",
    "recovery_target_inclusive",
    "recovery_target_timeline",
    "recovery_target_action",
    "primary_conninfo",
    "primary_slot_name",
];

/// Classify a PostgreSQL parameter as needing reload or restart.
pub fn classify_pg_param(name: &str) -> PgParamClassification {
    let lower = name.to_lowercase();
    if RESTART_PARAMS.iter().any(|&p| p == lower) {
        PgParamClassification::NeedsRestart
    } else {
        PgParamClassification::NeedsReload
    }
}

/// Detected changes between two GlobalConfig instances
#[derive(Debug, Clone, Default)]
pub struct ConfigChanges {
    /// HA-level parameters that changed (applied immediately)
    pub ha_params_changed: bool,

    /// PG parameters that only need a reload
    pub pg_reload_params: HashMap<String, String>,

    /// PG parameters that need a restart
    pub pg_restart_params: HashMap<String, String>,

    /// PG parameters that were removed
    pub pg_removed_params: Vec<String>,
}

impl ConfigChanges {
    /// Returns true if there are any changes
    pub fn has_changes(&self) -> bool {
        self.ha_params_changed
            || !self.pg_reload_params.is_empty()
            || !self.pg_restart_params.is_empty()
            || !self.pg_removed_params.is_empty()
    }

    /// Returns true if any PG parameter changes require a restart
    pub fn needs_restart(&self) -> bool {
        !self.pg_restart_params.is_empty()
    }

    /// Returns true if any PG parameter changes require only a reload
    pub fn needs_reload(&self) -> bool {
        !self.pg_reload_params.is_empty() || !self.pg_removed_params.is_empty()
    }
}

/// Compare old and new GlobalConfig and produce a ConfigChanges result.
pub fn detect_changes(old: &GlobalConfig, new: &GlobalConfig) -> ConfigChanges {
    let mut changes = ConfigChanges::default();

    // Check HA-level parameter changes
    if old.loop_wait != new.loop_wait
        || old.ttl != new.ttl
        || old.retry_timeout != new.retry_timeout
        || old.maximum_lag_on_failover != new.maximum_lag_on_failover
        || old.maximum_lag_on_syncnode != new.maximum_lag_on_syncnode
        || old.synchronous_mode != new.synchronous_mode
        || old.synchronous_mode_strict != new.synchronous_mode_strict
        || old.synchronous_node_count != new.synchronous_node_count
        || old.pause != new.pause
        || old.standby_cluster != new.standby_cluster
    {
        changes.ha_params_changed = true;
    }

    // Check PG parameter changes
    let old_params = old
        .postgresql
        .as_ref()
        .map(|p| &p.parameters)
        .cloned()
        .unwrap_or_default();
    let new_params = new
        .postgresql
        .as_ref()
        .map(|p| &p.parameters)
        .cloned()
        .unwrap_or_default();

    // Detect added or modified params
    for (name, new_val) in &new_params {
        let changed = match old_params.get(name) {
            Some(old_val) => old_val != new_val,
            None => true, // new param added
        };
        if changed {
            match classify_pg_param(name) {
                PgParamClassification::NeedsReload => {
                    changes
                        .pg_reload_params
                        .insert(name.clone(), new_val.clone());
                }
                PgParamClassification::NeedsRestart => {
                    changes
                        .pg_restart_params
                        .insert(name.clone(), new_val.clone());
                }
            }
        }
    }

    // Detect removed params
    for name in old_params.keys() {
        if !new_params.contains_key(name) {
            changes.pg_removed_params.push(name.clone());
        }
    }

    changes
}

/// Tracks the pending_restart state and last known global config.
#[derive(Debug, Clone)]
pub struct DynamicConfigState {
    /// Last known global config from DCS
    pub last_config: GlobalConfig,

    /// Whether a PG restart is pending (params changed that need restart)
    pub pending_restart: bool,

    /// Parameters that triggered the pending restart
    pub pending_restart_params: HashMap<String, String>,

    /// True once a valid `/config` (or a legitimately absent one) was seen.
    /// Without a baseline `last_config` is only the type default, not
    /// something the operator chose.
    pub has_baseline: bool,

    /// The stored `/config` that failed to parse, if it is still invalid.
    pub invalid: Option<InvalidConfig>,
    /// The last read of `/config` failed (a DCS error, not a parse error) and
    /// no valid configuration is known. Holds when it was last logged.
    read_error: Option<Instant>,
}

/// A stored `/config` that could not be parsed, and when it was last logged.
#[derive(Debug, Clone)]
pub struct InvalidConfig {
    pub reason: String,
    raw_fingerprint: u64,
    last_logged: Option<Instant>,
}

/// How often the same invalid `/config` is logged again.
pub const CONFIG_ERROR_LOG_INTERVAL: Duration = Duration::from_secs(60);

impl DynamicConfigState {
    pub fn new() -> Self {
        Self {
            last_config: GlobalConfig::default(),
            pending_restart: false,
            pending_restart_params: HashMap::new(),
            has_baseline: false,
            invalid: None,
            read_error: None,
        }
    }
    /// Record that reading `/config` failed. Returns true when the caller
    /// should log it now (the first time and every `CONFIG_ERROR_LOG_INTERVAL`)
    /// and only when there is no baseline: with a baseline `last_config` stays
    /// in force and nothing becomes unresolved, so this returns false and the
    /// caller keeps its per-cycle warning.
    pub fn note_read_error(&mut self, now: Instant) -> bool {
        if self.has_baseline {
            return false;
        }
        let log_now = self
            .read_error
            .is_none_or(|t| now.duration_since(t) >= CONFIG_ERROR_LOG_INTERVAL);
        if log_now {
            self.read_error = Some(now);
        }
        log_now
    }

    /// Record that the stored `/config` (`raw`) does not parse. Returns true
    /// when the caller should log it now: the first time, when the stored text
    /// changed, and every `CONFIG_ERROR_LOG_INTERVAL`. `last_config` is not
    /// touched, so the last valid configuration stays in force.
    pub fn note_invalid(&mut self, raw: &str, reason: String, now: Instant) -> bool {
        // The read itself worked.
        self.read_error = None;
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        raw.hash(&mut h);
        let fp = h.finish();
        let log_now = match &self.invalid {
            Some(i) if i.raw_fingerprint == fp => i
                .last_logged
                .is_none_or(|t| now.duration_since(t) >= CONFIG_ERROR_LOG_INTERVAL),
            _ => true,
        };
        let last_logged = if log_now {
            Some(now)
        } else {
            self.invalid.as_ref().and_then(|i| i.last_logged)
        };
        self.invalid = Some(InvalidConfig {
            reason,
            raw_fingerprint: fp,
            last_logged,
        });
        log_now
    }

    /// The stored `/config` is absent: that is the default (async) baseline.
    pub fn note_absent(&mut self) {
        self.has_baseline = true;
        self.invalid = None;
        self.read_error = None;
    }

    /// True when the stored `/config` is invalid or could not be read and no
    /// valid one was ever applied: nothing says whether synchronous
    /// replication is wanted. The defaults in `last_config` must not be used.
    pub fn sync_config_unresolved(&self) -> bool {
        !self.has_baseline && (self.invalid.is_some() || self.read_error.is_some())
    }

    /// Process a new config from DCS. Returns the detected changes.
    /// Caller is responsible for acting on the changes (reload PG, etc.)
    pub fn apply_new_config(&mut self, new_config: GlobalConfig) -> ConfigChanges {
        if self.invalid.take().is_some() {
            info!("stored /config is valid again; applying it");
        }
        self.read_error = None;
        self.has_baseline = true;
        let changes = detect_changes(&self.last_config, &new_config);

        if changes.has_changes() {
            info!("Dynamic configuration change detected");

            if changes.needs_restart() {
                warn!(
                    params = ?changes.pg_restart_params.keys().collect::<Vec<_>>(),
                    "PostgreSQL restart required for parameter changes — setting pending_restart"
                );
                self.pending_restart = true;
                self.pending_restart_params
                    .extend(changes.pg_restart_params.clone());
            }

            if changes.ha_params_changed {
                info!("HA parameters changed, applying immediately");
            }
        }

        self.last_config = new_config;
        changes
    }

    /// Clear the pending_restart flag (called after an explicit restart)
    pub fn clear_pending_restart(&mut self) {
        self.pending_restart = false;
        self.pending_restart_params.clear();
    }
}

impl Default for DynamicConfigState {
    fn default() -> Self {
        Self::new()
    }
}

/// Apply a partial update (PATCH semantics) to a GlobalConfig.
/// Keys set to null in the patch are removed from the config.
pub fn patch_config(
    base: &GlobalConfig,
    patch: &serde_json::Value,
) -> Result<GlobalConfig, String> {
    // `null` would delete the key below and silently mean `async`.
    if patch.get("synchronous_mode").is_some_and(|v| v.is_null()) {
        return Err(SynchronousMode::invalid("null"));
    }
    // Serialize base to a JSON Value
    let mut base_value =
        serde_json::to_value(base).map_err(|e| format!("Failed to serialize base config: {e}"))?;

    // Apply patch using recursive merge
    merge_json_patch(&mut base_value, patch);

    // Deserialize back to GlobalConfig
    serde_json::from_value(base_value).map_err(|e| format!("Invalid config after patch: {e}"))
}

impl GlobalConfig {
    /// The effective synchronous mode (`async` when the key is absent).
    pub fn sync_mode(&self) -> SynchronousMode {
        self.synchronous_mode.unwrap_or_default()
    }

    /// Lease timing with this configuration's `ttl`, `loop_wait` and
    /// `retry_timeout` over a node's static values (`base`).
    pub fn lease_timing(&self, base: LeaseTiming) -> LeaseTiming {
        LeaseTiming {
            ttl: self.ttl.unwrap_or(base.ttl),
            loop_wait: self.loop_wait.unwrap_or(base.loop_wait),
            retry_timeout: self.retry_timeout.unwrap_or(base.retry_timeout),
            safety_margin: base.safety_margin,
        }
    }
}

/// PATCH / PUT /config: when the update changes `ttl`, `loop_wait` or
/// `retry_timeout`, the result must satisfy
/// `ttl >= loop_wait + retry_timeout + safety_margin` on the node that
/// receives it (`base` = its static values). Err carries the reason; the
/// caller must not write the update.
pub fn check_lease_timing_change(
    current: &GlobalConfig,
    new: &GlobalConfig,
    base: LeaseTiming,
) -> Result<(), String> {
    if current.ttl == new.ttl
        && current.loop_wait == new.loop_wait
        && current.retry_timeout == new.retry_timeout
    {
        return Ok(());
    }
    match new.lease_timing(base).violation() {
        Some(problem) => Err(problem),
        None => Ok(()),
    }
}

/// Recursively merge a JSON patch into a base value.
/// Keys set to null in the patch are removed from the base.
fn merge_json_patch(base: &mut serde_json::Value, patch: &serde_json::Value) {
    if let (serde_json::Value::Object(base_map), serde_json::Value::Object(patch_map)) =
        (base, patch)
    {
        for (key, value) in patch_map {
            if value.is_null() {
                base_map.remove(key);
            } else if value.is_object() {
                // Recurse into nested objects
                let entry = base_map
                    .entry(key.clone())
                    .or_insert_with(|| serde_json::json!({}));
                merge_json_patch(entry, value);
            } else {
                base_map.insert(key.clone(), value.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests;
