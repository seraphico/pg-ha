//! Configuration parsing and validation
//!
//! Loads from YAML file with environment variable overrides (PG_HA_ prefix).
//! Supports --validate-config and --generate-sample-config CLI flags.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Log output format
#[derive(Default, Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

/// Raft RPC TLS configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftTlsConfig {
    /// Server certificate file path (PEM)
    pub cert: PathBuf,
    /// Server private key file path (PEM)
    pub key: PathBuf,
    /// CA certificate path for verifying peer certificates (required)
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
    /// Client certificate path for outbound connections (defaults to `cert`)
    #[serde(default)]
    pub client_cert: Option<PathBuf>,
    /// Client private key path for outbound connections (defaults to `key`)
    #[serde(default)]
    pub client_key: Option<PathBuf>,
    /// Removed: mTLS is always on when `raft.tls` is set. Kept only so old
    /// configs still parse. `false` is rejected by validation; `true` is a no-op.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_client_cert: Option<bool>,
}

impl RaftTlsConfig {
    /// Certificate and key this node presents on outbound Raft connections.
    /// Falls back to the server `cert`/`key` (one member cert per node).
    pub fn client_identity(&self) -> (&Path, &Path) {
        (
            self.client_cert.as_deref().unwrap_or(&self.cert),
            self.client_key.as_deref().unwrap_or(&self.key),
        )
    }
}

/// REST management API TLS configuration.
///
/// Mirrors [`RaftTlsConfig`]'s server-side field names so TLS is configured the
/// same way across the Raft RPC port and the REST API. `cert` + `key` together
/// enable HTTPS; adding `ca_cert` + `require_client_cert = true` enables mTLS.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestApiTlsConfig {
    /// Server certificate file path (PEM)
    pub cert: PathBuf,
    /// Server private key file path (PEM)
    pub key: PathBuf,
    /// CA certificate path for verifying client certificates (mTLS)
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
    /// Whether to require client certificates (server-side mTLS verification)
    #[serde(default)]
    pub require_client_cert: bool,
}

/// Graceful shutdown configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShutdownConfig {
    /// Connection drain timeout in seconds (default 30)
    #[serde(default = "default_drain_timeout")]
    pub drain_timeout_secs: u64,
}

impl Default for ShutdownConfig {
    fn default() -> Self {
        Self {
            drain_timeout_secs: 30,
        }
    }
}

fn default_drain_timeout() -> u64 {
    30
}

/// Top-level configuration for a pg-ha node
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Unique name of this node in the cluster
    pub name: String,

    /// Cluster scope/namespace
    pub scope: String,

    /// Namespace in DCS key path (default: "service")
    #[serde(default = "default_namespace")]
    pub namespace: String,

    /// HA loop interval in seconds
    #[serde(default = "default_loop_wait")]
    pub loop_wait: u64,

    /// TTL for leader lock in seconds
    #[serde(default = "default_ttl")]
    pub ttl: u64,

    /// Timeout for retrying DCS/PG operations in seconds
    #[serde(default = "default_retry_timeout")]
    pub retry_timeout: u64,

    /// PostgreSQL configuration
    pub postgresql: PostgresqlConfig,

    /// REST API configuration
    pub restapi: RestApiConfig,

    /// Raft DCS configuration
    pub raft: RaftConfig,
    /// Directory for pg-ha's own per-node files (rewind markers, the history
    /// generation, the operator override). Must be absolute, outside the
    /// PostgreSQL data directory and the Raft directory, owned by the user
    /// pg-ha runs as (mode 0700, set at startup). Default: `state` next to
    /// `raft.data_dir` (`/var/lib/pg-ha/state` when the Raft directory is
    /// `/var/lib/pg-ha/raft`). Use [`Config::state_dir`] for the effective
    /// value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<PathBuf>,

    /// Proxy configuration (replaces HAProxy)
    pub proxy: ProxyConfig,

    /// Watchdog configuration
    #[serde(default)]
    pub watchdog: WatchdogConfig,

    /// Node tags controlling HA behavior
    #[serde(default)]
    pub tags: Tags,

    /// Bootstrap configuration (used when initializing a new cluster)
    #[serde(default)]
    pub bootstrap: Option<BootstrapConfig>,

    /// Graceful shutdown configuration
    #[serde(default)]
    pub shutdown: ShutdownConfig,

    /// Log output format: "text" (default) or "json"
    #[serde(default)]
    pub log_format: LogFormat,
}

/// PostgreSQL instance configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresqlConfig {
    /// Path to PostgreSQL data directory
    pub data_dir: PathBuf,

    /// Path to directory containing pg_ctl, initdb, pg_basebackup, etc.
    pub bin_dir: PathBuf,

    /// Listen address for PostgreSQL
    #[serde(default = "default_pg_listen")]
    pub listen: String,

    /// Port for PostgreSQL
    #[serde(default = "default_pg_port")]
    pub port: u16,

    /// Superuser connection parameters
    pub superuser: ConnectionParams,

    /// Replication user connection parameters
    pub replication: ConnectionParams,

    /// When pg_rewind fails (or PostgreSQL does not start after it), delete the
    /// data directory and rebuild it with pg_basebackup. Off by default: the node
    /// is stopped and left to the operator (same name as Patroni's option).
    #[serde(default)]
    pub remove_data_directory_on_rewind_failure: bool,
    /// Seconds `pg_rewind` / `pg_basebackup` may write no output before pg-ha
    /// kills them and treats the run as failed. Not a total limit: a copy
    /// that keeps printing progress runs as long as it needs.
    #[serde(default = "default_tool_stall_timeout")]
    pub tool_stall_timeout: u64,
    /// Additional PostgreSQL parameters to set in postgresql.conf
    #[serde(default)]
    pub parameters: HashMap<String, String>,
}

/// Database connection parameters
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionParams {
    pub username: String,

    #[serde(default)]
    pub password: Option<String>,

    #[serde(default = "default_dbname")]
    pub dbname: String,
}

/// REST API server configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestApiConfig {
    /// Listen address
    #[serde(default = "default_api_listen")]
    pub listen: String,

    /// Listen port
    #[serde(default = "default_api_port")]
    pub port: u16,

    /// HTTP Basic Auth username (optional; must be set together with `password`)
    #[serde(default)]
    pub username: Option<String>,

    /// HTTP Basic Auth password (optional; must be set together with `username`)
    #[serde(default)]
    pub password: Option<String>,

    /// TLS configuration (if absent, plain HTTP is used, as today).
    ///
    /// Set `cert` + `key` to serve HTTPS; add `ca_cert` + `require_client_cert`
    /// to require client certificates (mTLS). Basic Auth credentials only
    /// travel safely once TLS is enabled.
    #[serde(default)]
    pub tls: Option<RestApiTlsConfig>,
}

/// Raft consensus configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftConfig {
    /// This node's Raft RPC address (host:port)
    pub self_addr: String,

    /// Other nodes' Raft RPC addresses
    pub partner_addrs: Vec<String>,

    /// Directory for Raft state persistence (logs, snapshots) and the node
    /// identity. Required (checked by `validate`); `Option` so that a missing
    /// value is reported by name instead of by serde.
    #[serde(default)]
    pub data_dir: Option<PathBuf>,

    /// Removed: node ids are generated at first start and stored in
    /// `<data_dir>/raft_log.wal`. Kept only so that a config that still sets it
    /// fails validation instead of being ignored.
    #[serde(default)]
    pub node_id: Option<u64>,

    /// TLS configuration (if absent, plain HTTP is used)
    #[serde(default)]
    pub tls: Option<RaftTlsConfig>,
    /// Allow Raft RPC over plaintext HTTP with no authentication. Only honored
    /// when `tls` is absent. Anyone who can reach the port can then write any
    /// DCS key, so use it for local development only.
    #[serde(default)]
    pub allow_insecure_raft: bool,
}

impl RaftConfig {
    /// Warning text to log at startup when Raft RPC runs unauthenticated.
    pub fn insecure_transport_warning(&self) -> Option<String> {
        if self.tls.is_none() && self.allow_insecure_raft {
            Some(format!(
                "raft.allow_insecure_raft is set and raft.tls is absent: Raft RPC on {} is \
                 plaintext and unauthenticated; any host that can reach it can modify the \
                 cluster state. Do not use outside local development.",
                self.self_addr
            ))
        } else {
            None
        }
    }
}

/// TCP proxy configuration (replaces HAProxy)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyConfig {
    /// Listen address for read-write traffic (routes to primary)
    #[serde(default = "default_proxy_listen")]
    pub rw_listen: String,

    /// Port for read-write traffic
    #[serde(default = "default_proxy_rw_port")]
    pub rw_port: u16,

    /// Listen address for read-only traffic (routes to replicas)
    #[serde(default = "default_proxy_listen")]
    pub ro_listen: String,

    /// Port for read-only traffic
    #[serde(default = "default_proxy_ro_port")]
    pub ro_port: u16,
}

/// Watchdog configuration for split-brain prevention
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchdogConfig {
    /// Watchdog mode: off, automatic, required
    #[serde(default = "default_watchdog_mode")]
    pub mode: WatchdogMode,

    /// Path to watchdog device
    #[serde(default = "default_watchdog_device")]
    pub device: String,

    /// Safety margin in seconds (watchdog fires before TTL expires)
    #[serde(default = "default_watchdog_safety_margin")]
    pub safety_margin: u64,
}

impl Default for WatchdogConfig {
    fn default() -> Self {
        Self {
            mode: WatchdogMode::Off,
            device: default_watchdog_device(),
            safety_margin: default_watchdog_safety_margin(),
        }
    }
}

/// Watchdog operating mode
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WatchdogMode {
    Off,
    Automatic,
    Required,
}

/// The timing values the leader lease depends on, in seconds.
///
/// A primary that cannot renew the leader lock must stop PostgreSQL
/// `ttl - safety_margin` seconds after its last renewal began. A healthy
/// primary must fit one HA cycle (`loop_wait`) plus one bounded DCS write
/// (`retry_timeout`) into that time, hence
/// `ttl >= loop_wait + retry_timeout + safety_margin`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseTiming {
    pub ttl: u64,
    pub loop_wait: u64,
    pub retry_timeout: u64,
    /// `watchdog.safety_margin`
    pub safety_margin: u64,
}

impl LeaseTiming {
    /// Why these values are not allowed, or None when they are.
    pub fn violation(&self) -> Option<String> {
        if self.retry_timeout == 0 {
            return Some("retry_timeout must be at least 1 second".into());
        }
        let required = self
            .loop_wait
            .saturating_add(self.retry_timeout)
            .saturating_add(self.safety_margin);
        (self.ttl < required).then(|| {
            format!(
                "ttl ({}) must be >= loop_wait ({}) + retry_timeout ({}) + watchdog.safety_margin ({}) = {required}: \
                 a primary that cannot renew the leader lock stops PostgreSQL ttl - safety_margin seconds \
                 after its last renewal began, and one HA cycle plus one DCS write must fit in that time",
                self.ttl, self.loop_wait, self.retry_timeout, self.safety_margin
            )
        })
    }

    /// `violation` as a configuration error.
    pub fn check(&self) -> crate::Result<()> {
        match self.violation() {
            Some(problem) => Err(crate::Error::Config(problem)),
            None => Ok(()),
        }
    }
}

/// Node tags that influence HA behavior
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tags {
    /// If true, this node will never be promoted to primary
    #[serde(default)]
    pub nofailover: bool,

    /// If true, this node won't receive read traffic from the proxy
    #[serde(default)]
    pub noloadbalance: bool,

    /// If true, this node cannot be used as a clone source
    #[serde(default)]
    pub noclone: bool,

    /// If true, this node should not participate in sync replication
    #[serde(default)]
    pub nosync: bool,

    /// If true, use WAL file-based recovery instead of streaming
    #[serde(default)]
    pub nostream: bool,

    /// If true, this node is preferred as a clone source
    #[serde(default)]
    pub clonefrom: bool,

    /// Replicate from this named node instead of primary (cascading)
    #[serde(default)]
    pub replicatefrom: Option<String>,

    /// Failover priority (higher = preferred, 0 = nofailover equivalent)
    #[serde(default = "default_failover_priority")]
    pub failover_priority: u32,

    /// Synchronous replication priority (higher = preferred)
    #[serde(default)]
    pub sync_priority: u32,
}

impl Tags {
    /// The tags as the key/value map a member record carries
    /// (`Member.tags`): what `touch_member` publishes to the DCS and what the
    /// REST API reports for this node.
    pub fn to_member_tags(&self) -> std::collections::HashMap<String, serde_json::Value> {
        match serde_json::to_value(self) {
            Ok(serde_json::Value::Object(map)) => map.into_iter().collect(),
            // `Tags` is a plain struct of bools, integers and an optional
            // string: it always serializes to an object.
            _ => Default::default(),
        }
    }
}

impl Default for Tags {
    fn default() -> Self {
        Self {
            nofailover: false,
            noloadbalance: false,
            noclone: false,
            nosync: false,
            nostream: false,
            clonefrom: false,
            replicatefrom: None,
            failover_priority: 1,
            sync_priority: 0,
        }
    }
}

/// Bootstrap configuration for new cluster initialization
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapConfig {
    /// initdb options (encoding, locale, data-checksums, wal-segsize, etc.)
    #[serde(default)]
    pub initdb: Vec<InitdbOption>,

    /// Dynamic configuration to set on first bootstrap (written to DCS /config key)
    #[serde(default)]
    pub dcs: HashMap<String, serde_json::Value>,

    /// Removed setting, kept only so an old configuration still parses and
    /// validation can reject it with a clear message. It was never executed.
    #[serde(default)]
    pub post_init: Vec<String>,

    /// Custom bootstrap command (alternative to initdb).
    /// When set, this command is executed instead of initdb.
    /// The PGDATA environment variable is set to the data directory path.
    #[serde(default)]
    pub custom_command: Option<String>,

    /// SQL statements to execute after successful bootstrap and PostgreSQL start.
    /// These are run once during initial cluster creation (e.g., CREATE USER, CREATE DATABASE).
    #[serde(default)]
    pub post_bootstrap_sql: Vec<String>,
}

/// A single initdb option (e.g., "--encoding=UTF8" or "--data-checksums")
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum InitdbOption {
    /// Key-value option like encoding: UTF8
    KeyValue(HashMap<String, String>),
    /// Flag option like "data-checksums"
    Flag(String),
}

// ──────────────────────────────── Defaults ────────────────────────────────

fn default_namespace() -> String {
    "service".to_string()
}

fn default_loop_wait() -> u64 {
    10
}

fn default_ttl() -> u64 {
    30
}

fn default_retry_timeout() -> u64 {
    10
}

fn default_tool_stall_timeout() -> u64 {
    600
}
fn default_pg_listen() -> String {
    "0.0.0.0".to_string()
}

fn default_pg_port() -> u16 {
    5432
}

fn default_dbname() -> String {
    "postgres".to_string()
}

fn default_api_listen() -> String {
    "0.0.0.0".to_string()
}

fn default_api_port() -> u16 {
    8008
}

fn default_proxy_listen() -> String {
    "0.0.0.0".to_string()
}

fn default_proxy_rw_port() -> u16 {
    6432
}

fn default_proxy_ro_port() -> u16 {
    6433
}

fn default_watchdog_mode() -> WatchdogMode {
    WatchdogMode::Off
}

fn default_watchdog_device() -> String {
    "/dev/watchdog".to_string()
}

fn default_watchdog_safety_margin() -> u64 {
    5
}

fn default_failover_priority() -> u32 {
    1
}

// ──────────────────────────────── Implementation ────────────────────────────────

/// Environment variable prefix for configuration overrides
const ENV_PREFIX: &str = "PG_HA_";
/// Directory name of the default state directory, next to `raft.data_dir`.
const DEFAULT_STATE_DIR_NAME: &str = "state";

impl Config {
    /// Load configuration from a YAML file
    pub fn from_file(path: &Path) -> crate::Result<Self> {
        let content = std::fs::read_to_string(path).map_err(|e| {
            crate::Error::Config(format!(
                "Cannot read config file '{}': {}",
                path.display(),
                e
            ))
        })?;
        Self::from_yaml(&content)
    }

    /// Parse configuration from a YAML string
    pub fn from_yaml(yaml: &str) -> crate::Result<Self> {
        let config: Self = serde_yaml::from_str(yaml)
            .map_err(|e| crate::Error::Config(format!("Invalid YAML: {e}")))?;
        config.validate()?;
        Ok(config)
    }

    /// Apply environment variable overrides with PG_HA_ prefix.
    ///
    /// Convention: PG_HA_NAME, PG_HA_SCOPE, PG_HA_POSTGRESQL__PORT, etc.
    /// Double underscore (__) separates nested levels.
    pub fn apply_env_overrides(&mut self) {
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}NAME")) {
            self.name = val;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}SCOPE")) {
            self.scope = val;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}LOOP_WAIT"))
            && let Ok(v) = val.parse()
        {
            self.loop_wait = v;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}TTL"))
            && let Ok(v) = val.parse()
        {
            self.ttl = v;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}RETRY_TIMEOUT"))
            && let Ok(v) = val.parse()
        {
            self.retry_timeout = v;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}POSTGRESQL__PORT"))
            && let Ok(v) = val.parse()
        {
            self.postgresql.port = v;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}POSTGRESQL__LISTEN")) {
            self.postgresql.listen = val;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}RESTAPI__PORT"))
            && let Ok(v) = val.parse()
        {
            self.restapi.port = v;
        }
        if let Ok(val) = std::env::var(format!("{ENV_PREFIX}RAFT__SELF_ADDR")) {
            self.raft.self_addr = val;
        }
    }

    /// Validate configuration values
    pub fn validate(&self) -> crate::Result<()> {
        if self.name.is_empty() {
            return Err(crate::Error::Config(
                "'name' is required and cannot be empty".into(),
            ));
        }
        if self.scope.is_empty() {
            return Err(crate::Error::Config(
                "'scope' is required and cannot be empty".into(),
            ));
        }
        if self.ttl <= self.loop_wait {
            return Err(crate::Error::Config(format!(
                "ttl ({}) must be greater than loop_wait ({})",
                self.ttl, self.loop_wait
            )));
        }
        if self.postgresql.tool_stall_timeout == 0 {
            return Err(crate::Error::Config(
                "postgresql.tool_stall_timeout must be at least 1 second".into(),
            ));
        }
        self.lease_timing().check()?;
        if self.restapi.username.is_some() != self.restapi.password.is_some() {
            return Err(crate::Error::Config(
                "restapi.username and restapi.password must be set together: with only one of \
                 them the REST API would run without authentication. Set both, or neither to \
                 leave the API open"
                    .into(),
            ));
        }
        if let Some(bootstrap) = &self.bootstrap {
            if !bootstrap.post_init.is_empty() {
                return Err(crate::Error::Config(
                    "bootstrap.post_init is not supported: it was never executed. Use \
                     bootstrap.post_bootstrap_sql (SQL statements run once after the first \
                     bootstrap) and remove post_init from the configuration"
                        .into(),
                ));
            }
            // bootstrap.dcs becomes the dynamic /config, which overrides these.
            let dcs_value = |key: &str| bootstrap.dcs.get(key).and_then(|v| v.as_u64());
            let initial = LeaseTiming {
                ttl: dcs_value("ttl").unwrap_or(self.ttl),
                loop_wait: dcs_value("loop_wait").unwrap_or(self.loop_wait),
                retry_timeout: dcs_value("retry_timeout").unwrap_or(self.retry_timeout),
                safety_margin: self.watchdog.safety_margin,
            };
            if let Some(problem) = initial.violation() {
                return Err(crate::Error::Config(format!("bootstrap.dcs: {problem}")));
            }
            // The whole block is written to /config, and the HA loop rejects a
            // /config that does not parse as a whole. Refuse to start rather
            // than ship a document every node will refuse (for example an old
            // `synchronous_mode: true`).
            let as_object: serde_json::Map<String, serde_json::Value> = bootstrap
                .dcs
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            if let Err(e) = serde_json::from_value::<crate::dynamic_config::GlobalConfig>(
                serde_json::Value::Object(as_object),
            ) {
                return Err(crate::Error::Config(format!("bootstrap.dcs: {e}")));
            }
        }
        if self.raft.self_addr.is_empty() {
            return Err(crate::Error::Config("raft.self_addr is required".into()));
        }
        if self.raft.node_id.is_some() {
            return Err(crate::Error::Config(
                "raft.node_id is no longer supported: node ids are generated at first start and \
                 stored in <raft.data_dir>/raft_log.wal. Remove it from the configuration"
                    .into(),
            ));
        }
        if self.raft.data_dir.is_none() {
            return Err(crate::Error::Config(
                "raft.data_dir is required: the node id and the Raft state are stored there".into(),
            ));
        }
        self.check_state_dir()?;
        if self.raft.partner_addrs.is_empty() {
            return Err(crate::Error::Config(
                "raft.partner_addrs must contain at least one peer address".into(),
            ));
        }
        if self.raft.partner_addrs.contains(&self.raft.self_addr) {
            return Err(crate::Error::Config(format!(
                "raft.partner_addrs must not contain raft.self_addr ({}): list only the other nodes",
                self.raft.self_addr
            )));
        }
        match &self.raft.tls {
            None if !self.raft.allow_insecure_raft => {
                return Err(crate::Error::Config(
                    "raft.tls is required: the Raft RPC port must use mutual TLS. Configure \
                     raft.tls (cert, key, ca_cert), or set raft.allow_insecure_raft: true \
                     for local development only"
                        .into(),
                ));
            }
            None => {}
            Some(tls) => {
                if tls.ca_cert.is_none() {
                    return Err(crate::Error::Config(
                        "raft.tls.ca_cert is required to verify peer certificates".into(),
                    ));
                }
                if tls.require_client_cert == Some(false) {
                    return Err(crate::Error::Config(
                        "raft.tls.require_client_cert: false is no longer supported; mutual \
                         TLS is mandatory for the Raft RPC port. Remove the option"
                            .into(),
                    ));
                }
                if tls.client_cert.is_some() != tls.client_key.is_some() {
                    return Err(crate::Error::Config(
                        "raft.tls.client_cert and raft.tls.client_key must be set together".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// The effective state directory: `state_dir` when set, otherwise `state`
    /// in the parent of `raft.data_dir`. A relative result (no `state_dir`
    /// and a Raft directory without a parent) is rejected by `validate`.
    pub fn state_dir(&self) -> PathBuf {
        if let Some(dir) = &self.state_dir {
            return dir.clone();
        }
        let raft_dir = self.raft.data_dir.as_deref().unwrap_or(Path::new(""));
        raft_dir
            .parent()
            .unwrap_or(Path::new(""))
            .join(DEFAULT_STATE_DIR_NAME)
    }
    /// The state directory must be absolute and must not overlap the
    /// PostgreSQL data directory (pg-ha's files must not touch the database,
    /// and a wipe of one must not take the other) or the Raft directory (Raft
    /// refuses a directory that holds foreign state).
    fn check_state_dir(&self) -> crate::Result<()> {
        let dir = self.state_dir();
        let source = if self.state_dir.is_some() {
            "state_dir"
        } else {
            "the default state_dir (the directory 'state' next to raft.data_dir; set state_dir to choose another)"
        };
        if !dir.is_absolute() {
            return Err(crate::Error::Config(format!(
                "{source} {} must be an absolute path",
                dir.display()
            )));
        }
        let overlaps = |other: &Path| dir.starts_with(other) || other.starts_with(&dir);
        if overlaps(&self.postgresql.data_dir) {
            return Err(crate::Error::Config(format!(
                "{source} {} must not be inside or contain postgresql.data_dir {}: pg-ha's own \
                 files must stay out of the database directory",
                dir.display(),
                self.postgresql.data_dir.display()
            )));
        }
        if let Some(raft_dir) = &self.raft.data_dir
            && overlaps(raft_dir)
        {
            return Err(crate::Error::Config(format!(
                "{source} {} must not be inside, equal to or contain raft.data_dir {}",
                dir.display(),
                raft_dir.display()
            )));
        }
        Ok(())
    }
    /// The static values the leader lease depends on.
    pub fn lease_timing(&self) -> LeaseTiming {
        LeaseTiming {
            ttl: self.ttl,
            loop_wait: self.loop_wait,
            retry_timeout: self.retry_timeout,
            safety_margin: self.watchdog.safety_margin,
        }
    }

    /// Generate a sample configuration YAML string
    pub fn sample() -> String {
        let sample = Self {
            name: "node1".to_string(),
            scope: "pg-cluster".to_string(),
            namespace: "service".to_string(),
            loop_wait: 10,
            ttl: 30,
            retry_timeout: 10,
            postgresql: PostgresqlConfig {
                data_dir: PathBuf::from("/var/lib/postgresql/16/data"),
                bin_dir: PathBuf::from("/usr/lib/postgresql/16/bin"),
                listen: "0.0.0.0".to_string(),
                port: 5432,
                superuser: ConnectionParams {
                    username: "postgres".to_string(),
                    password: Some("secret".to_string()),
                    dbname: "postgres".to_string(),
                },
                replication: ConnectionParams {
                    username: "replicator".to_string(),
                    password: Some("secret".to_string()),
                    dbname: "postgres".to_string(),
                },
                remove_data_directory_on_rewind_failure: false,
                tool_stall_timeout: default_tool_stall_timeout(),
                parameters: HashMap::from([
                    ("max_connections".to_string(), "100".to_string()),
                    ("wal_level".to_string(), "replica".to_string()),
                    ("max_wal_senders".to_string(), "10".to_string()),
                    ("max_replication_slots".to_string(), "10".to_string()),
                    ("hot_standby".to_string(), "on".to_string()),
                ]),
            },
            restapi: RestApiConfig {
                listen: "0.0.0.0".to_string(),
                port: 8008,
                username: None,
                password: None,
                tls: None,
            },
            raft: RaftConfig {
                self_addr: "node1:2380".to_string(),
                partner_addrs: vec!["node2:2380".to_string(), "node3:2380".to_string()],
                data_dir: Some(PathBuf::from("/var/lib/pg-ha/raft")),
                node_id: None,
                tls: Some(RaftTlsConfig {
                    cert: PathBuf::from("/etc/pg-ha/tls/server.crt"),
                    key: PathBuf::from("/etc/pg-ha/tls/server.key"),
                    ca_cert: Some(PathBuf::from("/etc/pg-ha/tls/ca.crt")),
                    client_cert: None,
                    client_key: None,
                    require_client_cert: None,
                }),
                allow_insecure_raft: false,
            },
            state_dir: None,
            proxy: ProxyConfig {
                rw_listen: "0.0.0.0".to_string(),
                rw_port: 6432,
                ro_listen: "0.0.0.0".to_string(),
                ro_port: 6433,
            },
            watchdog: WatchdogConfig {
                mode: WatchdogMode::Off,
                device: "/dev/watchdog".to_string(),
                safety_margin: 5,
            },
            tags: Tags::default(),
            bootstrap: Some(BootstrapConfig {
                initdb: vec![
                    InitdbOption::Flag("data-checksums".to_string()),
                    InitdbOption::KeyValue(HashMap::from([(
                        "encoding".to_string(),
                        "UTF8".to_string(),
                    )])),
                ],
                dcs: HashMap::from([
                    ("loop_wait".into(), serde_json::json!(10)),
                    ("ttl".into(), serde_json::json!(30)),
                    ("maximum_lag_on_failover".into(), serde_json::json!(1048576)),
                ]),
                post_init: vec![],
                custom_command: None,
                post_bootstrap_sql: vec![],
            }),
            shutdown: ShutdownConfig::default(),
            log_format: LogFormat::default(),
        };
        serde_yaml::to_string(&sample).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
