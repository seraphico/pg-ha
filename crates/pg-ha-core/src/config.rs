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

    /// HTTP Basic Auth username (optional, if set enables auth)
    #[serde(default)]
    pub username: Option<String>,

    /// HTTP Basic Auth password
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

    /// Post-init SQL scripts to execute (legacy field, same as post_bootstrap_sql)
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
        self.lease_timing().check()?;
        if let Some(bootstrap) = &self.bootstrap {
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
mod tests {
    use super::*;

    const MINIMAL_YAML: &str = r#"
name: node1
scope: my-cluster
postgresql:
  data_dir: /tmp/pgdata
  bin_dir: /usr/bin
  superuser:
    username: postgres
  replication:
    username: replicator
restapi:
  listen: "0.0.0.0"
  port: 8008
raft:
  self_addr: "127.0.0.1:2380"
  data_dir: /tmp/pg-ha-raft
  allow_insecure_raft: true
  partner_addrs:
    - "127.0.0.2:2380"
    - "127.0.0.3:2380"
proxy:
  rw_listen: "0.0.0.0"
  rw_port: 6432
  ro_listen: "0.0.0.0"
  ro_port: 6433
"#;

    #[test]
    fn test_parse_minimal_config() {
        let config = Config::from_yaml(MINIMAL_YAML).unwrap();
        assert_eq!(config.name, "node1");
        assert_eq!(config.scope, "my-cluster");
        assert_eq!(config.loop_wait, 10); // default
        assert_eq!(config.ttl, 30); // default
        assert_eq!(config.postgresql.port, 5432); // default
        assert_eq!(config.raft.partner_addrs.len(), 2);
    }

    #[test]
    fn test_validation_empty_name() {
        let yaml = MINIMAL_YAML.replace("name: node1", "name: \"\"");
        let result = Config::from_yaml(&yaml);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("name"));
    }

    #[test]
    fn test_validation_ttl_must_exceed_loop_wait() {
        let yaml = format!("{MINIMAL_YAML}\nttl: 5\nloop_wait: 10");
        let result = Config::from_yaml(&yaml);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("ttl"));
    }

    /// R19: refuse to start when ttl < loop_wait + retry_timeout +
    /// safety_margin; the error names the four values and the inequality.
    #[test]
    fn test_validation_rejects_ttl_below_lease_requirement() {
        // 20 < 10 + 6 + 5 = 21
        let yaml = format!("{MINIMAL_YAML}\nttl: 20\nloop_wait: 10\nretry_timeout: 6");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        for part in [
            "ttl (20)",
            "loop_wait (10)",
            "retry_timeout (6)",
            "watchdog.safety_margin (5)",
            ">= loop_wait",
            "= 21",
        ] {
            assert!(err.contains(part), "missing {part:?} in: {err}");
        }

        // The margin is part of the sum: 21 passes with 5, fails with 6.
        let yaml = format!("{MINIMAL_YAML}\nttl: 21\nloop_wait: 10\nretry_timeout: 6");
        assert!(Config::from_yaml(&yaml).is_ok());
        let yaml = format!(
            "{MINIMAL_YAML}\nttl: 21\nloop_wait: 10\nretry_timeout: 6\nwatchdog:\n  safety_margin: 6"
        );
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("watchdog.safety_margin (6)"), "{err}");
    }

    #[test]
    fn test_validation_rejects_zero_retry_timeout() {
        let yaml = format!("{MINIMAL_YAML}\nretry_timeout: 0");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("retry_timeout"), "{err}");
    }

    /// Environment overrides are validated again at startup (src/main.rs).
    #[test]
    fn test_validation_after_env_style_override() {
        let mut config = Config::from_yaml(MINIMAL_YAML).unwrap();
        config.ttl = 24; // 24 < 10 + 10 + 5
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("ttl (24)"), "{err}");
    }

    #[test]
    fn test_validation_rejects_bootstrap_dcs_below_lease_requirement() {
        let yaml = format!(
            "{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    ttl: 15\n    loop_wait: 5\n    retry_timeout: 6"
        );
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("bootstrap.dcs"), "{err}");
        assert!(err.contains("ttl (15)"), "{err}");
        // Missing keys fall back to the top-level values (here 10 / 10 / 5).
        let yaml = format!("{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    ttl: 25");
        assert!(Config::from_yaml(&yaml).is_ok());
    }

    fn bootstrap_yaml(value: &str) -> String {
        format!("{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    synchronous_mode: {value}")
    }

    #[test]
    fn test_bootstrap_dcs_synchronous_mode_accepts_the_three_strings() {
        for v in ["async", "sync", "quorum", "\"quorum\""] {
            assert!(Config::from_yaml(&bootstrap_yaml(v)).is_ok(), "{v}");
        }
        let yaml = format!("{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    ttl: 25");
        assert!(Config::from_yaml(&yaml).is_ok());
    }

    #[test]
    fn test_bootstrap_dcs_synchronous_mode_rejects_everything_else() {
        for v in [
            "true",
            "false",
            "on",
            "off",
            "yes",
            "Sync",
            "QUORUM",
            "Async",
            "\"\"",
            "\" sync\"",
            "1",
            "0",
            "[]",
            "null",
            "~",
            "",
        ] {
            let err = Config::from_yaml(&bootstrap_yaml(v))
                .expect_err(&format!("synchronous_mode: {v} must be rejected"))
                .to_string();
            assert!(err.contains("bootstrap.dcs"), "{v}: {err}");
            assert!(
                err.contains(r#"expected one of "async", "sync", "quorum" (lowercase)"#),
                "{v}: {err}"
            );
        }
    }

    /// The defaults and the docker / test configs satisfy the constraint.
    #[test]
    fn test_shipped_timings_satisfy_lease_requirement() {
        let defaults = Config::from_yaml(MINIMAL_YAML).unwrap().lease_timing();
        assert_eq!(
            defaults,
            LeaseTiming {
                ttl: 30,
                loop_wait: 10,
                retry_timeout: 10,
                safety_margin: 5
            }
        );
        assert!(defaults.violation().is_none());
        // docker/entrypoint.sh and test-config.yml: 15 >= 5 + 5 + 5
        let docker = LeaseTiming {
            ttl: 15,
            loop_wait: 5,
            retry_timeout: 5,
            safety_margin: 5,
        };
        assert!(docker.violation().is_none());
        assert!(
            serde_yaml::from_str::<Config>(&Config::sample())
                .unwrap()
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn test_validation_rejects_raft_node_id() {
        let yaml = MINIMAL_YAML.replace(
            "  data_dir: /tmp/pg-ha-raft\n",
            "  data_dir: /tmp/pg-ha-raft\n  node_id: 5\n",
        );
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("raft.node_id is no longer supported"), "{err}");
        assert!(err.contains("raft_log.wal"), "{err}");
    }

    #[test]
    fn test_validation_requires_raft_data_dir() {
        let yaml = MINIMAL_YAML.replace("  data_dir: /tmp/pg-ha-raft\n", "");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("raft.data_dir is required"), "{err}");
    }

    #[test]
    fn test_validation_rejects_self_addr_among_partners() {
        let yaml = MINIMAL_YAML.replace("    - \"127.0.0.2:2380\"", "    - \"127.0.0.1:2380\"");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("must not contain raft.self_addr"), "{err}");
    }

    #[test]
    fn test_validation_accepts_duplicate_partner_addrs() {
        let yaml = MINIMAL_YAML.replace("    - \"127.0.0.3:2380\"", "    - \"127.0.0.2:2380\"");
        assert!(Config::from_yaml(&yaml).is_ok());
    }

    #[test]
    fn test_validation_empty_raft_partners() {
        let yaml = MINIMAL_YAML.replace(
            "partner_addrs:\n    - \"127.0.0.2:2380\"\n    - \"127.0.0.3:2380\"",
            "partner_addrs: []",
        );
        let result = Config::from_yaml(&yaml);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("partner_addrs"));
    }

    fn with_raft_tls(extra: &str) -> String {
        MINIMAL_YAML.replace(
            "  allow_insecure_raft: true\n",
            &format!("  tls:\n    cert: /t/server.crt\n    key: /t/server.key\n{extra}"),
        )
    }

    #[test]
    fn test_raft_tls_required_without_insecure_opt_in() {
        let yaml = MINIMAL_YAML.replace("  allow_insecure_raft: true\n", "");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("raft.tls is required"), "{err}");
    }

    #[test]
    fn test_raft_insecure_opt_in_passes_with_warning() {
        let config = Config::from_yaml(MINIMAL_YAML).unwrap();
        let warning = config.raft.insecure_transport_warning().unwrap();
        assert!(warning.contains("unauthenticated"), "{warning}");
    }

    #[test]
    fn test_raft_tls_requires_ca_cert() {
        let err = Config::from_yaml(&with_raft_tls(""))
            .unwrap_err()
            .to_string();
        assert!(err.contains("ca_cert"), "{err}");
    }

    #[test]
    fn test_raft_tls_rejects_require_client_cert_false() {
        let yaml = with_raft_tls("    ca_cert: /t/ca.crt\n    require_client_cert: false\n");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("require_client_cert"), "{err}");
    }

    #[test]
    fn test_raft_tls_with_ca_cert_passes_and_has_no_warning() {
        let yaml = with_raft_tls("    ca_cert: /t/ca.crt\n    require_client_cert: true\n");
        let config = Config::from_yaml(&yaml).unwrap();
        assert!(config.raft.insecure_transport_warning().is_none());
        let tls = config.raft.tls.unwrap();
        let (c, k) = tls.client_identity();
        assert_eq!(c, Path::new("/t/server.crt"));
        assert_eq!(k, Path::new("/t/server.key"));
    }

    #[test]
    fn test_raft_tls_client_cert_without_key_rejected() {
        let yaml = with_raft_tls("    ca_cert: /t/ca.crt\n    client_cert: /t/c.crt\n");
        assert!(Config::from_yaml(&yaml).is_err());
    }

    #[test]
    fn test_sample_config_is_valid_yaml() {
        let sample = Config::sample();
        let parsed: Result<Config, _> = serde_yaml::from_str(&sample);
        assert!(
            parsed.is_ok(),
            "Sample config should be valid YAML: {:?}",
            parsed.err()
        );
    }

    #[test]
    fn test_tags_defaults() {
        let config = Config::from_yaml(MINIMAL_YAML).unwrap();
        assert!(!config.tags.nofailover);
        assert!(!config.tags.noloadbalance);
        assert!(!config.tags.nosync);
        // When tags section is omitted, Default is used → failover_priority = 1 from serde default
        assert_eq!(config.tags.failover_priority, 1);
        assert_eq!(config.tags.replicatefrom, None);
    }

    #[test]
    fn test_tags_custom() {
        let yaml = format!(
            "{MINIMAL_YAML}\ntags:\n  nofailover: true\n  failover_priority: 0\n  replicatefrom: node2"
        );
        let config = Config::from_yaml(&yaml).unwrap();
        assert!(config.tags.nofailover);
        assert_eq!(config.tags.failover_priority, 0);
        assert_eq!(config.tags.replicatefrom, Some("node2".to_string()));
    }

    #[test]
    fn test_remove_data_directory_on_rewind_failure_defaults_off() {
        let config = Config::from_yaml(MINIMAL_YAML).unwrap();
        assert!(!config.postgresql.remove_data_directory_on_rewind_failure);
    }

    #[test]
    fn test_remove_data_directory_on_rewind_failure_can_be_enabled() {
        let yaml = MINIMAL_YAML.replace(
            "  bin_dir: /usr/bin\n",
            "  bin_dir: /usr/bin\n  remove_data_directory_on_rewind_failure: true\n",
        );
        assert_ne!(yaml, MINIMAL_YAML);
        let config = Config::from_yaml(&yaml).unwrap();
        assert!(config.postgresql.remove_data_directory_on_rewind_failure);
    }

    #[test]
    fn test_watchdog_defaults() {
        let config = Config::from_yaml(MINIMAL_YAML).unwrap();
        assert_eq!(config.watchdog.mode, WatchdogMode::Off);
        assert_eq!(config.watchdog.device, "/dev/watchdog");
        assert_eq!(config.watchdog.safety_margin, 5);
    }

    // ─── REST API TLS config ───

    /// Without a `restapi.tls` block the REST API stays plaintext (absent = no TLS).
    #[test]
    fn test_restapi_tls_absent_defaults_to_plaintext() {
        let config = Config::from_yaml(MINIMAL_YAML).unwrap();
        assert!(config.restapi.tls.is_none());
    }

    /// `restapi.tls` round-trips: cert+key enable HTTPS, and the optional mTLS
    /// fields (ca_cert, require_client_cert) parse when present and default off.
    #[test]
    fn test_restapi_tls_fields_round_trip() {
        const PLAIN_RESTAPI: &str = "restapi:\n  listen: \"0.0.0.0\"\n  port: 8008\n";

        // Server-auth-only: cert + key, no mTLS fields.
        let tls_restapi = "restapi:\n  listen: \"0.0.0.0\"\n  port: 8008\n  tls:\n    cert: /etc/pg-ha/tls/server.crt\n    key: /etc/pg-ha/tls/server.key\n";
        let yaml = MINIMAL_YAML.replace(PLAIN_RESTAPI, tls_restapi);
        assert_ne!(
            yaml, MINIMAL_YAML,
            "restapi block should have been replaced"
        );
        let config = Config::from_yaml(&yaml).unwrap();
        let tls = config.restapi.tls.expect("tls block should parse");
        assert_eq!(tls.cert, PathBuf::from("/etc/pg-ha/tls/server.crt"));
        assert_eq!(tls.key, PathBuf::from("/etc/pg-ha/tls/server.key"));
        assert!(tls.ca_cert.is_none());
        assert!(!tls.require_client_cert); // defaults off

        // mTLS: ca_cert + require_client_cert present.
        let mtls_restapi = "restapi:\n  listen: \"0.0.0.0\"\n  port: 8008\n  tls:\n    cert: /etc/pg-ha/tls/server.crt\n    key: /etc/pg-ha/tls/server.key\n    ca_cert: /etc/pg-ha/tls/ca.crt\n    require_client_cert: true\n";
        let yaml = MINIMAL_YAML.replace(PLAIN_RESTAPI, mtls_restapi);
        let config = Config::from_yaml(&yaml).unwrap();
        let tls = config.restapi.tls.as_ref().expect("tls block should parse");
        assert_eq!(tls.ca_cert, Some(PathBuf::from("/etc/pg-ha/tls/ca.crt")));
        assert!(tls.require_client_cert);

        // Re-serialize and re-parse to confirm the round-trip is stable.
        let serialized = serde_yaml::to_string(&config).unwrap();
        let reparsed = Config::from_yaml(&serialized).unwrap();
        let tls = reparsed.restapi.tls.expect("tls block should round-trip");
        assert!(tls.require_client_cert);
        assert_eq!(tls.ca_cert, Some(PathBuf::from("/etc/pg-ha/tls/ca.crt")));
    }

    #[test]
    fn test_tags_block_rendered_by_entrypoint_parses_and_maps_to_member_tags() {
        // The shape docker/entrypoint.sh renders from PG_HA_TAG_* variables.
        let yaml = "nofailover: true\nnoloadbalance: false\nfailover_priority: 0\nsync_priority: 3\nreplicatefrom: \"node2\"\n";
        let tags: Tags = serde_yaml::from_str(yaml).unwrap();
        assert!(tags.nofailover);
        assert_eq!(tags.failover_priority, 0);
        let map = tags.to_member_tags();
        assert_eq!(map["nofailover"], serde_json::json!(true));
        assert_eq!(map["failover_priority"], serde_json::json!(0));
        assert_eq!(map["sync_priority"], serde_json::json!(3));
        assert_eq!(map["replicatefrom"], serde_json::json!("node2"));
    }
}
