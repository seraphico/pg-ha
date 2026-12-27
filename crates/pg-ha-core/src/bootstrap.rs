//! Bootstrap and Cluster Initialization
//!
//! Orchestrates the full bootstrap flow for new clusters:
//! - `bootstrap_new_cluster()` — initdb with options from config, write pg config, start PG, run post-bootstrap SQL
//! - `clone_from_member()` — pg_basebackup from the best clone source (prefer clonefrom tagged members)
//! - `custom_bootstrap()` — run a user-supplied command instead of initdb
//! - `cleanup_on_failure()` — remove partial data directory (through the guarded wipe: never while a postmaster runs)
//! - `select_clone_source()` — pick best member (clonefrom tag > primary)
//!
//! The Bootstrap module is used by the HA engine's `handle_empty_data_dir()` to
//! coordinate cluster initialization with DCS race semantics.

use std::path::Path;
use std::sync::Arc;

use tokio::process::Command;
use tracing::{error, info, warn};

use crate::cluster::{Cluster, Member};
use crate::config::{BootstrapConfig, Config, InitdbOption};
use crate::dcs::DcsAdapter;
use crate::error::{Error, Result};
use crate::node_state;
use crate::pg_conn::{PG_CONNECTION_TIMEOUT, connect_pg};
use crate::postgresql::Postgresql;
use crate::standby_config;

/// Orchestrates the bootstrap flow for new PostgreSQL clusters.
pub struct Bootstrap<'a> {
    config: &'a Config,
    postgresql: &'a mut Postgresql,
    dcs: &'a Arc<dyn DcsAdapter>,
}

/// Result of a bootstrap operation
#[derive(Debug)]
pub enum BootstrapResult {
    /// Successfully bootstrapped as a new primary
    InitializedAsPrimary,
    /// Successfully cloned from an existing member
    ClonedAsReplica,
    /// Lost the initialization race to another node
    LostRace,
    /// Bootstrap failed (error message included)
    Failed(String),
}

impl<'a> Bootstrap<'a> {
    /// Create a new Bootstrap orchestrator.
    pub fn new(
        config: &'a Config,
        postgresql: &'a mut Postgresql,
        dcs: &'a Arc<dyn DcsAdapter>,
    ) -> Self {
        Self {
            config,
            postgresql,
            dcs,
        }
    }

    /// Race for cluster initialization via DCS and bootstrap a new cluster.
    ///
    /// This is called when the data directory is empty AND no cluster exists in DCS.
    /// The node races to write the /initialize key atomically. The winner runs initdb.
    pub async fn bootstrap_new_cluster(&mut self) -> BootstrapResult {
        // Race for initialization via atomic DCS write
        match self.dcs.initialize("").await {
            Ok(true) => {
                info!("Won initialization race — bootstrapping new cluster");
            }
            Ok(false) => {
                info!("Lost initialization race — another node is bootstrapping");
                return BootstrapResult::LostRace;
            }
            Err(e) => {
                return BootstrapResult::Failed(format!("DCS initialize error: {e}"));
            }
        }

        // The new database replaces whatever was here: forget the state files
        // that described it before anything is created.
        if let Err(e) = self.clear_state_files() {
            error!("Bootstrap failed: {e}");
            return BootstrapResult::Failed(e);
        }
        // Determine bootstrap method: custom command or initdb
        let bootstrap_config = self.config.bootstrap.clone().unwrap_or_default();

        let result = if let Some(ref custom_cmd) = bootstrap_config.custom_command {
            self.run_custom_bootstrap(custom_cmd).await
        } else {
            self.run_initdb(&bootstrap_config).await
        };

        if let Err(e) = result {
            error!("Bootstrap failed: {e}");
            self.cleanup_on_failure();
            return BootstrapResult::Failed(e.to_string());
        }

        // Write post-initdb PG configuration (postgresql.conf, pg_hba.conf)
        self.write_pg_config();

        // Start PostgreSQL. The one documented exception to the D1 start rule
        // (docs/invariants.md 1a): this node won the atomic /initialize race,
        // so it holds the only data in the cluster and there is no upstream to
        // follow; the caller tries to acquire the leader lock right after.
        if let Err(e) = self.postgresql.start().await {
            error!("Failed to start PostgreSQL after bootstrap: {e}");
            self.cleanup_on_failure();
            return BootstrapResult::Failed(format!("Start after bootstrap failed: {e}"));
        }

        // Execute post-bootstrap SQL if configured
        if !bootstrap_config.post_bootstrap_sql.is_empty()
            && let Err(e) = self
                .run_post_bootstrap_sql(&bootstrap_config.post_bootstrap_sql)
                .await
        {
            warn!("Post-bootstrap SQL failed (non-fatal): {e}");
            // Not fatal — cluster is still usable
        }

        // Write DCS config if bootstrap.dcs is set
        if !bootstrap_config.dcs.is_empty() {
            let dcs_value = serde_json::to_string(&bootstrap_config.dcs).unwrap_or_default();
            if !dcs_value.is_empty()
                && dcs_value != "{}"
                && let Err(e) = self.dcs.set_config_value(&dcs_value).await
            {
                warn!("Failed to write bootstrap DCS config: {e}");
            }
        }

        BootstrapResult::InitializedAsPrimary
    }

    /// Clone from an existing cluster member via pg_basebackup.
    ///
    /// Selects the best clone source (preferring members with clonefrom tag),
    /// runs pg_basebackup, and starts PostgreSQL as a replica.
    pub async fn clone_from_member(&mut self, cluster: &Cluster) -> BootstrapResult {
        let source = match Self::select_clone_source(cluster, &self.config.name) {
            Some(member) => member.clone(),
            None => {
                return BootstrapResult::Failed("No suitable clone source found".to_string());
            }
        };

        // The history generation the clone will have: the source's published
        // value, read before pg_basebackup starts (it only grows, so the stamp
        // can only be too low, which holds the node as stale, never too high).
        let source_generation = source.lineage.as_ref().map_or(0, |l| l.generation);
        info!(source = %source.name, "Cloning from existing member");
        // The clone replaces the data directory: state files that described
        // the old data go first.
        if let Err(e) = self.clear_state_files() {
            error!("Clone from {} not started: {e}", source.name);
            return BootstrapResult::Failed(format!("Clone from {} failed: {e}", source.name));
        }

        // The marker stays until the clone, its generation stamp and the
        // standby configuration are in place. A clone that is interrupted (a
        // kill, a power loss) or whose cleanup failed leaves it behind, and
        // the next cycle wipes PGDATA and clones again.
        if let Err(e) = node_state::mark_clone_in_progress(&self.config.state_dir()) {
            error!("Clone from {} not started: {e}", source.name);
            return BootstrapResult::Failed(format!(
                "Clone from {} failed: could not record the clone in the state directory: {e}",
                source.name
            ));
        }
        match self.postgresql.basebackup(&source.conn_url).await {
            Ok(()) => {
                // Write replication config for standby
                self.write_pg_config();
                // D1: the caller starts PostgreSQL only on ClonedAsReplica, so
                // without a standby configuration the clone is a failure.
                if let Err(e) = Self::configure_clone(self.config, &source, source_generation) {
                    error!("Standby configuration after clone failed: {e}");
                    self.cleanup_on_failure();
                    return BootstrapResult::Failed(format!(
                        "Standby configuration after clone failed: {e}"
                    ));
                }
                if let Err(e) = node_state::clear_clone_marker(&self.config.state_dir()) {
                    // A replica must not start with a marker that would have
                    // it wiped on the next cycle.
                    error!("Clone marker could not be removed after the clone: {e}");
                    self.cleanup_on_failure();
                    return BootstrapResult::Failed(format!(
                        "Clone marker could not be removed after the clone: {e}"
                    ));
                }
                info!(source = %source.name, "Configured as streaming standby");
                BootstrapResult::ClonedAsReplica
            }
            Err(e) => {
                error!("pg_basebackup from {} failed: {e}", source.name);
                self.cleanup_on_failure();
                BootstrapResult::Failed(format!("Clone from {} failed: {e}", source.name))
            }
        }
    }

    /// Remove this node's own state files (markers, override) before PGDATA
    /// is created or replaced.
    fn clear_state_files(&self) -> std::result::Result<(), String> {
        node_state::clear_state_files(&self.config.state_dir())
            .map_err(|e| format!("could not remove this node's state files: {e}"))
    }
    /// Configure a fresh clone as a streaming standby of `source`: record the
    /// history generation of the data it copied (`source_generation`), then
    /// write standby.signal and primary_conninfo (other postgresql.auto.conf
    /// lines are kept). A source conn_url without `host=` is an error: the
    /// clone would have no upstream.
    fn configure_clone(
        config: &Config,
        source: &Member,
        source_generation: u64,
    ) -> std::result::Result<(), String> {
        let data_dir = &config.postgresql.data_dir;
        node_state::write_generation(&config.state_dir(), data_dir, source_generation)
            .map_err(|e| format!("could not record the history generation of the clone: {e}"))?;
        let conninfo = standby_config::build_primary_conninfo(
            &source.conn_url,
            &config.postgresql.replication,
            &config.name,
        )
        .ok_or_else(|| format!("clone source {} has no host= in its conn_url", source.name))?;
        standby_config::write_standby_config(data_dir, Some(&conninfo)).map_err(|e| e.to_string())
    }

    /// Select the best clone source from the cluster.
    ///
    /// Preference order:
    /// 1. Members with the `clonefrom` tag set to true
    /// 2. The current primary (leader)
    /// 3. Any running member
    ///
    /// Excludes the requesting node itself and members with `noclone` tag.
    pub fn select_clone_source<'b>(cluster: &'b Cluster, exclude_name: &str) -> Option<&'b Member> {
        // First, try members with clonefrom tag
        let clonefrom_member = cluster.members.iter().find(|m| {
            m.name != exclude_name && !Self::has_noclone_tag(m) && Self::has_clonefrom_tag(m)
        });
        if clonefrom_member.is_some() {
            return clonefrom_member;
        }

        // Fallback: use the primary (leader)
        if let Some(leader) = &cluster.leader {
            let leader_member = cluster.members.iter().find(|m| {
                m.name == leader.name && m.name != exclude_name && !Self::has_noclone_tag(m)
            });
            if leader_member.is_some() {
                return leader_member;
            }
        }

        // Last resort: any running member that isn't excluded
        cluster.members.iter().find(|m| {
            m.name != exclude_name
                && !Self::has_noclone_tag(m)
                && m.state == crate::cluster::MemberState::Running
        })
    }

    /// Run initdb with options from bootstrap configuration.
    async fn run_initdb(&self, bootstrap_config: &BootstrapConfig) -> Result<()> {
        let options = Self::parse_initdb_options(&bootstrap_config.initdb);
        self.postgresql.initdb(&options).await
    }

    /// Run a custom bootstrap command instead of initdb.
    ///
    /// The command is executed with the data directory path as an environment variable.
    async fn run_custom_bootstrap(&self, command: &str) -> Result<()> {
        info!(command, "Running custom bootstrap command");

        let data_dir = self
            .config
            .postgresql
            .data_dir
            .to_string_lossy()
            .to_string();

        let mut cmd = Command::new("sh");
        cmd.args(["-c", command])
            .env("PGDATA", &data_dir)
            .env("PG_DATA_DIR", &data_dir);
        // Its own process group, killed with the call: the script creates
        // PGDATA and may fork helpers that write to it.
        let output = crate::child_process::run_captured(cmd, None).await?;

        if output.status.success() {
            // Validate the data directory was created
            if !Path::new(&data_dir).exists() || Self::is_dir_empty(Path::new(&data_dir)) {
                return Err(Error::Postgres(
                    "Custom bootstrap command succeeded but data directory is empty".to_string(),
                ));
            }
            info!("Custom bootstrap command completed successfully");
            Ok(())
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            error!(%stderr, "Custom bootstrap command failed");
            Err(Error::Postgres(format!(
                "Custom bootstrap command failed: {stderr}"
            )))
        }
    }

    /// Execute post-bootstrap SQL statements against the running PostgreSQL instance.
    async fn run_post_bootstrap_sql(&self, statements: &[String]) -> Result<()> {
        info!(count = statements.len(), "Running post-bootstrap SQL");

        let connstr = self.postgresql.connection_string();
        // One bound for the whole script, as the connection task had before
        // (30 s): a PostgreSQL that stops answering cannot hold bootstrap.
        let client = connect_pg(&connstr, PG_CONNECTION_TIMEOUT)
            .await
            .map_err(|e| Error::Postgres(format!("Post-bootstrap SQL connect failed: {e}")))?;

        for sql in statements {
            info!(sql = %sql, "Executing post-bootstrap SQL");
            if let Err(e) = client.batch_execute(sql).await {
                error!(sql = %sql, error = %e, "Post-bootstrap SQL statement failed");
                return Err(Error::Postgres(format!(
                    "Post-bootstrap SQL failed on '{sql}': {e}"
                )));
            }
        }

        info!("Post-bootstrap SQL completed successfully");
        Ok(())
    }

    /// Write postgresql.conf and pg_hba.conf for replication after bootstrap.
    fn write_pg_config(&self) {
        let data_dir = &self.config.postgresql.data_dir;
        let pg_conf_path = data_dir.join("postgresql.conf");
        let listen_addr = &self.config.postgresql.listen;
        let port = self.config.postgresql.port;

        // Build the managed settings block
        let mut managed_block = String::from("# pg-ha managed settings\n");
        managed_block.push_str(&format!("listen_addresses = '{listen_addr}'\n"));
        managed_block.push_str(&format!("port = {port}\n"));
        managed_block.push_str("wal_level = replica\n");
        managed_block.push_str("max_wal_senders = 10\n");
        managed_block.push_str("max_replication_slots = 10\n");
        managed_block.push_str("hot_standby = on\n");

        // Apply any additional parameters from config (skip ones we already set)
        let builtin_keys = [
            "listen_addresses",
            "port",
            "wal_level",
            "max_wal_senders",
            "max_replication_slots",
            "hot_standby",
        ];
        for (key, value) in &self.config.postgresql.parameters {
            if builtin_keys.contains(&key.as_str()) {
                continue; // Already set above, skip duplicates
            }
            let clean_value = value.trim_matches('\'').trim_matches('"');
            let needs_quoting = clean_value.parse::<f64>().is_err()
                && !matches!(clean_value, "on" | "off" | "true" | "false" | "yes" | "no");
            if needs_quoting {
                managed_block.push_str(&format!("{key} = '{clean_value}'\n"));
            } else {
                managed_block.push_str(&format!("{key} = {clean_value}\n"));
            }
        }

        // Read existing postgresql.conf, strip any previous managed block, then append new one
        let existing = std::fs::read_to_string(&pg_conf_path).unwrap_or_default();
        let cleaned: String = if existing.contains("# pg-ha managed settings") {
            // Remove everything from "# pg-ha managed settings" to end
            existing
                .split("# pg-ha managed settings")
                .next()
                .unwrap_or("")
                .to_string()
        } else {
            existing
        };

        let final_content = format!("{}\n{}", cleaned.trim_end(), managed_block);
        if let Err(e) = std::fs::write(&pg_conf_path, final_content) {
            warn!("Failed to write postgresql.conf: {e}");
        }

        // Write pg_hba.conf allowing replication connections
        let hba_path = data_dir.join("pg_hba.conf");
        let repl_user = &self.config.postgresql.replication.username;
        let hba_content = format!(
            "# pg-ha managed\n\
             local   all             all                                     trust\n\
             host    all             all             0.0.0.0/0               trust\n\
             host    all             all             ::/0                    trust\n\
             local   replication     all                                     trust\n\
             host    replication     {repl_user}     0.0.0.0/0               trust\n\
             host    replication     {repl_user}     ::/0                    trust\n"
        );
        if let Err(e) = std::fs::write(&hba_path, hba_content) {
            warn!("Failed to write pg_hba.conf: {e}");
        }
    }

    /// Clean up partial data directory on bootstrap failure.
    ///
    /// Removes the data directory contents through the guarded wipe, so the
    /// next HA cycle can retry cleanly. It refuses while a postmaster for the
    /// data directory runs (a start after bootstrap that failed may have left
    /// one) and then leaves PGDATA as it is. When the deletion fails, the
    /// clone-in-progress marker of a clone stays, and the next cycle wipes
    /// again.
    pub fn cleanup_on_failure(&self) {
        let data_dir = &self.config.postgresql.data_dir;
        if !data_dir.exists() {
            // Nothing to delete; a state file that described the old data
            // still goes.
            if let Err(e) = self.clear_state_files() {
                error!("Cleanup after bootstrap failure: {e}");
            }
            return;
        }
        info!(path = %data_dir.display(), "Cleaning up partial data directory after bootstrap failure");
        if let Err(e) = self
            .postgresql
            .wipe_data_directory(&self.config.state_dir())
        {
            error!(path = %data_dir.display(), error = %e, "Cleanup after bootstrap failure did not remove the data directory");
        }
    }
    // ─────────────────── Helper functions ───────────────────

    /// Parse InitdbOption list into command-line argument strings.
    pub fn parse_initdb_options(options: &[InitdbOption]) -> Vec<String> {
        options
            .iter()
            .flat_map(|opt| match opt {
                InitdbOption::Flag(f) => vec![f.clone()],
                InitdbOption::KeyValue(kv) => kv.iter().map(|(k, v)| format!("{k}={v}")).collect(),
            })
            .collect()
    }

    /// Check if a member has the clonefrom tag set to true.
    fn has_clonefrom_tag(member: &Member) -> bool {
        member
            .tags
            .get("clonefrom")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    }

    /// Check if a member has the noclone tag set to true.
    fn has_noclone_tag(member: &Member) -> bool {
        member
            .tags
            .get("noclone")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    }

    /// Check if a directory is empty.
    fn is_dir_empty(path: &Path) -> bool {
        match std::fs::read_dir(path) {
            Ok(mut entries) => entries.next().is_none(),
            Err(_) => true,
        }
    }
}

/// Default implementation for BootstrapConfig allows using it without explicit config.
impl Default for BootstrapConfig {
    fn default() -> Self {
        Self {
            initdb: vec![],
            dcs: Default::default(),
            post_init: vec![],
            custom_command: None,
            post_bootstrap_sql: vec![],
        }
    }
}

#[cfg(test)]
#[path = "bootstrap_tests.rs"]
mod tests;
