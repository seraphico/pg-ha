//! RaftDcs: implements DcsAdapter trait using the embedded openraft cluster.
//!
//! This is the bridge between the abstract DCS interface (used by the HA engine)
//! and the concrete Raft consensus implementation.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use openraft::storage::Adaptor;
use openraft::{BasicNode, Config as RaftConfig, Raft};
use tokio::sync::Notify;
use tracing::{debug, error, info, warn};

use pg_ha_core::cluster::{
    Cluster, ClusterConfig, ClusterTimeline, Failover, Leader, Member, MemberRole, MemberState,
    Recovery, SyncState, TimelineRecord,
};
use pg_ha_core::dcs::DcsAdapter;
use pg_ha_core::error::{Error, Result};
use pg_ha_core::history::{History, HistoryEntry};
use pg_ha_core::membership::{
    AddMemberRequest, MemberOpCode, MemberOpError, MemberOpOk, MembershipNode, MembershipView,
    OUTCOME_ADDED, OUTCOME_ALREADY_MEMBER,
};
use pg_ha_core::restart_plan::RestartPlan;

use crate::bootstrap::{Decision, JoinerVerdict, LocalView, check_joiner, decide, fmt_node_id};
use crate::membership::{
    AddTarget, CATCH_UP_LAG, MarkerRead, MetricsSummary, check_add_preconditions, check_conflicts,
    is_replay,
};
use crate::network::NetworkFactory;
use crate::state_machine::{Request, Response, current_millis, stamp_leader_time};
use crate::store::{MemStore, NodeId, TypeConfig};

/// Result of one [`RaftDcs::first_bootstrap_step`] that did not fail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BootstrapStep {
    /// Not this node's turn or not everyone is ready; the text says why.
    Waiting(String),
    /// A cluster exists and does not list this node: it waits to be added.
    WaitingForAdd(String),
    /// This node recorded the cluster id and initialized the cluster.
    Initialized { cluster_id: u128, members: usize },
}

/// Timing of [`RaftDcs::drive_first_bootstrap`].
#[derive(Debug, Clone, Copy)]
pub struct FirstBootstrapTiming {
    /// Pause between two identify rounds.
    pub poll: std::time::Duration,
    /// After this long without a cluster the loop logs a WARN; it keeps going.
    pub window: std::time::Duration,
    /// Minimum time between the WARN reminders after the window.
    pub reminder: std::time::Duration,
}
impl Default for FirstBootstrapTiming {
    fn default() -> Self {
        Self {
            poll: std::time::Duration::from_secs(1),
            window: std::time::Duration::from_secs(30),
            reminder: std::time::Duration::from_secs(60),
        }
    }
}
/// Why the first bootstrap cannot go on.
#[derive(Debug)]
pub enum BootstrapError {
    /// The configuration or a data directory is wrong; nothing was changed.
    Refused(String),
    /// The cluster id could not be written to `raft_log.wal`.
    Storage(std::io::Error),
}

impl std::fmt::Display for BootstrapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(why) => f.write_str(why),
            Self::Storage(e) => write!(
                f,
                "cannot record cluster_id in raft_log.wal: {e}; exiting (the WAL may end in a \
                 partial record that is discarded on the next start)"
            ),
        }
    }
}

impl std::error::Error for BootstrapError {}

/// DCS adapter built on top of embedded Raft
pub struct RaftDcs {
    /// The openraft Raft instance
    raft: Arc<Raft<TypeConfig>>,

    /// Direct access to the store for local reads
    store: Arc<MemStore>,

    /// This node's name (used as the value in the leader key)
    node_name: String,

    /// Base path for all keys in this cluster: /namespace/scope/
    base_path: String,

    /// TTL for leader lock in seconds (updated by dynamic `/config`)
    ttl: std::sync::atomic::AtomicU64,

    /// HA loop wait interval
    loop_wait: u64,

    /// Upper bound in seconds for one DCS write (`retry_timeout`), covering
    /// both the local Raft commit and the forward to the Raft leader
    write_timeout_secs: std::sync::atomic::AtomicU64,

    /// Notification channel for waking up watchers
    notify: Arc<Notify>,

    /// Shared HTTP client for forwarding requests to the Raft leader
    http_client: reqwest::Client,

    /// Whether TLS is enabled for Raft RPC
    tls_enabled: bool,
    /// Held while this node runs a membership change as Raft leader; a second
    /// request meanwhile is refused as `change_in_progress`.
    membership_lock: tokio::sync::Mutex<()>,
}

impl RaftDcs {
    /// Create a new RaftDcs instance and start the Raft node.
    ///
    /// `node_id`: unique numeric ID for this node in the Raft cluster
    /// `node_name`: human-readable name (used for leader key value)
    /// `scope`: cluster scope name
    /// `namespace`: DCS namespace (default "service")
    /// `ttl`: leader lock TTL in seconds
    /// `loop_wait`: HA loop interval in seconds
    /// `retry_timeout`: upper bound in seconds for every DCS write (at least 1)
    /// `data_dir`: optional directory for persisting Raft state to disk. A new
    /// `raft_log.wal` there records `node_id`; an existing one must carry the
    /// same id, otherwise startup fails. Production code uses
    /// [`open_persistent`](Self::open_persistent) once ids are random.
    /// `tls`: optional TLS configuration for Raft RPC connections
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        node_id: NodeId,
        node_name: String,
        scope: String,
        namespace: String,
        ttl: u64,
        loop_wait: u64,
        retry_timeout: u64,
        data_dir: Option<PathBuf>,
        tls: Option<&pg_ha_core::config::RaftTlsConfig>,
    ) -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let store = match data_dir {
            Some(dir) => {
                info!(?dir, "Raft storage: persistent mode");
                Arc::new(MemStore::new_persistent_with_node_id(dir, node_id)?)
            }
            None => {
                info!("Raft storage: in-memory mode (no data_dir configured)");
                Arc::new(MemStore::new_with_node_id(node_id))
            }
        };
        Self::start(
            store,
            node_name,
            scope,
            namespace,
            ttl,
            loop_wait,
            retry_timeout,
            tls,
        )
        .await
    }

    /// Create a RaftDcs instance on a persistent store whose node id is the
    /// one recorded in `raft_log.wal` (created at random on first start).
    ///
    /// Arguments are those of [`new`](Self::new) without `node_id` and with a
    /// mandatory `data_dir`.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_persistent(
        node_name: String,
        scope: String,
        namespace: String,
        ttl: u64,
        loop_wait: u64,
        retry_timeout: u64,
        data_dir: PathBuf,
        tls: Option<&pg_ha_core::config::RaftTlsConfig>,
    ) -> std::result::Result<Self, Box<dyn std::error::Error>> {
        info!(?data_dir, "Raft storage: persistent mode");
        let store = Arc::new(MemStore::new_persistent(data_dir)?);
        Self::start(
            store,
            node_name,
            scope,
            namespace,
            ttl,
            loop_wait,
            retry_timeout,
            tls,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start(
        store: Arc<MemStore>,
        node_name: String,
        scope: String,
        namespace: String,
        ttl: u64,
        loop_wait: u64,
        retry_timeout: u64,
        tls: Option<&pg_ha_core::config::RaftTlsConfig>,
    ) -> std::result::Result<Self, Box<dyn std::error::Error>> {
        let node_id = store.identity().node_id;
        store
            .configure(&node_name, format!("/{namespace}/{scope}/removed_nodes"))
            .await;
        let config = RaftConfig {
            heartbeat_interval: 500,
            election_timeout_min: 1500,
            election_timeout_max: 3000,
            ..Default::default()
        };
        let config = Arc::new(config.validate()?);
        let network = match tls {
            Some(tls_cfg) => NetworkFactory::with_tls(tls_cfg)?,
            None => NetworkFactory::default(),
        }
        .with_identity(store.clone());

        let (log_store, state_machine) = Adaptor::new(store.clone());
        let raft = Raft::new(node_id, config, network, log_store, state_machine).await?;
        let raft = Arc::new(raft);
        campaign::spawn(Arc::downgrade(&raft), store.clone());

        let base_path = format!("/{namespace}/{scope}/");

        // Build HTTP client for forward_to_leader — must use same TLS config as NetworkFactory
        let (http_client, tls_enabled) = match tls {
            Some(tls_cfg) => (
                crate::raft_tls::build_raft_http_client(
                    tls_cfg,
                    3,
                    std::time::Duration::from_secs(10),
                )?,
                true,
            ),
            None => {
                let client = reqwest::Client::builder()
                    .pool_max_idle_per_host(3)
                    .timeout(std::time::Duration::from_secs(10))
                    .build()
                    .unwrap_or_default();
                (client, false)
            }
        };

        Ok(Self {
            raft,
            store,
            node_name,
            base_path,
            ttl: std::sync::atomic::AtomicU64::new(ttl),
            loop_wait,
            write_timeout_secs: std::sync::atomic::AtomicU64::new(retry_timeout.max(1)),
            notify: Arc::new(Notify::new()),
            http_client,
            tls_enabled,
            membership_lock: tokio::sync::Mutex::new(()),
        })
    }

    fn lock_ttl(&self) -> u64 {
        self.ttl.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn write_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.write_timeout_secs
                .load(std::sync::atomic::Ordering::Relaxed)
                .max(1),
        )
    }

    /// Where this node stands in the Raft group, from the current metrics.
    fn raft_role(&self) -> RaftRole {
        let metrics = self.raft.metrics().borrow().clone();
        if metrics.state == openraft::ServerState::Leader {
            return RaftRole::Leader {
                quorum_ack_ms: metrics.millis_since_quorum_ack,
            };
        }
        let is_learner = metrics
            .membership_config
            .membership()
            .learner_ids()
            .any(|id| id == metrics.id);
        if is_learner {
            RaftRole::Learner {
                leader_contact_ms: self.store.millis_since_leader_contact(),
            }
        } else {
            RaftRole::Follower {
                knows_leader: metrics.current_leader.is_some(),
            }
        }
    }

    /// This node's identity (node id, and cluster id once assigned).
    pub fn identity(&self) -> crate::store::Identity {
        self.store.identity()
    }

    /// The store, for the identity operations (`ensure_cluster_id`, ...).
    pub fn store(&self) -> &Arc<MemStore> {
        &self.store
    }

    /// Get the Raft instance (for RPC server use)
    pub fn raft(&self) -> &Arc<Raft<TypeConfig>> {
        &self.raft
    }

    /// Bootstrap the Raft cluster with all known members.
    ///
    /// This should be called by exactly ONE node (the first to start).
    /// All members are initialized as voters from the start.
    /// `members`: list of (node_id, raft_rpc_address) pairs for all cluster nodes
    pub async fn bootstrap_cluster(&self, members: &[(NodeId, String)]) -> Result<()> {
        // Every RPC of the new cluster carries the cluster id, and a receiver
        // refuses an RPC without it: record it before the first RPC exists.
        self.store
            .ensure_cluster_id()
            .await
            .map_err(|e| Error::Dcs(format!("cannot record cluster_id: {e}")))?;
        let mut member_map = BTreeMap::new();
        for (id, addr) in members {
            member_map.insert(*id, BasicNode::new(addr));
        }
        info!(
            members = ?members.iter().map(|(id, addr)| format!("{id:016x}@{addr}")).collect::<Vec<_>>(),
            "Bootstrapping Raft cluster"
        );
        self.raft
            .initialize(member_map)
            .await
            .map_err(|e| Error::Dcs(format!("Raft cluster bootstrap failed: {e}")))?;
        Ok(())
    }

    /// One round of the first bootstrap of a new cluster; call it about once a
    /// second while the node holds no Raft state.
    ///
    /// Asks every partner for `/raft/identify` and applies
    /// [`decide`](crate::bootstrap::decide). When this node has the smallest id
    /// and everyone is present and pristine, it records the cluster id
    /// (fsynced) and only then calls `initialize` with all members. Other
    /// nodes get the cluster id from the leader's first Raft RPC.
    pub async fn first_bootstrap_step(
        &self,
        self_addr: &str,
        partner_addrs: &[String],
    ) -> std::result::Result<BootstrapStep, BootstrapError> {
        let mut partner_addrs: Vec<String> = partner_addrs.to_vec();
        partner_addrs.sort();
        partner_addrs.dedup();
        let mut addrs = partner_addrs.clone();
        addrs.push(self_addr.to_string());
        addrs.sort();
        addrs.dedup();
        let identity = self.store.identity();
        let local = LocalView {
            node_id: identity.node_id,
            cluster_id: identity.cluster_id,
            self_addr: self_addr.to_string(),
            addrs,
        };
        let answers = self.identify_all(&partner_addrs).await;
        match decide(&local, &answers) {
            Decision::Wait(why) => Ok(BootstrapStep::Waiting(why)),
            Decision::WaitForAdd(why) => Ok(BootstrapStep::WaitingForAdd(why)),
            Decision::Refuse(why) => Err(BootstrapError::Refused(why)),
            Decision::Initialize(members) => {
                let cluster_id = self
                    .store
                    .ensure_cluster_id()
                    .await
                    .map_err(BootstrapError::Storage)?;
                match self.bootstrap_cluster(&members).await {
                    Ok(()) => Ok(BootstrapStep::Initialized {
                        cluster_id,
                        members: members.len(),
                    }),
                    Err(e) => Ok(BootstrapStep::Waiting(format!("initialize failed: {e}"))),
                }
            }
        }
    }

    /// Run [`first_bootstrap_step`](Self::first_bootstrap_step) every
    /// `timing.poll` until this node holds Raft state (it formed the cluster or
    /// was adopted into it), however long that takes: a node that starts after
    /// `timing.window` still makes the cluster form. Returns `Err` on a refusal,
    /// which the caller must treat as fatal.
    ///
    /// Logging: a changed waiting reason is logged at INFO; when `window` has
    /// passed without a cluster, one WARN, then a WARN every `timing.reminder`.
    /// A node that waits to be added (a cluster exists and does not list it)
    /// has the `member add` command in both. With mTLS the node cannot see the
    /// cluster, so the WARN of a node without Raft state prints the command as
    /// a hint.
    pub async fn drive_first_bootstrap(
        &self,
        self_addr: &str,
        partner_addrs: &[String],
        timing: FirstBootstrapTiming,
    ) -> std::result::Result<(), BootstrapError> {
        let start = tokio::time::Instant::now();
        let mut last_waiting = String::new();
        let mut window_warned = false;
        let mut last_reminder = start;
        // Extra text of the WARN lines: the command, or the mTLS hint.
        let mut warn_note = String::new();
        let mut waiting_for_add = false;
        while self.store.is_pristine().await {
            match self.first_bootstrap_step(self_addr, partner_addrs).await? {
                BootstrapStep::Initialized {
                    cluster_id,
                    members,
                } => info!(
                    cluster_id = %format!("{cluster_id:032x}"),
                    "Raft cluster bootstrapped with {members} members"
                ),
                BootstrapStep::Waiting(why) => {
                    waiting_for_add = false;
                    warn_note = if self.tls_enabled {
                        format!(
                            "; if this node is meant to join an existing cluster: {}",
                            self.member_add_hint(self_addr)
                        )
                    } else {
                        String::new()
                    };
                    if why != last_waiting {
                        info!("Raft first bootstrap: {why}");
                        last_waiting = why;
                    }
                }
                BootstrapStep::WaitingForAdd(why) => {
                    waiting_for_add = true;
                    warn_note = format!("; {}", self.member_add_hint(self_addr));
                    if why != last_waiting {
                        info!("Raft first bootstrap: {why}{warn_note}");
                        last_waiting = why;
                    }
                }
            }
            let now = tokio::time::Instant::now();
            if now.duration_since(start) >= timing.window && self.store.is_pristine().await {
                if !window_warned {
                    window_warned = true;
                    last_reminder = now;
                    if waiting_for_add {
                        warn!(
                            "Raft first bootstrap not finished after {:?}: {last_waiting}{warn_note}",
                            timing.window
                        );
                    } else {
                        warn!(
                            "Raft first bootstrap not finished after {:?}: still polling the partners ({last_waiting}); \
                             start the missing nodes, no restart is needed{warn_note}",
                            timing.window
                        );
                    }
                } else if now.duration_since(last_reminder) >= timing.reminder {
                    last_reminder = now;
                    warn!("Raft first bootstrap still waiting: {last_waiting}{warn_note}");
                }
            }
            tokio::time::sleep(timing.poll).await;
        }
        Ok(())
    }
    /// The command that adds this node, with its name, address and node id,
    /// for the logs of a node that waits to be added.
    fn member_add_hint(&self, self_addr: &str) -> String {
        let id = crate::bootstrap::fmt_node_id(self.store.identity().node_id);
        member_add_hint(&self.node_name, self_addr, &id)
    }

    /// Startup check of a node with a cluster id: its own entry in the local
    /// membership must carry `self_addr` (see
    /// [`check_own_address`](crate::bootstrap::check_own_address)). The error is
    /// the text to log; the caller exits.
    pub async fn check_own_address(&self, self_addr: &str) -> std::result::Result<(), String> {
        let identity = self.store.identity();
        if identity.cluster_id.is_none() {
            return Ok(());
        }
        let membership = self.store.stored_membership().await;
        crate::bootstrap::check_own_address(identity.node_id, self_addr, &membership)
    }

    /// Startup check of a node with a cluster id: one identify round with the
    /// partners, refused when a reachable partner reports another cluster id.
    /// Unreachable partners do not matter, so restarting while the others are
    /// down (a full-cluster restart) is not blocked. Nodes without a cluster
    /// id are checked by the first bootstrap instead.
    pub async fn check_peer_cluster_ids(
        &self,
        partner_addrs: &[String],
    ) -> std::result::Result<(), String> {
        let Some(local) = self.store.identity().cluster_id else {
            return Ok(());
        };
        let mut partners = partner_addrs.to_vec();
        partners.sort();
        partners.dedup();
        let answers = self.identify_all(&partners).await;
        crate::bootstrap::check_cluster_id(local, &answers)
    }

    /// `GET /raft/identify` on every address, concurrently. A peer that does
    /// not answer in time, or answers badly, is `None`.
    async fn identify_all(
        &self,
        addrs: &[String],
    ) -> Vec<(String, Option<crate::bootstrap::IdentifyResponse>)> {
        let mut tasks = tokio::task::JoinSet::new();
        for (i, addr) in addrs.iter().enumerate() {
            let client = self.http_client.clone();
            let scheme = if self.tls_enabled { "https" } else { "http" };
            let url = format!("{scheme}://{addr}/raft/identify");
            tasks.spawn(async move {
                let answer = async {
                    client
                        .get(&url)
                        .timeout(std::time::Duration::from_secs(2))
                        .send()
                        .await
                        .ok()?
                        .error_for_status()
                        .ok()?
                        .json::<crate::bootstrap::IdentifyResponse>()
                        .await
                        .ok()
                }
                .await;
                (i, answer)
            });
        }
        let mut answers: Vec<_> = addrs.iter().map(|a| (a.clone(), None)).collect();
        while let Some(done) = tasks.join_next().await {
            if let Ok((i, answer)) = done {
                answers[i].1 = answer;
            }
        }
        answers
    }

    /// Check if a Raft client_write error is a ForwardToLeader redirect.
    /// This indicates the cluster has a known leader - the node is just not it.
    fn is_forward_to_leader(
        err: &openraft::error::RaftError<
            NodeId,
            openraft::error::ClientWriteError<NodeId, BasicNode>,
        >,
    ) -> bool {
        matches!(
            err,
            openraft::error::RaftError::APIError(
                openraft::error::ClientWriteError::ForwardToLeader(_)
            )
        )
    }

    /// Wait until the Raft cluster has a leader (blocking with timeout)
    pub async fn wait_for_leader(&self, timeout_secs: u64) -> Result<()> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
        loop {
            // Check if Raft reports a leader in metrics
            let has_leader = {
                let metrics = self.raft.metrics().borrow().clone();
                metrics.current_leader.is_some()
            };

            if has_leader {
                // Verify the leader is actually functional by attempting a lightweight write.
                // This ensures Raft quorum is established and not just stale persisted state.
                use crate::state_machine::Request;
                let test_req = Request::Set {
                    key: format!("{}__health_check", self.base_path),
                    value: "ok".to_string(),
                    ttl: Some(5), // 5 second TTL, auto-expires
                    prev_exist: None,
                    prev_value: None,
                    prev_version: None,
                    now: current_millis(),
                };
                match tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    self.raft
                        .client_write(stamp_leader_time(test_req, current_millis())),
                )
                .await
                {
                    Ok(Ok(_)) => return Ok(()),
                    Ok(Err(ref e)) if Self::is_forward_to_leader(e) => {
                        return Ok(());
                    }
                    _ => {
                        // Leader reported but can't write — election not complete
                    }
                }
            }

            if tokio::time::Instant::now() >= deadline {
                return Err(Error::Timeout("Raft cluster has no leader".into()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }

    /// Wake up any watchers
    pub fn wake(&self) {
        self.notify.notify_one();
    }

    // ─────────── Key path helpers ───────────

    fn leader_path(&self) -> String {
        format!("{}leader", self.base_path)
    }

    fn members_path(&self) -> String {
        format!("{}members/", self.base_path)
    }

    fn member_path(&self) -> String {
        format!("{}members/{}", self.base_path, self.node_name)
    }

    fn initialize_path(&self) -> String {
        format!("{}initialize", self.base_path)
    }

    fn config_path(&self) -> String {
        format!("{}config", self.base_path)
    }

    fn sync_path(&self) -> String {
        format!("{}sync", self.base_path)
    }

    fn failover_path(&self) -> String {
        format!("{}failover", self.base_path)
    }
    /// One-shot quorum recovery grant (TTL = lock ttl).
    fn recovery_path(&self) -> String {
        format!("{}recovery", self.base_path)
    }

    /// Persistent cluster timeline (D6): no TTL, never lowered.
    /// The rolling restart plan record (no TTL).
    fn restart_plan_path(&self) -> String {
        format!("{}restart_plan", self.base_path)
    }
    /// Persistent cluster history (no TTL, capped by `History`).
    fn history_path(&self) -> String {
        format!("{}history", self.base_path)
    }

    fn timeline_path(&self) -> String {
        format!("{}timeline", self.base_path)
    }
    /// The removed-node record. It is the key the store watches for
    /// tombstones (`/{namespace}/{scope}/removed_nodes`).
    fn removed_path(&self) -> String {
        format!("{}removed_nodes", self.base_path)
    }
    /// The marker of a removal in progress; no TTL.
    fn change_path(&self) -> String {
        format!("{}membership_change", self.base_path)
    }

    // ─────────── Internal helpers ───────────

    /// Propose a write to the Raft cluster and wait for commit, at most
    /// `retry_timeout`. openraft 0.9 has no check-quorum: a Raft leader cut
    /// off from the majority never steps down, and its `client_write` only
    /// returns after the partition heals. Without this bound a lock renewal
    /// on such a node would hang and the HA loop would never demote.
    ///
    /// A write that times out may still commit later. That is safe: every
    /// lock write is a CAS ordered in the Raft log, so a late renewal either
    /// fails against a newer holder or extends a lock nobody else took.
    ///
    /// Inside that bound a missing or gone Raft leader is waited for (see
    /// `propose_unbounded`).
    async fn propose(&self, request: Request) -> Result<Response> {
        bounded_write(self.write_timeout(), self.propose_unbounded(request)).await
    }

    /// The leader-lock renewal: a set with `prev_value` = this node (CAS, only
    /// the holder can renew).
    fn renewal_request(&self) -> Request {
        Request::Set {
            key: self.leader_path(),
            value: self.node_name.clone(),
            ttl: Some(self.lock_ttl()),
            prev_exist: None,
            prev_value: Some(self.node_name.clone()),
            prev_version: None,
            now: current_millis(),
        }
    }

    /// Whether a renewal's answer means the lock is still ours.
    fn renewal_landed(&self, response: Response) -> bool {
        match response {
            Response::Ok { .. } => true,
            Response::NotChanged => {
                error!(node = %self.node_name, "Failed to renew leader lock — lost leadership");
                false
            }
        }
    }

    /// The retry loop behind `propose`. A write that did not reach a Raft
    /// leader (no leader known, the old leader's port refused the connection,
    /// or it answered `ForwardToLeader`) is repeated every
    /// `FORWARD_RETRY_INTERVAL`: local `client_write` first, then a forward to
    /// the leader named by the current metrics. A write whose outcome is
    /// unknown (the request may have been appended) is repeated only when
    /// `repeat_is_harmless`. The loop has no bound of its own; `propose` cuts
    /// it at `retry_timeout`, which is safe because every await is cancel-safe.
    async fn propose_unbounded(&self, request: Request) -> Result<Response> {
        let started = tokio::time::Instant::now();
        let mut retries = 0u32;
        loop {
            let reason = match self.attempt_once(&request).await {
                Attempt::Done(resp) => {
                    if retries > 0 {
                        info!(
                            "DCS write succeeded after {retries} retries in {} ms",
                            started.elapsed().as_millis()
                        );
                    }
                    return Ok(resp);
                }
                Attempt::Failed(e) => return Err(e),
                Attempt::NotApplied(reason) => reason,
                Attempt::Unknown(e) => {
                    if !repeat_is_harmless(&request) {
                        return Err(e);
                    }
                    e.to_string()
                }
            };
            retries += 1;
            debug!("DCS write retry {retries}: {reason}");
            tokio::time::sleep(FORWARD_RETRY_INTERVAL).await;
        }
    }
    /// One write attempt: local `client_write`, then a forward to the leader
    /// named by the metrics when this node is not the leader.
    async fn attempt_once(&self, request: &Request) -> Attempt {
        // Stamp only the copy this node appends. A forwarded request is stamped
        // again by the leader in `handle_client_write`, so a follower's clock
        // never becomes the log entry's `now`.
        let result = self
            .raft
            .client_write(stamp_leader_time(request.clone(), current_millis()))
            .await;
        match result {
            Ok(resp) => Attempt::Done(resp.data),
            Err(e) if Self::is_forward_to_leader(&e) => {
                let current_leader = self.raft.metrics().borrow().current_leader;
                match current_leader {
                    Some(leader_id) => self.forward_to_leader(leader_id, request).await,
                    None => Attempt::NotApplied("no Raft leader".into()),
                }
            }
            Err(e) => Attempt::Failed(Error::Dcs(format!("Raft write failed: {e}"))),
        }
    }
    /// Forward a write request to the current Raft leader via HTTP
    async fn forward_to_leader(&self, leader_id: NodeId, request: &Request) -> Attempt {
        // Get leader's address from Raft membership
        let leader_node = {
            let metrics = self.raft.metrics().borrow().clone();
            metrics
                .membership_config
                .membership()
                .nodes()
                .find(|(id, _)| **id == leader_id)
                .map(|(_, node)| node.clone())
        };
        let leader_addr = match leader_node {
            Some(node) => {
                if node.addr.starts_with("http") {
                    node.addr
                } else if self.tls_enabled {
                    format!("https://{}", node.addr)
                } else {
                    format!("http://{}", node.addr)
                }
            }
            None => return Attempt::NotApplied("Cannot find Raft leader address".into()),
        };
        let exchange = self.post_client_write(leader_id, leader_addr, request);
        if !repeat_is_harmless(request) {
            return exchange.await;
        }
        // A leader that died does not answer, and the request waits on a
        // connection nobody will close (a SIGKILLed container's address is
        // gone, so there is no reset). A write that is safe to repeat (the
        // lock renewal among them) stops waiting as soon as this node's Raft
        // metrics no longer name that leader, and the retry loop sends it to
        // whoever leads now. Other writes keep waiting as before: abandoning
        // them would turn a slow answer into a failure.
        tokio::select! {
            attempt = exchange => attempt,
            () = leader_changed(self.raft.metrics(), leader_id) => Attempt::Unknown(Error::Dcs(format!(
                "Forward to leader abandoned: Raft leader {leader_id} is no longer the leader this node sees"
            ))),
        }
    }

    /// POST `request` to the leader's `/raft/client-write` and classify the
    /// answer.
    async fn post_client_write(
        &self,
        leader_id: NodeId,
        leader_addr: String,
        request: &Request,
    ) -> Attempt {
        let url = format!("{leader_addr}/raft/client-write");
        let req = crate::network::with_identity_headers(
            self.http_client.post(&url),
            Some(&self.store),
            leader_id,
        );
        let resp = match req.json(request).send().await {
            Ok(resp) => resp,
            Err(e) => {
                let err = Error::Dcs(format!("Forward to leader failed: {e}"));
                // A refused connection means the request never left.
                return if e.is_connect() {
                    Attempt::NotApplied(err.to_string())
                } else {
                    Attempt::Unknown(err)
                };
            }
        };
        if resp.status().is_success() {
            match resp.json::<Response>().await {
                Ok(response) => Attempt::Done(response),
                Err(e) => Attempt::Unknown(Error::Dcs(format!("Parse leader response: {e}"))),
            }
        } else {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            let err = Error::Dcs(format!("Leader rejected write: {text}"));
            if status == reqwest::StatusCode::CONFLICT {
                // Refused on identity before the write was looked at.
                if text.starts_with(crate::network::REMOVED_PREFIX) {
                    self.store.set_raft_removed(true);
                    // A removed node retries every write every 250 ms: one
                    // line per leader and 30 s, like the Raft RPC refusals.
                    if FORWARD_REMOVED_LOG.should_log(&leader_addr, std::time::Instant::now()) {
                        warn!(
                            "Forwarded write rejected by the Raft leader at {leader_addr} (409): {text} \
                             (further rejections from this leader are not logged for {:?})",
                            crate::raft_server::REJECT_LOG_INTERVAL
                        );
                    }
                } else {
                    warn!(
                        "Forwarded write rejected by the Raft leader at {leader_addr} (409): {text}"
                    );
                }
                Attempt::NotApplied(err.to_string())
            } else if is_not_leader_rejection(status, &text) {
                Attempt::NotApplied(err.to_string())
            } else {
                Attempt::Unknown(err)
            }
        }
    }
}
/// Resolves once `metrics` no longer name `leader` as the current Raft leader
/// (a new election started or another node won). Never resolves while they
/// do, or when the metrics channel is closed.
async fn leader_changed<T>(mut metrics: tokio::sync::watch::Receiver<T>, leader: NodeId)
where
    T: CurrentLeader,
{
    loop {
        if metrics.borrow_and_update().current_leader() != Some(leader) {
            return;
        }
        if metrics.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}
/// The current Raft leader named by a metrics value (a trait so the wait above
/// can be tested without a Raft node).
trait CurrentLeader {
    fn current_leader(&self) -> Option<NodeId>;
}
impl CurrentLeader for openraft::RaftMetrics<NodeId, openraft::BasicNode> {
    fn current_leader(&self) -> Option<NodeId> {
        self.current_leader
    }
}
/// Rate limit of the forwarded-write refusals of a removed node.
static FORWARD_REMOVED_LOG: std::sync::LazyLock<crate::raft_server::RejectLog> =
    std::sync::LazyLock::new(|| {
        crate::raft_server::RejectLog::new(crate::raft_server::REJECT_LOG_INTERVAL)
    });
/// How long `member_add` waits for a Raft leader to take the request.
const LEADER_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
/// Upper bound for a forwarded membership operation.
const FORWARD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
/// Upper bound for a forwarded remove: the wait for the drain (30 s), the
/// membership change (10 s) and the bookkeeping writes after it.
const REMOVE_FORWARD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

fn op_error(code: MemberOpCode, message: impl Into<String>) -> MemberOpError {
    MemberOpError::new(code, message, serde_json::Value::Null)
}

fn raft_unavailable(message: impl Into<String>) -> MemberOpError {
    op_error(MemberOpCode::RaftUnavailable, message)
}

impl RaftDcs {
    /// `member add` on this node, which must be the Raft leader (else the
    /// error is `not_raft_leader`). Steps, each ending the call on failure and
    /// leaving nothing behind until `add_learner`:
    ///
    /// 1. linearizable read of the leadership;
    /// 2. a repeat of an earlier add answers `already_member` (read-only, so
    ///    a repeat after a leader change is not refused by a passing health
    ///    condition);
    /// 3. the health conditions, then the id / address / name conflicts;
    /// 4. identify the joining node and compare it with the request;
    /// 5. `add_learner` without waiting for the learner to catch up.
    pub(crate) async fn member_add_local(
        &self,
        req: &AddMemberRequest,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        req.validate()?;
        let target = AddTarget::from_request(req)
            .ok_or_else(|| op_error(MemberOpCode::InvalidRequest, "invalid request"))?;
        let Ok(_change) = self.membership_lock.try_lock() else {
            return Err(MemberOpError::with_reason(
                MemberOpCode::MemberChangeRefused,
                "change_in_progress",
                "another membership change is running on this node",
                serde_json::json!({}),
            ));
        };
        match tokio::time::timeout(self.write_timeout(), self.raft.ensure_linearizable()).await {
            Err(_) => return Err(raft_unavailable("the Raft leader check timed out")),
            Ok(Ok(_)) => {}
            Ok(Err(openraft::error::RaftError::APIError(
                openraft::error::CheckIsLeaderError::ForwardToLeader(_),
            ))) => {
                return Err(op_error(
                    MemberOpCode::NotRaftLeader,
                    "this node is not the Raft leader",
                ));
            }
            Ok(Err(e)) => return Err(raft_unavailable(format!("Raft leader check failed: {e}"))),
        }
        self.finish_pending_removal().await?;
        let (nodes, learners) = {
            let metrics = self.raft.metrics().borrow().clone();
            let membership = metrics.membership_config.membership();
            let nodes: Vec<(NodeId, String)> = membership
                .nodes()
                .map(|(id, n)| (*id, n.addr.clone()))
                .collect();
            let learners: Vec<NodeId> = membership.learner_ids().collect();
            (nodes, learners)
        };
        let cluster = self
            .get_cluster()
            .await
            .map_err(|e| raft_unavailable(format!("cannot read the cluster state: {e}")))?;
        if is_replay(&target, &nodes, &cluster.members) {
            return Ok(self.add_reply(
                &target,
                OUTCOME_ALREADY_MEMBER,
                !learners.contains(&target.node_id),
            ));
        }
        check_add_preconditions(&cluster, &self.metrics_summary().await)
            .map_err(|r| r.into_error())?;
        check_conflicts(&target, &nodes, &cluster.members, &|id| {
            self.store.is_tombstoned(id)
        })
        .map_err(|r| r.into_error())?;
        let answer = self
            .identify_all(std::slice::from_ref(&target.addr))
            .await
            .pop()
            .and_then(|(_, answer)| answer)
            .ok_or_else(|| {
                MemberOpError::new(
                    MemberOpCode::JoinerUnreachable,
                    format!(
                        "the node at {} did not answer /raft/identify within 2 seconds; \
                         is it running and does its partner_addrs list the cluster?",
                        target.addr
                    ),
                    serde_json::json!({ "addr": target.addr }),
                )
            })?;
        let verdict = check_joiner(
            &answer,
            req,
            self.store.identity().cluster_id,
            learners.contains(&target.node_id),
        )?;
        if verdict == JoinerVerdict::AlreadyLearner {
            return Ok(self.add_reply(&target, OUTCOME_ALREADY_MEMBER, false));
        }
        let added = tokio::time::timeout(
            self.write_timeout(),
            self.raft
                .add_learner(target.node_id, BasicNode::new(&target.addr), false),
        )
        .await;
        match added {
            Err(_) => Err(raft_unavailable("adding the learner timed out")),
            Ok(Ok(_)) => {
                info!(
                    node_id = %fmt_node_id(target.node_id),
                    name = %target.name,
                    addr = %target.addr,
                    "Added Raft learner"
                );
                Ok(self.add_reply(&target, OUTCOME_ADDED, false))
            }
            Ok(Err(openraft::error::RaftError::APIError(
                openraft::error::ClientWriteError::ChangeMembershipError(
                    openraft::error::ChangeMembershipError::InProgress(_),
                ),
            ))) => Err(MemberOpError::with_reason(
                MemberOpCode::MemberChangeRefused,
                "change_in_progress",
                "a membership change is still in progress",
                serde_json::json!({}),
            )),
            Ok(Err(openraft::error::RaftError::APIError(
                openraft::error::ClientWriteError::ForwardToLeader(_),
            ))) => Err(op_error(
                MemberOpCode::NotRaftLeader,
                "this node is not the Raft leader",
            )),
            Ok(Err(e)) => Err(raft_unavailable(format!("adding the learner failed: {e}"))),
        }
    }

    /// Run a membership operation on the Raft leader: here when this node
    /// leads, else forwarded. Waits up to [`LEADER_WAIT`] for a leader.
    async fn member_op(
        &self,
        op: crate::raft_server::MemberOpRequest,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        // A node that the cluster refuses as removed, or whose membership no
        // longer lists it (a former Raft leader that removed itself knows no
        // leader to forward to), sends the operator elsewhere at once.
        {
            let metrics = self.raft.metrics().borrow().clone();
            let membership = metrics.membership_config.membership();
            let removed = self.store.raft_removed()
                || (membership.nodes().next().is_some()
                    && membership.get_node(&metrics.id).is_none());
            if removed {
                return Err(op_error(
                    MemberOpCode::NodeRemoved,
                    "this node was removed from the cluster; repeat the command against another node",
                ));
            }
        }
        let deadline = tokio::time::Instant::now() + LEADER_WAIT;
        loop {
            let (is_leader, leader) = {
                let metrics = self.raft.metrics().borrow().clone();
                (
                    metrics.state == openraft::ServerState::Leader,
                    metrics.current_leader,
                )
            };
            let outcome = if is_leader {
                Some(self.member_op_local(&op).await)
            } else if let Some(leader_id) = leader {
                let limit = match op {
                    crate::raft_server::MemberOpRequest::Remove { .. } => REMOVE_FORWARD_TIMEOUT,
                    _ => FORWARD_TIMEOUT,
                };
                Some(self.forward_member_op(leader_id, &op, limit).await)
            } else {
                None
            };
            match outcome {
                Some(Err(e)) if e.code == MemberOpCode::NotRaftLeader => {}
                Some(result) => return result,
                None => {}
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(MemberOpError::new(
                    MemberOpCode::NoRaftLeader,
                    "no Raft leader could take the request within 5 seconds",
                    serde_json::Value::Null,
                ));
            }
            tokio::time::sleep(FORWARD_RETRY_INTERVAL).await;
        }
    }
    /// Run a membership operation on this node, which must be the Raft leader.
    pub(crate) async fn member_op_local(
        &self,
        op: &crate::raft_server::MemberOpRequest,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        use crate::raft_server::MemberOpRequest;
        match op {
            MemberOpRequest::Add(req) => self.member_add_local(req).await,
            MemberOpRequest::Promote { node_id } => self.member_promote_local(node_id).await,
            MemberOpRequest::Remove { node_id, name } => {
                self.member_remove_local(node_id, name).await
            }
            MemberOpRequest::Cancel => self.member_cancel_local().await,
        }
    }
    fn add_reply(&self, target: &AddTarget, outcome: &str, voter: bool) -> MemberOpOk {
        let role = if voter { "voter" } else { "learner" };
        MemberOpOk {
            code: outcome.to_string(),
            message: if outcome == OUTCOME_ADDED {
                format!(
                    "node {} added as a learner; it becomes a voter only when promoted",
                    target.name
                )
            } else {
                format!("node {} is already a {role}", target.name)
            },
            node_id: Some(fmt_node_id(target.node_id)),
            name: Some(target.name.clone()),
            addr: Some(target.addr.clone()),
            role: Some(role.to_string()),
            change: None,
            notices: Vec::new(),
        }
    }

    /// The marker key as the local state machine has it.
    async fn read_marker(&self) -> MarkerRead {
        match self.store.get(&self.change_path()).await {
            Some(entry) => MarkerRead::parse(&entry.value),
            None => MarkerRead::Absent,
        }
    }
    /// The facts about the Raft group that `check_add_preconditions` reads.
    async fn metrics_summary(&self) -> MetricsSummary {
        let marker = self.read_marker().await;
        let metrics = self.raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        let last = metrics.last_log_index.unwrap_or(0);
        let voters = membership
            .voter_ids()
            .map(|id| {
                let lag = if id == metrics.id {
                    Some(0)
                } else {
                    metrics
                        .replication
                        .as_ref()
                        .and_then(|r| r.get(&id))
                        .and_then(|matched| matched.as_ref())
                        .map(|m| last.saturating_sub(m.index))
                };
                (id, lag)
            })
            .collect();
        MetricsSummary {
            joint: membership.get_joint_config().len() > 1,
            voters,
            node_count: membership.nodes().count(),
            marker,
        }
    }

    /// `scheme://host:port` of the Raft node `id`, from the current
    /// membership.
    fn leader_base_url(&self, id: NodeId) -> Option<String> {
        let metrics = self.raft.metrics().borrow().clone();
        let addr = metrics
            .membership_config
            .membership()
            .nodes()
            .find(|(n, _)| **n == id)
            .map(|(_, node)| node.addr.clone())?;
        Some(if addr.starts_with("http") {
            addr
        } else if self.tls_enabled {
            format!("https://{addr}")
        } else {
            format!("http://{addr}")
        })
    }

    /// Send a membership operation to the Raft leader `leader_id` and return
    /// its answer unchanged. A leader that cannot be reached, does not answer
    /// within 15 seconds or answers something unreadable is
    /// `raft_unavailable`; the caller may repeat the operation, which is
    /// idempotent.
    async fn forward_member_op(
        &self,
        leader_id: NodeId,
        body: &crate::raft_server::MemberOpRequest,
        limit: std::time::Duration,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        let Some(base) = self.leader_base_url(leader_id) else {
            return Err(op_error(
                MemberOpCode::NotRaftLeader,
                "the Raft leader's address is not known",
            ));
        };
        let resp = crate::network::with_identity_headers(
            self.http_client.post(format!("{base}/raft/member-op")),
            Some(&self.store),
            leader_id,
        )
        .timeout(limit)
        .json(body)
        .send()
        .await
        .map_err(|e| raft_unavailable(format!("cannot reach the Raft leader: {e}")))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| raft_unavailable(format!("cannot read the Raft leader's answer: {e}")))?;
        if status.is_success() {
            serde_json::from_str::<MemberOpOk>(&text).map_err(|e| {
                raft_unavailable(format!("unreadable answer from the Raft leader: {e}"))
            })
        } else {
            if status == reqwest::StatusCode::CONFLICT
                && text.starts_with(crate::network::REMOVED_PREFIX)
            {
                // The removed-node record refused this node's own request:
                // it was removed. Another node has to take the command.
                self.store.set_raft_removed(true);
                return Err(op_error(
                    MemberOpCode::NodeRemoved,
                    "this node was removed from the cluster; repeat the command against another node",
                ));
            }
            match serde_json::from_str::<MemberOpError>(&text) {
                Ok(e) => Err(e),
                Err(_) => Err(raft_unavailable(format!(
                    "the Raft leader refused the request ({status}): {text}"
                ))),
            }
        }
    }
}

/// Pause between write attempts while no Raft leader accepts the write.
const FORWARD_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);
/// Result of one write attempt in `propose_unbounded`.
enum Attempt {
    /// Committed and applied.
    Done(Response),
    /// Definitely not appended (no leader, connection refused, the contacted
    /// node answered `ForwardToLeader`). Any request may be repeated.
    NotApplied(String),
    /// The request may have been appended. Repeat only if harmless.
    Unknown(Error),
    /// A local Raft error that a retry does not cure.
    Failed(Error),
}
/// A repeat of an already committed write must give the same answer. True for
/// unconditional sets and for `prev_value` renewals (lock renewal, member
/// touch, sync/failover/config). False for existence or version CAS
/// (acquire, initialize, timeline, history) and deletes: a repeat after a
/// commit returns `NotChanged`, which callers read as "someone else won".
fn repeat_is_harmless(request: &Request) -> bool {
    matches!(
        request,
        Request::Set {
            prev_exist: None,
            prev_version: None,
            ..
        }
    )
}
/// The contacted node is not the Raft leader (its `ForwardToLeader`), so it
/// appended nothing.
/// The longest a Raft leader may go without a quorum acknowledgement
/// and still count as confirmed: the election timeout ceiling (3000 ms). A
/// follower in the majority hears a heartbeat every 500 ms; past this bound
/// the majority has elected another leader or this leader is cut off.
const QUORUM_ACK_MAX_MS: u64 = 3000;
/// The log text for a node that waits to be added: the command a cluster
/// member runs, with this node's name, address and node id.
fn member_add_hint(name: &str, self_addr: &str, node_id: &str) -> String {
    format!(
        "to add it, a cluster member runs `pg-ha-ctl member add --name {name} --addr {self_addr} --node-id {node_id}`"
    )
}
/// How a node stands towards the Raft leader, for [`raft_quorum_confirmed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RaftRole {
    /// Raft leader; `quorum_ack_ms` is the time since a quorum acknowledged it.
    Leader { quorum_ack_ms: Option<u64> },
    /// Voting member that is not the leader.
    Follower { knows_leader: bool },
    /// Non-voting member. openraft never starts an election on a learner, so
    /// its `current_leader` stays at the last value when the leader stops
    /// sending; only the time since the leader's last append or snapshot tells.
    Learner { leader_contact_ms: Option<u64> },
}
/// The condition behind [`DcsAdapter::quorum_confirmed`]. A follower
/// is confirmed while it knows a current leader (openraft clears it when the
/// election timeout fires without heartbeats). A leader is confirmed only
/// while a quorum acknowledged it within [`QUORUM_ACK_MAX_MS`]: openraft 0.9
/// keeps a minority leader in place (R19), so `current_leader` alone is not
/// enough there. A learner is confirmed only while the leader reached it
/// within the same bound (the leader sends a heartbeat every 500 ms).
fn raft_quorum_confirmed(role: RaftRole) -> bool {
    match role {
        RaftRole::Leader { quorum_ack_ms } => {
            quorum_ack_ms.is_some_and(|ms| ms <= QUORUM_ACK_MAX_MS)
        }
        RaftRole::Follower { knows_leader } => knows_leader,
        RaftRole::Learner { leader_contact_ms } => {
            leader_contact_ms.is_some_and(|ms| ms <= QUORUM_ACK_MAX_MS)
        }
    }
}
fn is_not_leader_rejection(status: reqwest::StatusCode, body: &str) -> bool {
    status == reqwest::StatusCode::SERVICE_UNAVAILABLE && body.contains("forward")
}
#[async_trait::async_trait]
impl DcsAdapter for RaftDcs {
    async fn get_cluster(&self) -> Result<Cluster> {
        // A learner that lost the Raft leader holds an old copy of the state:
        // the lock may look held, or expired, long after it changed. Refuse to
        // present it; the HA loop treats an error as "DCS unreachable" and
        // does not start an election on it. Voters and the leader are not
        // affected.
        if let RaftRole::Learner { leader_contact_ms } = self.raft_role()
            && !leader_contact_ms.is_some_and(|ms| ms <= QUORUM_ACK_MAX_MS)
        {
            return Err(Error::Dcs(match leader_contact_ms {
                Some(ms) => format!("no contact with the Raft leader for {ms} ms"),
                None => "no contact with the Raft leader since this node started".to_string(),
            }));
        }
        // Read leader key
        let leader = match self.store.get(&self.leader_path()).await {
            Some(entry) => Some(Leader {
                name: entry.value.clone(),
                version: entry.version,
            }),
            None => None,
        };

        // Read all member keys
        let member_entries = self.store.get_prefix(&self.members_path()).await;
        let mut members = Vec::new();
        for (key, entry) in &member_entries {
            let name = key.strip_prefix(&self.members_path()).unwrap_or(key);
            if let Ok(member) = serde_json::from_str::<Member>(&entry.value) {
                members.push(member);
            } else {
                // Fallback: treat value as minimal member data
                members.push(Member {
                    name: name.to_string(),
                    conn_url: String::new(),
                    api_url: String::new(),
                    state: MemberState::Unknown,
                    role: MemberRole::Uninitialized,
                    wal_position: None,
                    timeline: None,
                    tags: Default::default(),
                    version: None,
                    rewind_check: false,
                    lineage: None,
                    watchdog_failed: false,
                    node_id: None,
                    quorum_settled: None,
                    parameter_overrides: Vec::new(),
                });
            }
        }

        // A removal in progress: the node is seen as `nosync` and
        // `nofailover`. This is only the in-memory copy of this call; nothing
        // is written back. The quorum executor reads the member list like any
        // other and drops the node from the synchronous voter set the way it
        // does for an operator's `nosync` tag, which is the one path that
        // lowers `q` behind the mark gate. A marker that cannot be read
        // applies to nobody (a change in progress, not a drain).
        if let MarkerRead::Present { marker, .. } = self.read_marker().await {
            let target = marker.target().map(fmt_node_id);
            for m in &mut members {
                let hit = match (m.node_id.as_deref(), target.as_deref()) {
                    (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                    // A record without an id (older version): by name.
                    (None, _) => m.name.eq_ignore_ascii_case(&marker.name),
                    _ => false,
                };
                if hit {
                    m.tags
                        .insert("nosync".to_string(), serde_json::Value::Bool(true));
                    m.tags
                        .insert("nofailover".to_string(), serde_json::Value::Bool(true));
                }
            }
        }
        // Read initialize key
        let initialize = self
            .store
            .get(&self.initialize_path())
            .await
            .map(|e| e.value.clone());

        // Read failover key
        let failover = self
            .store
            .get(&self.failover_path())
            .await
            .and_then(|e| serde_json::from_str::<Failover>(&e.value).ok());

        // The recovery grant; a malformed value counts as absent.
        let recovery = self
            .store
            .get(&self.recovery_path())
            .await
            .and_then(|e| recovery_from_entry(&e.value, e.expire_at));
        // Read sync key
        let sync_state = self
            .store
            .get(&self.sync_path())
            .await
            .and_then(|e| serde_json::from_str::<SyncState>(&e.value).ok());

        // Read config key
        let config = self
            .store
            .get(&self.config_path())
            .await
            .map(|e| ClusterConfig {
                version: e.version,
                data: serde_json::from_str(&e.value).unwrap_or_default(),
            });

        // Read the persistent cluster timeline key (D6)
        let timeline = self
            .store
            .get(&self.timeline_path())
            .await
            .map_or(ClusterTimeline::Absent, |e| {
                ClusterTimeline::parse(&e.value, e.version)
            });

        let history = self
            .store
            .get(&self.history_path())
            .await
            .map(|e| History::from_json(&e.value).into_entries())
            .unwrap_or_default();
        let restart_plan = self
            .store
            .get(&self.restart_plan_path())
            .await
            .and_then(|e| {
                serde_json::from_str::<RestartPlan>(&e.value)
                    .ok()
                    .map(|p| (p, e.version))
            });
        // Every node of the Raft membership, voters and learners: each can
        // publish timeline evidence (a learner may be a PG primary).
        let dcs_nodes = Some(
            self.raft
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .nodes()
                .count(),
        );

        Ok(Cluster {
            leader,
            members,
            initialize,
            config,
            sync_state,
            failover,
            history,
            timeline,
            dcs_nodes,
            recovery,
            restart_plan,
        })
    }

    async fn attempt_to_acquire_leader(&self) -> Result<bool> {
        let request = Request::Set {
            key: self.leader_path(),
            value: self.node_name.clone(),
            ttl: Some(self.lock_ttl()),
            prev_exist: Some(false), // Only succeed if key does NOT exist
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };

        match self.propose(request).await? {
            Response::Ok { .. } => {
                info!(node = %self.node_name, "Acquired leader lock");
                Ok(true)
            }
            Response::NotChanged => {
                debug!(node = %self.node_name, "Leader lock already held by another node");
                Ok(false)
            }
        }
    }

    async fn update_leader(&self, _leader: &Leader) -> Result<bool> {
        let response = self.propose(self.renewal_request()).await?;
        Ok(self.renewal_landed(response))
    }

    async fn update_leader_within(
        &self,
        _leader: &Leader,
        limit: std::time::Duration,
    ) -> Result<bool> {
        let response = bounded_write_for(
            limit,
            "the rest of the leader lease",
            self.propose_unbounded(self.renewal_request()),
        )
        .await?;
        Ok(self.renewal_landed(response))
    }

    async fn delete_leader(&self, _leader: &Leader) -> Result<bool> {
        let request = Request::Delete {
            key: self.leader_path(),
            prev_value: Some(self.node_name.clone()), // CAS — only delete if we own it
            recursive: false,
        };

        match self.propose(request).await? {
            Response::Ok { .. } => {
                info!(node = %self.node_name, "Released leader lock");
                self.wake();
                Ok(true)
            }
            Response::NotChanged => Ok(false),
        }
    }

    async fn touch_member(&self, data: &serde_json::Value) -> Result<bool> {
        let mut data = data.clone();
        if let Some(obj) = data.as_object_mut() {
            obj.insert(
                "node_id".into(),
                crate::bootstrap::fmt_node_id(self.store.identity().node_id).into(),
            );
        }
        let value = serde_json::to_string(&data)
            .map_err(|e| Error::Dcs(format!("Serialize member data: {e}")))?;

        let request = Request::Set {
            key: self.member_path(),
            value,
            ttl: Some(self.lock_ttl()),
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };

        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => Ok(false),
        }
    }

    async fn initialize(&self, sysid: &str) -> Result<bool> {
        // Atomic create: only succeed if /initialize does not exist
        let request = Request::Set {
            key: self.initialize_path(),
            value: sysid.to_string(),
            ttl: None, // No expiry for initialize key
            prev_exist: Some(false),
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };

        match self.propose(request).await? {
            Response::Ok { .. } => {
                info!("Won cluster initialization race");
                Ok(true)
            }
            Response::NotChanged => Ok(false),
        }
    }

    async fn set_sync_value(&self, value: &str) -> Result<bool> {
        let request = Request::Set {
            key: self.sync_path(),
            value: value.to_string(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => Ok(false),
        }
    }
    async fn set_failover_value(&self, value: &str) -> Result<bool> {
        // A non-empty failover/switchover intent carries the cluster lease TTL
        // (the same source the leader lock uses, honoring dynamic `/config`
        // changes) so a stale intent — e.g. a named candidate that died or was
        // never a member — self-expires after ~ttl seconds instead of blocking
        // the cluster forever. The empty-string clear (election.rs after a
        // successful lock acquisition) keeps its existing behavior: it blanks
        // the key so it no longer parses as an intent.
        let ttl = (!value.is_empty()).then(|| self.lock_ttl());
        let request = Request::Set {
            key: self.failover_path(),
            value: value.to_string(),
            ttl,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => Ok(false),
        }
    }

    async fn create_recovery(&self, value: &str) -> Result<bool> {
        let request = recovery_create_request(
            self.recovery_path(),
            value,
            self.lock_ttl(),
            current_millis(),
        );
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => Ok(false),
        }
    }
    async fn delete_recovery(&self) -> Result<bool> {
        let request = Request::Delete {
            key: self.recovery_path(),
            prev_value: None,
            recursive: false,
        };
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => Ok(false),
        }
    }
    async fn set_config_value(&self, value: &str) -> Result<bool> {
        let request = Request::Set {
            key: self.config_path(),
            value: value.to_string(),
            ttl: None, // No TTL for config key
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => Ok(false),
        }
    }

    async fn get_config_value(&self) -> Result<Option<String>> {
        Ok(self
            .store
            .get(&self.config_path())
            .await
            .map(|e| e.value.clone()))
    }

    async fn read_config(&self) -> Result<Option<(String, u64)>> {
        Ok(self
            .store
            .get(&self.config_path())
            .await
            .map(|e| (e.value.clone(), e.version)))
    }
    async fn write_config(&self, value: &str, expected: Option<u64>) -> Result<bool> {
        let request = config_write_request(self.config_path(), value, expected, current_millis());
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => {
                debug!(?expected, "/config CAS not applied: changed since read");
                Ok(false)
            }
        }
    }
    async fn write_cluster_timeline(
        &self,
        record: &TimelineRecord,
        expected: Option<u64>,
    ) -> Result<bool> {
        let request =
            timeline_write_request(self.timeline_path(), record, expected, current_millis())?;
        match self.propose(request).await? {
            Response::Ok { .. } => {
                info!(
                    timeline = record.timeline,
                    begin = record.begin,
                    generation = record.generation,
                    pending = ?record.pending.as_ref().map(|p| &p.node),
                    "Recorded cluster timeline in DCS"
                );
                Ok(true)
            }
            Response::NotChanged => {
                debug!(?expected, "/timeline CAS not applied: changed since read");
                Ok(false)
            }
        }
    }

    async fn read_history(&self) -> Result<(Vec<HistoryEntry>, Option<u64>)> {
        Ok(self
            .store
            .get(&self.history_path())
            .await
            .map_or((Vec::new(), None), |e| {
                (History::from_json(&e.value).into_entries(), Some(e.version))
            }))
    }
    async fn write_history(&self, entries: &[HistoryEntry], expected: Option<u64>) -> Result<bool> {
        let request =
            history_write_request(self.history_path(), entries, expected, current_millis())?;
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => {
                debug!(?expected, "/history CAS not applied: changed since read");
                Ok(false)
            }
        }
    }
    async fn read_restart_plan(&self) -> Result<Option<(RestartPlan, u64)>> {
        let Some(entry) = self.store.get(&self.restart_plan_path()).await else {
            return Ok(None);
        };
        let plan = serde_json::from_str(&entry.value)
            .map_err(|e| Error::Dcs(format!("Parse /restart_plan: {e}")))?;
        Ok(Some((plan, entry.version)))
    }
    async fn write_restart_plan(&self, plan: &RestartPlan, expected: Option<u64>) -> Result<bool> {
        let request =
            restart_plan_write_request(self.restart_plan_path(), plan, expected, current_millis())?;
        match self.propose(request).await? {
            Response::Ok { .. } => Ok(true),
            Response::NotChanged => {
                debug!(
                    ?expected,
                    "/restart_plan CAS not applied: changed since read"
                );
                Ok(false)
            }
        }
    }
    fn ttl(&self) -> u64 {
        self.lock_ttl()
    }

    fn loop_wait(&self) -> u64 {
        self.loop_wait
    }
    async fn member_add(
        &self,
        req: &AddMemberRequest,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        self.member_op(crate::raft_server::MemberOpRequest::Add(req.clone()))
            .await
    }
    async fn member_promote(
        &self,
        node_id: &str,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        self.member_op(crate::raft_server::MemberOpRequest::Promote {
            node_id: node_id.to_string(),
        })
        .await
    }
    async fn member_remove(
        &self,
        node_id: &str,
        name: &str,
    ) -> std::result::Result<MemberOpOk, MemberOpError> {
        self.member_op(crate::raft_server::MemberOpRequest::Remove {
            node_id: node_id.to_string(),
            name: name.to_string(),
        })
        .await
    }
    async fn member_cancel(&self) -> std::result::Result<MemberOpOk, MemberOpError> {
        self.member_op(crate::raft_server::MemberOpRequest::Cancel)
            .await
    }
    async fn membership_view(&self) -> Option<MembershipView> {
        let metrics = self.raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        let is_leader = metrics.state == openraft::ServerState::Leader;
        let last = metrics.last_log_index.unwrap_or(0);
        let records: Vec<Member> = self
            .store
            .get_prefix(&self.members_path())
            .await
            .values()
            .filter_map(|e| serde_json::from_str::<Member>(&e.value).ok())
            .collect();
        let voter_ids: std::collections::BTreeSet<NodeId> = membership.voter_ids().collect();
        let mut nodes = Vec::new();
        for (id, node) in membership.nodes() {
            let hex = fmt_node_id(*id);
            let name = records
                .iter()
                .find(|m| m.node_id.as_deref() == Some(hex.as_str()))
                .map(|m| m.name.clone());
            let lag = is_leader.then(|| {
                if *id == metrics.id {
                    Some(0)
                } else {
                    metrics
                        .replication
                        .as_ref()
                        .and_then(|r| r.get(id))
                        .and_then(|matched| matched.as_ref())
                        .map(|m| last.saturating_sub(m.index))
                }
            });
            let lag = lag.flatten();
            nodes.push(MembershipNode {
                node_id: hex,
                addr: node.addr.clone(),
                name,
                role: if voter_ids.contains(id) {
                    "voter"
                } else {
                    "learner"
                }
                .to_string(),
                caught_up: is_leader.then(|| lag.is_some_and(|l| l <= CATCH_UP_LAG)),
                lag_entries: lag,
            });
        }
        let voters: Vec<String> = voter_ids.iter().map(|id| fmt_node_id(*id)).collect();
        let learners: Vec<String> = membership
            .learner_ids()
            .map(fmt_node_id)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut notices = Vec::new();
        if !voters.is_empty() && voters.len().is_multiple_of(2) {
            notices.push("even_voter_count".to_string());
        }
        let joint = membership.get_joint_config().len() > 1;
        let change = self.change_view(&records, joint).await;
        Some(MembershipView {
            raft_leader: metrics.current_leader.map(fmt_node_id),
            voters,
            learners,
            joint,
            nodes,
            change,
            notices,
        })
    }
    fn node_identity(&self) -> Option<pg_ha_core::dcs::NodeIdentityInfo> {
        let id = self.store.identity();
        Some(pg_ha_core::dcs::NodeIdentityInfo {
            node_id: crate::bootstrap::fmt_node_id(id.node_id),
            cluster_id: id.cluster_id.map(crate::bootstrap::fmt_cluster_id),
        })
    }
    /// Refused as removed, or the node's own membership no longer lists it
    /// (a Raft leader that removed itself applied that membership; it sends
    /// no Raft RPC afterwards, so nothing would refuse it).
    fn raft_removed(&self) -> bool {
        if self.store.raft_removed() {
            return true;
        }
        let metrics = self.raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        membership.nodes().next().is_some() && membership.get_node(&metrics.id).is_none()
    }
    fn raft_role_name(&self) -> Option<&'static str> {
        let metrics = self.raft.metrics().borrow().clone();
        let membership = metrics.membership_config.membership();
        membership.get_node(&metrics.id)?;
        Some(if metrics.state == openraft::ServerState::Leader {
            "leader"
        } else if membership.learner_ids().any(|id| id == metrics.id) {
            "learner"
        } else {
            "follower"
        })
    }
    fn quorum_confirmed(&self) -> bool {
        raft_quorum_confirmed(self.raft_role())
    }

    fn set_lock_timing(&self, ttl: u64, retry_timeout: u64) {
        let ttl = ttl.max(1);
        let retry = retry_timeout.max(1);
        self.ttl.store(ttl, std::sync::atomic::Ordering::Relaxed);
        self.write_timeout_secs
            .store(retry, std::sync::atomic::Ordering::Relaxed);
        info!(
            ttl,
            retry_timeout = retry,
            "Updated DCS lock timing from dynamic config"
        );
    }
}

/// Run one DCS write with an upper bound. On expiry the write is abandoned
/// and reported as `Error::Timeout`; callers treat it like any failed write.
async fn bounded_write<F>(limit: std::time::Duration, write: F) -> Result<Response>
where
    F: std::future::Future<Output = Result<Response>>,
{
    bounded_write_for(limit, "retry_timeout", write).await
}

/// `bounded_write` with the name of the bound in the log and the error.
async fn bounded_write_for<F>(limit: std::time::Duration, bound: &str, write: F) -> Result<Response>
where
    F: std::future::Future<Output = Result<Response>>,
{
    match tokio::time::timeout(limit, write).await {
        Ok(result) => result,
        Err(_) => {
            warn!(
                "DCS write timed out after {}s ({bound}); treating it as failed",
                limit.as_secs()
            );
            Err(Error::Timeout(format!(
                "DCS write did not complete within {}s ({bound})",
                limit.as_secs()
            )))
        }
    }
}

/// CAS request that writes the `/timeline` record (no TTL) only if the key
/// still has version `expected`, or does not exist when `expected` is None.
/// A concurrent write makes it fail (NotChanged) instead of being overwritten.
fn timeline_write_request(
    key: String,
    record: &TimelineRecord,
    expected: Option<u64>,
    now: u64,
) -> Result<Request> {
    let value = serde_json::to_string(record)
        .map_err(|e| Error::Dcs(format!("Serialize /timeline record: {e}")))?;
    Ok(Request::Set {
        key,
        value,
        ttl: None,
        prev_exist: expected.is_none().then_some(false),
        prev_value: None,
        prev_version: expected,
        now,
    })
}

/// Create-only request for `/recovery` with the lock ttl: a second
/// grant while one is live is `NotChanged`; an expired one counts as absent.
fn recovery_create_request(key: String, value: &str, ttl: u64, now: u64) -> Request {
    Request::Set {
        key,
        value: value.to_string(),
        ttl: Some(ttl),
        prev_exist: Some(false),
        prev_value: None,
        prev_version: None,
        now,
    }
}
/// The stored `/recovery` value as a grant; None when it does not parse.
fn recovery_from_entry(value: &str, expire_at: Option<u64>) -> Option<Recovery> {
    Recovery::parse(value).map(|r| Recovery {
        expire_at_ms: expire_at,
        ..r
    })
}
/// CAS request that writes the `/history` array (no TTL) only if the key
/// still has version `expected`, or does not exist when `expected` is None.
fn history_write_request(
    key: String,
    entries: &[HistoryEntry],
    expected: Option<u64>,
    now: u64,
) -> Result<Request> {
    let value = serde_json::to_string(entries)
        .map_err(|e| Error::Dcs(format!("Serialize /history: {e}")))?;
    Ok(Request::Set {
        key,
        value,
        ttl: None,
        prev_exist: expected.is_none().then_some(false),
        prev_value: None,
        prev_version: expected,
        now,
    })
}

/// CAS request that writes the `/config` document (no TTL) only if the key
/// still has version `expected`, or does not exist when `expected` is None.
fn config_write_request(key: String, value: &str, expected: Option<u64>, now: u64) -> Request {
    Request::Set {
        key,
        value: value.to_string(),
        ttl: None,
        prev_exist: expected.is_none().then_some(false),
        prev_value: None,
        prev_version: expected,
        now,
    }
}
/// CAS request that writes the `/restart_plan` record (no TTL) only if the
/// key still has version `expected`, or does not exist when `expected` is None.
fn restart_plan_write_request(
    key: String,
    plan: &RestartPlan,
    expected: Option<u64>,
    now: u64,
) -> Result<Request> {
    let value = serde_json::to_string(plan)
        .map_err(|e| Error::Dcs(format!("Serialize /restart_plan: {e}")))?;
    Ok(Request::Set {
        key,
        value,
        ttl: None,
        prev_exist: expected.is_none().then_some(false),
        prev_value: None,
        prev_version: expected,
        now,
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_machine::KvStateMachine;
    use pg_ha_core::history::HistoryEventType;

    const KEY: &str = "/service/test/timeline";

    fn record(timeline: u64) -> TimelineRecord {
        TimelineRecord {
            timeline,
            begin: 0x100 * timeline,
            primary: "node1".into(),
            generation: 0,
            pending: None,
        }
    }

    fn write(
        sm: &mut KvStateMachine,
        rec: &TimelineRecord,
        expected: Option<u64>,
        index: u64,
    ) -> Response {
        let req = timeline_write_request(KEY.to_string(), rec, expected, 1_000).unwrap();
        sm.apply(&req, index)
    }

    fn stored(sm: &KvStateMachine) -> ClusterTimeline {
        sm.get(KEY).map_or(ClusterTimeline::Absent, |e| {
            ClusterTimeline::parse(&e.value, e.version)
        })
    }

    #[test]
    fn raft_quorum_confirmed_table() {
        use RaftRole::{Follower, Leader, Learner};
        let table = [
            (
                Follower {
                    knows_leader: false,
                },
                false,
            ),
            (Follower { knows_leader: true }, true),
            (
                Leader {
                    quorum_ack_ms: None,
                },
                false,
            ),
            (
                Leader {
                    quorum_ack_ms: Some(0),
                },
                true,
            ),
            (
                Leader {
                    quorum_ack_ms: Some(QUORUM_ACK_MAX_MS),
                },
                true,
            ),
            (
                Leader {
                    quorum_ack_ms: Some(QUORUM_ACK_MAX_MS + 1),
                },
                false,
            ),
            (
                Leader {
                    quorum_ack_ms: Some(60_000),
                },
                false,
            ),
            // A learner counts only the leader's recent traffic.
            (
                Learner {
                    leader_contact_ms: None,
                },
                false,
            ),
            (
                Learner {
                    leader_contact_ms: Some(0),
                },
                true,
            ),
            (
                Learner {
                    leader_contact_ms: Some(QUORUM_ACK_MAX_MS),
                },
                true,
            ),
            (
                Learner {
                    leader_contact_ms: Some(QUORUM_ACK_MAX_MS + 1),
                },
                false,
            ),
        ];
        for (role, expected) in table {
            assert_eq!(raft_quorum_confirmed(role), expected, "{role:?}");
        }
    }

    #[test]
    fn history_write_is_a_cas_without_ttl() {
        let hkey = "/service/test/history";
        let entry = HistoryEntry {
            timestamp: 1,
            event_type: HistoryEventType::Failover,
            old_leader: None,
            new_leader: Some("node2".into()),
            reason: "r".into(),
            timeline: Some(2),
            lsn: Some(32),
        };
        let mut sm = KvStateMachine::new();
        let create =
            history_write_request(hkey.into(), std::slice::from_ref(&entry), None, 1_000).unwrap();
        assert!(matches!(sm.apply(&create, 3), Response::Ok { .. }));
        let stored = sm.get(hkey).unwrap();
        assert_eq!(stored.expire_at, None, "the key has no TTL");
        assert_eq!(History::from_json(&stored.value).entries().len(), 1);
        // A writer that read the key before it existed loses.
        let again =
            history_write_request(hkey.into(), std::slice::from_ref(&entry), None, 1_000).unwrap();
        assert!(matches!(sm.apply(&again, 4), Response::NotChanged));
        // A writer with the current version wins; a stale one does not.
        let ok = history_write_request(hkey.into(), std::slice::from_ref(&entry), Some(3), 1_000)
            .unwrap();
        assert!(matches!(sm.apply(&ok, 5), Response::Ok { .. }));
        let stale = history_write_request(hkey.into(), &[entry], Some(3), 1_000).unwrap();
        assert!(matches!(sm.apply(&stale, 6), Response::NotChanged));
    }

    #[test]
    fn config_write_is_a_cas_without_ttl() {
        let key = "/service/test/config";
        let mut sm = KvStateMachine::new();
        // Unconditional bootstrap write, then a reader takes version 3.
        let create = config_write_request(key.into(), r#"{"ttl":30}"#, None, 1_000);
        assert!(matches!(sm.apply(&create, 3), Response::Ok { .. }));
        let stored = sm.get(key).unwrap();
        assert_eq!(stored.expire_at, None, "the key has no TTL");
        assert_eq!(stored.version, 3);
        // A writer that saw no document loses.
        let again = config_write_request(key.into(), r#"{"ttl":31}"#, None, 1_000);
        assert!(matches!(sm.apply(&again, 4), Response::NotChanged));
        // The request carries the version it was based on.
        let ok = config_write_request(key.into(), r#"{"ttl":32}"#, Some(3), 1_000);
        assert!(matches!(
            &ok,
            Request::Set {
                prev_version: Some(3),
                prev_exist: None,
                ..
            }
        ));
        assert!(matches!(sm.apply(&ok, 5), Response::Ok { .. }));
        // A second writer based on version 3 is not applied and changes nothing.
        let stale = config_write_request(key.into(), r#"{"ttl":33}"#, Some(3), 1_000);
        assert!(matches!(sm.apply(&stale, 6), Response::NotChanged));
        assert_eq!(sm.get(key).unwrap().value, r#"{"ttl":32}"#);
        assert!(!repeat_is_harmless(&stale));
        assert!(!repeat_is_harmless(&again));
    }
    fn sample_plan(id: &str) -> RestartPlan {
        use pg_ha_core::restart_plan::{Phase, PlanState, PlanStep};
        RestartPlan {
            id: id.into(),
            coordinator: "node1".into(),
            state: PlanState::Running,
            started_ms: 1,
            updated_ms: 1,
            finished_ms: None,
            primary: "node1".into(),
            timeline: Some(1),
            steps: vec![PlanStep::pending("node2", Phase::Standby)],
            current: None,
            last_error: None,
        }
    }
    #[test]
    fn restart_plan_write_is_a_cas_without_ttl() {
        let key = "/service/test/restart_plan";
        let mut sm = KvStateMachine::new();
        let create =
            restart_plan_write_request(key.into(), &sample_plan("a"), None, 1_000).unwrap();
        assert!(matches!(sm.apply(&create, 3), Response::Ok { .. }));
        let stored = sm.get(key).unwrap();
        assert_eq!(stored.expire_at, None, "the key has no TTL");
        assert_eq!(
            serde_json::from_str::<RestartPlan>(&stored.value)
                .unwrap()
                .id,
            "a"
        );
        // A second starter that saw no record loses.
        let again = restart_plan_write_request(key.into(), &sample_plan("b"), None, 1_000).unwrap();
        assert!(matches!(sm.apply(&again, 4), Response::NotChanged));
        // The writer with the current version wins; a stale one (a plan taken
        // over by a newer run) does not.
        let ok = restart_plan_write_request(key.into(), &sample_plan("a"), Some(3), 1_000).unwrap();
        assert!(matches!(sm.apply(&ok, 5), Response::Ok { .. }));
        let stale =
            restart_plan_write_request(key.into(), &sample_plan("a"), Some(3), 1_000).unwrap();
        assert!(matches!(sm.apply(&stale, 6), Response::NotChanged));
    }
    #[test]
    fn write_request_is_a_cas_without_ttl() {
        let req = timeline_write_request(KEY.to_string(), &record(3), None, 7).unwrap();
        match req {
            Request::Set {
                key,
                value,
                ttl,
                prev_exist,
                prev_value,
                prev_version,
                now,
            } => {
                assert_eq!(key, KEY);
                assert_eq!(
                    serde_json::from_str::<TimelineRecord>(&value).unwrap(),
                    record(3)
                );
                assert_eq!(ttl, None, "the key has no TTL");
                assert_eq!(prev_exist, Some(false), "absent expected: create only");
                assert_eq!(prev_value, None);
                assert_eq!(prev_version, None);
                assert_eq!(now, 7);
            }
            other => panic!("unexpected request {other:?}"),
        }
        let req = timeline_write_request(KEY.to_string(), &record(3), Some(5), 7).unwrap();
        assert!(matches!(
            req,
            Request::Set {
                prev_exist: None,
                prev_version: Some(5),
                ..
            }
        ));
    }

    #[test]
    fn stale_version_write_is_not_applied() {
        let mut sm = KvStateMachine::new();
        assert!(matches!(
            write(&mut sm, &record(2), None, 10),
            Response::Ok { .. }
        ));
        let v = stored(&sm).version();
        // Two writers read the same version: the second loses.
        assert!(matches!(
            write(&mut sm, &record(3), v, 11),
            Response::Ok { .. }
        ));
        assert_eq!(write(&mut sm, &record(4), v, 12), Response::NotChanged);
        assert_eq!(stored(&sm).record(), Some(&record(3)));
        // Create-only fails once the key exists.
        assert_eq!(write(&mut sm, &record(9), None, 13), Response::NotChanged);
    }

    #[test]
    fn legacy_number_is_replaced_by_version() {
        let mut sm = KvStateMachine::new();
        sm.apply(
            &Request::Set {
                key: KEY.into(),
                value: "17".into(),
                ttl: None,
                prev_exist: None,
                prev_value: None,
                prev_version: None,
                now: 1,
            },
            10,
        );
        let legacy = stored(&sm);
        assert!(matches!(legacy, ClusterTimeline::Legacy { value: 17, .. }));
        assert!(matches!(
            write(&mut sm, &record(14), legacy.version(), 11),
            Response::Ok { .. }
        ));
        assert_eq!(stored(&sm).record(), Some(&record(14)));
    }

    /// R19: a DCS write that never completes is abandoned after the bound
    /// and reported as `Error::Timeout`.
    #[tokio::test(start_paused = true)]
    async fn bounded_write_times_out_after_retry_timeout() {
        let limit = std::time::Duration::from_secs(5);
        let start = tokio::time::Instant::now();
        let result = bounded_write(limit, std::future::pending::<Result<Response>>()).await;
        let elapsed = start.elapsed();
        assert!(
            matches!(result, Err(Error::Timeout(ref m)) if m.contains("DCS write")),
            "{result:?}"
        );
        assert!(elapsed >= limit, "returned early after {elapsed:?}");
        assert!(
            elapsed < limit + std::time::Duration::from_millis(10),
            "returned late after {elapsed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_write_passes_through_a_completed_write() {
        let limit = std::time::Duration::from_secs(5);
        let result = bounded_write(limit, async { Ok(Response::NotChanged) }).await;
        assert_eq!(result.unwrap(), Response::NotChanged);
        let failed = bounded_write(limit, async { Err(Error::Dcs("rejected".into())) }).await;
        assert!(matches!(failed, Err(Error::Dcs(_))));
    }

    /// R19 reproduction with three in-process Raft nodes: the lock holder is
    /// the Raft leader and loses both peers. openraft 0.9 keeps it leader, so
    /// an unbounded `client_write` never returns; the bounded renewal returns
    /// `Error::Timeout` after `retry_timeout`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn renewal_on_a_minority_raft_leader_returns_within_retry_timeout() {
        use std::time::Duration;
        const RETRY_TIMEOUT: u64 = 2;

        let mut listeners = Vec::new();
        let mut members = Vec::new();
        for id in 1..=3u64 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            members.push((id, listener.local_addr().unwrap().to_string()));
            listeners.push(listener);
        }
        let mut nodes = Vec::new();
        let mut servers = Vec::new();
        for (listener, (id, _)) in listeners.into_iter().zip(&members) {
            let dcs = RaftDcs::new(
                *id,
                format!("node{id}"),
                "r19".into(),
                "service".into(),
                30,
                10,
                RETRY_TIMEOUT,
                None,
                None,
            )
            .await
            .unwrap();
            let router = crate::raft_router(dcs.raft().clone(), dcs.store().clone(), Vec::new());
            servers.push(tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            }));
            nodes.push(Arc::new(dcs));
        }
        nodes[0].bootstrap_cluster(&members).await.unwrap();
        nodes[0].wait_for_leader(20).await.unwrap();

        // Find the Raft leader and let it take the HA leader lock while the
        // cluster is healthy.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let leader_id = loop {
            let leader = nodes[0].raft().metrics().borrow().current_leader;
            if let Some(id) = leader
                && nodes[(id - 1) as usize]
                    .attempt_to_acquire_leader()
                    .await
                    .ok()
                    == Some(true)
            {
                break id;
            }
            assert!(tokio::time::Instant::now() < deadline, "no Raft leader");
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        let leader = nodes[(leader_id - 1) as usize].clone();
        assert_eq!(
            leader.raft().metrics().borrow().current_leader,
            Some(leader_id)
        );
        // A leader acknowledged by a quorum is confirmed, and so is a
        // follower that knows it.
        assert!(leader.quorum_confirmed(), "healthy Raft leader");
        let follower = nodes
            .iter()
            .find(|n| n.raft().metrics().borrow().id != leader_id)
            .unwrap();
        assert!(follower.quorum_confirmed(), "follower of a healthy leader");

        // Partition: stop the peers' RPC servers and their Raft cores. The
        // core shutdown also covers keep-alive connections that outlive the
        // aborted accept loop.
        for (i, node) in nodes.iter().enumerate() {
            if i as u64 + 1 != leader_id {
                servers[i].abort();
                node.raft().shutdown().await.unwrap();
            }
        }

        // The hang: an unbounded write on the minority leader does not return.
        let renewal = Request::Set {
            key: leader.leader_path(),
            value: leader.node_name.clone(),
            ttl: Some(30),
            prev_exist: None,
            prev_value: Some(leader.node_name.clone()),
            prev_version: None,
            now: current_millis(),
        };
        let unbounded = tokio::time::timeout(
            Duration::from_secs(2 * RETRY_TIMEOUT),
            leader.propose_unbounded(renewal),
        )
        .await;
        assert!(
            unbounded.is_err(),
            "unbounded write returned on a minority leader: {unbounded:?}"
        );
        assert_eq!(
            leader.raft().metrics().borrow().current_leader,
            Some(leader_id),
            "openraft 0.9 keeps the minority leader"
        );
        // ...but it is no longer confirmed: no quorum acknowledgement
        // for longer than the election timeout ceiling. A lock read on it
        // may belong to a dead node.
        assert!(
            !leader.quorum_confirmed(),
            "minority leader must not be confirmed (ack age {:?} ms)",
            leader.raft().metrics().borrow().millis_since_quorum_ack
        );

        // The fix: the renewal returns Error::Timeout after retry_timeout.
        let start = std::time::Instant::now();
        let lock = Leader {
            name: leader.node_name.clone(),
            version: 0,
        };
        let renewed = tokio::time::timeout(
            Duration::from_secs(RETRY_TIMEOUT + 3),
            leader.update_leader(&lock),
        )
        .await
        .expect("the bounded renewal must return");
        let elapsed = start.elapsed();
        assert!(
            matches!(renewed, Err(Error::Timeout(_))),
            "expected Error::Timeout, got {renewed:?}"
        );
        assert!(
            elapsed >= Duration::from_secs(RETRY_TIMEOUT),
            "returned after {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(RETRY_TIMEOUT + 1),
            "returned after {elapsed:?}"
        );
    }

    type TestCluster = (Vec<Arc<RaftDcs>>, Vec<tokio::task::JoinHandle<()>>);
    /// Three in-process Raft nodes with a bootstrapped cluster and a leader.
    async fn three_node_cluster(retry_timeout: u64) -> TestCluster {
        let mut listeners = Vec::new();
        let mut members = Vec::new();
        for id in 1..=3u64 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            members.push((id, listener.local_addr().unwrap().to_string()));
            listeners.push(listener);
        }
        let mut nodes = Vec::new();
        let mut servers = Vec::new();
        for (listener, (id, _)) in listeners.into_iter().zip(&members) {
            let dcs = RaftDcs::new(
                *id,
                format!("node{id}"),
                "test-scope".into(),
                "service".into(),
                30,
                10,
                retry_timeout,
                None,
                None,
            )
            .await
            .unwrap();
            let router = crate::raft_router(dcs.raft().clone(), dcs.store().clone(), Vec::new());
            servers.push(tokio::spawn(async move {
                let _ = axum::serve(listener, router).await;
            }));
            nodes.push(Arc::new(dcs));
        }
        nodes[0].bootstrap_cluster(&members).await.unwrap();
        nodes[0].wait_for_leader(20).await.unwrap();
        (nodes, servers)
    }
    /// Index of the Raft leader once every node agrees on it.
    async fn raft_leader_index(nodes: &[Arc<RaftDcs>]) -> usize {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let ids: Vec<_> = nodes
                .iter()
                .map(|n| n.raft().metrics().borrow().current_leader)
                .collect();
            if let Some(id) = ids[0]
                && ids.iter().all(|i| *i == Some(id))
            {
                return (id - 1) as usize;
            }
            assert!(tokio::time::Instant::now() < deadline, "no Raft leader");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }
    async fn kill(nodes: &[Arc<RaftDcs>], servers: &[tokio::task::JoinHandle<()>], i: usize) {
        servers[i].abort();
        nodes[i].raft().shutdown().await.unwrap();
    }
    /// The lock holder is a follower. The Raft leader dies and the
    /// renewal, issued at once, waits for the new leader inside `retry_timeout`
    /// instead of failing on the first forward.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn renewal_on_a_follower_survives_raft_leader_loss() {
        use std::time::Duration;
        let (nodes, servers) = three_node_cluster(15).await;
        let l = raft_leader_index(&nodes).await;
        let f = (l + 1) % 3;
        assert!(nodes[f].attempt_to_acquire_leader().await.unwrap());
        let lock = Leader {
            name: nodes[f].node_name.clone(),
            version: 0,
        };
        kill(&nodes, &servers, l).await;
        let start = std::time::Instant::now();
        let renewed = nodes[f].update_leader(&lock).await;
        let elapsed = start.elapsed();
        assert!(matches!(renewed, Ok(true)), "{renewed:?} after {elapsed:?}");
        assert!(
            elapsed >= Duration::from_secs(2),
            "no election was needed? {elapsed:?}"
        );
        assert!(elapsed < Duration::from_secs(15), "{elapsed:?}");
        let new_leader = nodes[f].raft().metrics().borrow().current_leader;
        assert_ne!(new_leader, Some(l as u64 + 1));
        assert!(new_leader.is_some());
    }
    /// After the bound the result is the same as before the fix: no leader
    /// appears, the write ends in `Error::Timeout` (demotion / lease fence).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn renewal_after_the_bound_still_fails_when_no_leader_appears() {
        use std::time::Duration;
        const RETRY_TIMEOUT: u64 = 2;
        let (nodes, servers) = three_node_cluster(RETRY_TIMEOUT).await;
        let l = raft_leader_index(&nodes).await;
        let f = (l + 1) % 3;
        assert!(nodes[f].attempt_to_acquire_leader().await.unwrap());
        let lock = Leader {
            name: nodes[f].node_name.clone(),
            version: 0,
        };
        for i in 0..3 {
            if i != f {
                kill(&nodes, &servers, i).await;
            }
        }
        let start = std::time::Instant::now();
        let renewed = nodes[f].update_leader(&lock).await;
        let elapsed = start.elapsed();
        assert!(matches!(renewed, Err(Error::Timeout(_))), "{renewed:?}");
        assert!(elapsed >= Duration::from_secs(RETRY_TIMEOUT), "{elapsed:?}");
        assert!(
            elapsed < Duration::from_secs(RETRY_TIMEOUT + 1),
            "{elapsed:?}"
        );
    }
    /// The Raft leader dies and the lock holder (a follower) renews at once.
    /// With retry_timeout 1 s, shorter than any Raft election here, a plain
    /// renewal times out; given the rest of the lease it waits for the new
    /// Raft leader and keeps the lock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_renewal_given_the_lease_outlasts_a_raft_election() {
        use std::time::Duration;
        let (nodes, servers) = three_node_cluster(1).await;
        let l = raft_leader_index(&nodes).await;
        let f = (l + 1) % 3;
        assert!(nodes[f].attempt_to_acquire_leader().await.unwrap());
        let lock = Leader {
            name: nodes[f].node_name.clone(),
            version: 0,
        };
        kill(&nodes, &servers, l).await;
        let plain = nodes[f].update_leader(&lock).await;
        assert!(matches!(plain, Err(Error::Timeout(_))), "{plain:?}");
        let start = std::time::Instant::now();
        let renewed = nodes[f]
            .update_leader_within(&lock, Duration::from_secs(20))
            .await;
        let elapsed = start.elapsed();
        assert!(matches!(renewed, Ok(true)), "{renewed:?} after {elapsed:?}");
        assert!(elapsed < Duration::from_secs(20), "{elapsed:?}");
    }
    /// The limit replaces retry_timeout for this write: with no Raft leader
    /// it ends at the limit, and says which bound it hit.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_renewal_given_the_lease_still_ends_at_the_limit() {
        use std::time::Duration;
        let (nodes, servers) = three_node_cluster(1).await;
        let l = raft_leader_index(&nodes).await;
        let f = (l + 1) % 3;
        assert!(nodes[f].attempt_to_acquire_leader().await.unwrap());
        let lock = Leader {
            name: nodes[f].node_name.clone(),
            version: 0,
        };
        for i in 0..3 {
            if i != f {
                kill(&nodes, &servers, i).await;
            }
        }
        let start = std::time::Instant::now();
        let renewed = nodes[f]
            .update_leader_within(&lock, Duration::from_secs(3))
            .await;
        let elapsed = start.elapsed();
        assert!(
            matches!(renewed, Err(Error::Timeout(ref m)) if m.contains("the rest of the leader lease")),
            "{renewed:?}"
        );
        assert!(elapsed >= Duration::from_secs(3), "{elapsed:?}");
        assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");
    }
    /// Acquire does retry when the write definitely did not reach a leader.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn acquire_waits_for_a_new_raft_leader() {
        let (nodes, servers) = three_node_cluster(15).await;
        let l = raft_leader_index(&nodes).await;
        let f = (l + 1) % 3;
        kill(&nodes, &servers, l).await;
        let acquired = nodes[f].attempt_to_acquire_leader().await;
        assert!(matches!(acquired, Ok(true)), "{acquired:?}");
        // The follower's store applies the commit slightly after the leader's.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let holder = nodes[f].get_cluster().await.unwrap().leader;
            if let Some(holder) = holder {
                assert_eq!(holder.name, nodes[f].node_name);
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "lock not visible");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
    fn set(
        prev_exist: Option<bool>,
        prev_value: Option<&str>,
        prev_version: Option<u64>,
    ) -> Request {
        Request::Set {
            key: "/k".into(),
            value: "v".into(),
            ttl: None,
            prev_exist,
            prev_value: prev_value.map(String::from),
            prev_version,
            now: 1,
        }
    }
    /// Stand-in for the Raft metrics: only the current leader matters.
    #[derive(Clone)]
    struct SeenLeader(Option<NodeId>);
    impl CurrentLeader for SeenLeader {
        fn current_leader(&self) -> Option<NodeId> {
            self.0
        }
    }
    #[tokio::test(start_paused = true)]
    async fn leader_changed_waits_while_the_same_leader_is_named() {
        let (tx, rx) = tokio::sync::watch::channel(SeenLeader(Some(3)));
        let wait = tokio::spawn(leader_changed(rx, 3));
        // Other metrics updates that keep the leader do not end the wait.
        tx.send(SeenLeader(Some(3))).unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
        assert!(!wait.is_finished());
        // The election that follows a dead leader: no leader known.
        tx.send(SeenLeader(None)).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), wait)
            .await
            .expect("ends when the leader is no longer named")
            .unwrap();
    }
    #[tokio::test(start_paused = true)]
    async fn leader_changed_ends_at_once_for_another_leader() {
        let (_tx, rx) = tokio::sync::watch::channel(SeenLeader(Some(2)));
        tokio::time::timeout(std::time::Duration::from_millis(1), leader_changed(rx, 3))
            .await
            .expect("already another leader");
        let (tx, rx) = tokio::sync::watch::channel(SeenLeader(Some(3)));
        let wait = tokio::spawn(leader_changed(rx, 3));
        tx.send(SeenLeader(Some(1))).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), wait)
            .await
            .expect("a new leader was elected")
            .unwrap();
    }
    #[tokio::test(start_paused = true)]
    async fn leader_changed_never_ends_on_a_closed_channel() {
        let (tx, rx) = tokio::sync::watch::channel(SeenLeader(Some(3)));
        drop(tx);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(60), leader_changed(rx, 3))
                .await
                .is_err(),
            "a closed channel says nothing about the leader"
        );
    }
    #[test]
    fn repeat_is_harmless_only_for_idempotent_sets() {
        assert!(
            repeat_is_harmless(&set(None, Some("node1"), None)),
            "renewal"
        );
        assert!(repeat_is_harmless(&set(None, None, None)), "plain set");
        assert!(
            !repeat_is_harmless(&set(Some(false), None, None)),
            "acquire"
        );
        assert!(
            !repeat_is_harmless(&set(None, None, Some(3))),
            "version CAS"
        );
        let timeline = timeline_write_request("/t".into(), &record(1), Some(2), 1).unwrap();
        assert!(!repeat_is_harmless(&timeline));
        let first = timeline_write_request("/t".into(), &record(1), None, 1).unwrap();
        assert!(!repeat_is_harmless(&first));
        let history = history_write_request("/h".into(), &[], Some(2), 1).unwrap();
        assert!(!repeat_is_harmless(&history));
        let plan = restart_plan_write_request("/r".into(), &sample_plan("a"), Some(2), 1).unwrap();
        assert!(!repeat_is_harmless(&plan));
        let first = restart_plan_write_request("/r".into(), &sample_plan("a"), None, 1).unwrap();
        assert!(!repeat_is_harmless(&first));
        let delete = Request::Delete {
            key: "/k".into(),
            prev_value: Some("node1".into()),
            recursive: false,
        };
        assert!(!repeat_is_harmless(&delete));
    }
    #[test]
    fn only_a_forward_to_leader_503_counts_as_not_applied() {
        use reqwest::StatusCode;
        let body = "client write error: has to forward request to: Some(1)";
        assert!(is_not_leader_rejection(
            StatusCode::SERVICE_UNAVAILABLE,
            body
        ));
        assert!(!is_not_leader_rejection(
            StatusCode::SERVICE_UNAVAILABLE,
            "client write error: fatal"
        ));
        assert!(!is_not_leader_rejection(StatusCode::BAD_REQUEST, body));
    }
    #[test]
    fn timeline_key_survives_expiry_and_reload() {
        let mut sm = KvStateMachine::new();
        write(&mut sm, &record(3), None, 10);
        assert_eq!(sm.get(KEY).unwrap().expire_at, None, "no TTL");
        // The Raft leader's periodic expiry, far in the future, keeps it.
        sm.apply(&Request::ExpireKeys { now: u64::MAX / 2 }, 11);
        assert_eq!(stored(&sm).record(), Some(&record(3)));
        // Persisted with the state machine (P1) and read back unchanged. The
        // store persists it as serde JSON, so round-trip through that.
        let loaded: KvStateMachine =
            serde_json::from_str(&serde_json::to_string(&sm).unwrap()).unwrap();
        assert_eq!(stored(&loaded).record(), Some(&record(3)));
        assert_eq!(loaded.get(KEY).unwrap().expire_at, None);
    }

    const FAILOVER_KEY: &str = "/service/test/failover";

    /// The `/failover` key that `set_failover_value` writes: a non-empty
    /// intent carries the lease TTL and the state machine's wall-clock expiry
    /// filters it out of the cluster view once the window passes, so a dead or
    /// non-member candidate stops blocking the cluster. The
    /// empty-string clear still removes the intent regardless of TTL.
    #[test]
    fn failover_intent_expires_and_clear_still_works() {
        // Mirror set_failover_value: a non-empty intent gets ttl = lease TTL.
        let ttl = 30u64;
        let intent = r#"{"leader":"node1","candidate":"node2"}"#;
        let set_intent = |now: u64| Request::Set {
            key: FAILOVER_KEY.into(),
            value: intent.into(),
            ttl: (!intent.is_empty()).then_some(ttl),
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now,
        };
        // How raft_dcs reads the key back into the cluster view.
        let honored = |sm: &KvStateMachine| -> Option<Failover> {
            sm.get(FAILOVER_KEY)
                .and_then(|e| serde_json::from_str::<Failover>(&e.value).ok())
        };

        // The TTL-respecting reads (`get` / `get_prefix`) compare `expire_at`
        // against the wall clock, so anchor writes to `current_millis()` and
        // drive expiry through the write time.
        let now = current_millis();

        // A fresh intent written now is within the TTL window, so honored.
        let mut sm = KvStateMachine::new();
        sm.apply(&set_intent(now), 10);
        let within = sm.get(FAILOVER_KEY).expect("live intent is present");
        assert_eq!(
            within.expire_at,
            Some(now + ttl * 1000),
            "non-empty intent carries the lease TTL"
        );
        assert_eq!(
            honored(&sm).and_then(|f| f.candidate),
            Some("node2".into()),
            "intent honored inside the TTL window"
        );

        // A stale intent written ttl+ seconds ago (candidate died / was never
        // a member, so the clear line never ran): its expire_at is already in
        // the past, so the TTL-respecting read drops it from the cluster view
        // and the leader's periodic ExpireKeys removes it from the store.
        let stale_now = now - (ttl + 5) * 1000;
        let mut sm = KvStateMachine::new();
        sm.apply(&set_intent(stale_now), 10);
        assert!(
            sm.get(FAILOVER_KEY).is_none(),
            "expired intent no longer honored"
        );
        assert!(
            honored(&sm).is_none(),
            "cluster view sees no failover intent"
        );
        sm.apply(&Request::ExpireKeys { now }, 11);
        assert!(
            sm.get_prefix(FAILOVER_KEY).is_empty(),
            "ExpireKeys removes the expired intent from the store"
        );

        // The empty-string clear path (election.rs after acquiring the lock)
        // blanks the key with no TTL; it no longer parses as an intent.
        let mut sm = KvStateMachine::new();
        sm.apply(&set_intent(now), 10);
        assert!(honored(&sm).is_some(), "live intent before clear");
        sm.apply(
            &Request::Set {
                key: FAILOVER_KEY.into(),
                value: String::new(),
                ttl: None, // empty clear keeps today's behavior: no TTL
                prev_exist: None,
                prev_value: None,
                prev_version: None,
                now,
            },
            11,
        );
        assert!(
            honored(&sm).is_none(),
            "cleared intent is no longer honored"
        );
    }
    const RECOVERY_KEY: &str = "/service/test/recovery";
    fn grant_value(candidate: &str) -> String {
        serde_json::to_string(&Recovery {
            candidate: candidate.into(),
            lost: vec!["node1".into()],
            snapshot: pg_ha_core::cluster::RecoverySnapshot {
                sync_leader: "node1".into(),
                voters: vec!["node1".into(), "node2".into(), "node3".into()],
                quorum: 1,
                timeline: None,
                timeline_version: None,
            },
            timeline_loss: false,
            named_online: false,
            digest: "ab".repeat(32),
            created_by: "node2".into(),
            pg_ha_version: "0.1.25".into(),
            expire_at_ms: None,
        })
        .unwrap()
    }
    /// `/recovery` is create-only with the lock ttl: a second grant
    /// while one is live loses, an expired one counts as absent, a delete
    /// removes it, and the cluster view reads it with its expiry.
    #[test]
    fn recovery_grant_is_create_only_with_ttl_and_deletable() {
        let ttl = 15u64;
        let now = current_millis();
        let mut sm = KvStateMachine::new();
        let first = recovery_create_request(RECOVERY_KEY.into(), &grant_value("node2"), ttl, now);
        assert!(matches!(
            first,
            Request::Set {
                ttl: Some(15),
                prev_exist: Some(false),
                prev_value: None,
                prev_version: None,
                ..
            }
        ));
        assert!(matches!(sm.apply(&first, 10), Response::Ok { .. }));
        let second = recovery_create_request(RECOVERY_KEY.into(), &grant_value("node3"), ttl, now);
        assert_eq!(sm.apply(&second, 11), Response::NotChanged);
        let e = sm.get(RECOVERY_KEY).expect("live grant");
        assert_eq!(e.expire_at, Some(now + ttl * 1000));
        let r = recovery_from_entry(&e.value, e.expire_at).expect("parses");
        assert_eq!(r.candidate, "node2", "the first grant stays");
        assert_eq!(r.expire_at_ms, Some(now + ttl * 1000));
        // Delete, then a new grant can be created.
        let del = Request::Delete {
            key: RECOVERY_KEY.into(),
            prev_value: None,
            recursive: false,
        };
        assert!(matches!(sm.apply(&del, 12), Response::Ok { .. }));
        assert!(sm.get(RECOVERY_KEY).is_none());
        assert_eq!(
            sm.apply(&del, 13),
            Response::NotChanged,
            "nothing to delete"
        );
        assert!(matches!(sm.apply(&second, 14), Response::Ok { .. }));
        // An expired grant is gone from the view and does not block a new one.
        let mut sm = KvStateMachine::new();
        let stale_now = now - (ttl + 5) * 1000;
        let old =
            recovery_create_request(RECOVERY_KEY.into(), &grant_value("node2"), ttl, stale_now);
        sm.apply(&old, 10);
        assert!(sm.get(RECOVERY_KEY).is_none(), "expired grant not served");
        assert!(matches!(sm.apply(&second, 11), Response::Ok { .. }));
    }
    #[test]
    fn malformed_recovery_value_is_treated_as_absent() {
        assert!(recovery_from_entry("not json", Some(1)).is_none());
        assert!(recovery_from_entry(r#"{"candidate":"node2"}"#, Some(1)).is_none());
        assert!(recovery_from_entry(&grant_value("node2"), None).is_some());
    }
}

mod campaign;
#[cfg(test)]
mod crash_cluster_tests;
#[cfg(test)]
mod identity_tests;
#[cfg(test)]
mod member_add_tests;
mod member_promote;
#[cfg(test)]
mod member_promote_tests;
mod member_remove;
#[cfg(test)]
mod member_remove_tests;
#[cfg(test)]
mod membership_tests;
