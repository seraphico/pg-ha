use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use pg_ha_core::cluster::{MemberRole, MemberState};
use tower::ServiceExt;

fn test_state() -> AppState {
    AppState::new("node1".into(), "test-cluster".into(), 30)
}

async fn set_primary(state: &AppState) {
    state
        .update(|s| {
            s.role = MemberRole::Primary;
            s.state = MemberState::Running;
            s.pg_running = true;
            s.is_leader = true;
            s.pg_in_recovery = Some(false);
            s.timeline = Some(1);
            s.wal_position = Some(12345);
            s.last_loop_at = Some(std::time::Instant::now());
        })
        .await;
}

async fn set_replica(state: &AppState) {
    state
        .update(|s| {
            s.role = MemberRole::Replica;
            s.state = MemberState::Running;
            s.pg_running = true;
            s.is_leader = false;
            s.pg_in_recovery = Some(true);
            s.timeline = Some(1);
            s.wal_position = Some(12300);
            s.replication_lag = Some(45);
            s.last_loop_at = Some(std::time::Instant::now());
        })
        .await;
}

#[tokio::test]
async fn test_primary_returns_200_when_leader() {
    let state = test_state();
    set_primary(&state).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/primary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

async fn status_of(state: AppState, uri: &str) -> StatusCode {
    build_router(state)
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap()
        .status()
}

/// H1: every clause of "holds the lock AND PostgreSQL is a healthy primary"
/// is necessary. Dropping any one of them must turn /primary into 503.
#[tokio::test]
async fn test_primary_requires_every_h1_clause() {
    type Breaker = fn(&mut crate::state::NodeState);
    let cases: [(&str, Breaker); 7] = [
        ("lock not held", |s| s.is_leader = false),
        ("process stopped", |s| s.state = MemberState::Stopped),
        ("not vouched (unmanaged / unknown)", |s| {
            s.state = MemberState::Unknown
        }),
        ("role not confirmed primary", |s| {
            s.role = MemberRole::Replica
        }),
        ("observed in recovery", |s| s.pg_in_recovery = Some(true)),
        ("recovery state not observed", |s| s.pg_in_recovery = None),
        ("graceful shutdown in progress", |s| s.shutting_down = true),
    ];
    for (name, breaker) in cases {
        let state = test_state();
        set_primary(&state).await;
        state.update(breaker).await;
        assert_eq!(
            status_of(state, "/primary").await,
            StatusCode::SERVICE_UNAVAILABLE,
            "/primary must be 503 when {name}"
        );
    }
}

/// H2: a server observed out of recovery is never served as a replica, even
/// if its recorded role says replica (e.g. a demoted primary that restarted).
#[tokio::test]
async fn test_replica_requires_observed_recovery() {
    for (name, obs) in [("observed primary", Some(false)), ("not observed", None)] {
        let state = test_state();
        set_replica(&state).await;
        state.update(|s| s.pg_in_recovery = obs).await;
        assert_eq!(
            status_of(state, "/replica").await,
            StatusCode::SERVICE_UNAVAILABLE,
            "/replica must be 503 when {name}"
        );
    }
}

#[tokio::test]
async fn test_primary_returns_503_when_replica() {
    let state = test_state();
    set_replica(&state).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/primary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn test_replica_returns_200_when_healthy() {
    let state = test_state();
    set_replica(&state).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/replica")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_replica_returns_503_when_rewind_check() {
    let state = test_state();
    set_replica(&state).await;
    state.update(|s| s.rewind_check = true).await;
    assert_eq!(
        status_of(state, "/replica").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn test_replica_returns_503_when_primary() {
    let state = test_state();
    set_primary(&state).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/replica")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn test_replica_lag_check_pass() {
    let state = test_state();
    set_replica(&state).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/replica?lag=100")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK); // lag=45 < 100
}

#[tokio::test]
async fn test_replica_lag_check_fail() {
    let state = test_state();
    set_replica(&state).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/replica?lag=10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE); // lag=45 > 10
}

#[tokio::test]
async fn test_health_returns_200_when_running() {
    let state = test_state();
    set_replica(&state).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_health_returns_503_when_stopped() {
    let state = test_state();
    state.update(|s| s.state = MemberState::Stopped).await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// /health reports the PostgreSQL process, not the HA role: a running server
/// pg-ha cannot vouch for (unmanaged recovery, unobserved) is still "up",
/// while /primary and /replica refuse it.
#[tokio::test]
async fn test_health_reports_process_even_when_role_not_vouched() {
    let state = test_state();
    state
        .update(|s| {
            s.pg_running = true;
            s.state = MemberState::Unknown;
            s.role = MemberRole::Replica;
            s.pg_in_recovery = Some(true);
        })
        .await;
    assert_eq!(status_of(state.clone(), "/health").await, StatusCode::OK);
    assert_eq!(
        status_of(state.clone(), "/replica").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        status_of(state, "/primary").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn health_reports_pg_not_ready_for_a_live_unvouched_server() {
    for member_state in [MemberState::Unknown, MemberState::Starting] {
        for path in ["/primary", "/replica", "/sync", "/async"] {
            let state = test_state();
            set_replica(&state).await;
            state
                .update(|s| {
                    s.state = member_state.clone();
                    s.pg_running = true;
                })
                .await;
            assert_health_route(
                &state,
                path,
                StatusCode::SERVICE_UNAVAILABLE,
                Some("pg_not_ready"),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn test_liveness_returns_200_when_recent() {
    let state = test_state();
    state
        .update(|s| s.last_loop_at = Some(std::time::Instant::now()))
        .await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/liveness")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_liveness_returns_503_when_stale() {
    let state = test_state();
    // No last_loop_at set → stale
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/liveness")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn test_noloadbalance_excludes_from_replica() {
    let state = test_state();
    state
        .update(|s| {
            s.role = MemberRole::Replica;
            s.state = MemberState::Running;
            s.pg_running = true;
            s.tags
                .insert("noloadbalance".into(), serde_json::json!(true));
            s.last_loop_at = Some(std::time::Instant::now());
        })
        .await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/replica")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn test_metrics_returns_prometheus_format() {
    let state = test_state();
    state
        .update(|s| {
            s.role = MemberRole::Primary;
            s.state = MemberState::Running;
            s.pg_running = true;
            s.timeline = Some(3);
            s.replication_lag = Some(0);
            s.pending_restart = false;
            s.is_paused = false;
            s.dcs_last_seen = Some(std::time::Instant::now());
        })
        .await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let ct = resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        ct.contains("text/plain"),
        "Expected text/plain content type"
    );

    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("pg_ha_node_role{role=\"primary\"} 1"));
    assert!(text.contains("pg_ha_pg_state{state=\"running\"} 1"));
    assert!(text.contains("pg_ha_replication_lag_bytes 0"));
    assert!(text.contains("pg_ha_timeline 3"));
    assert!(text.contains("pg_ha_pending_restart 0"));
    assert!(text.contains("pg_ha_is_paused 0"));
    assert!(text.contains("pg_ha_dcs_last_seen_seconds"));
}

#[tokio::test]
async fn test_metrics_with_replica_state() {
    let state = test_state();
    state
        .update(|s| {
            s.role = MemberRole::Replica;
            s.state = MemberState::Running;
            s.pg_running = true;
            s.timeline = Some(1);
            s.replication_lag = Some(1024);
            s.pending_restart = true;
            s.is_paused = true;
        })
        .await;
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("pg_ha_node_role{role=\"replica\"} 1"));
    assert!(text.contains("pg_ha_replication_lag_bytes 1024"));
    assert!(text.contains("pg_ha_pending_restart 1"));
    assert!(text.contains("pg_ha_is_paused 1"));
}

#[tokio::test]
async fn test_history_returns_empty_array() {
    let state = test_state();
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/history")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    let entries: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
    assert!(entries.is_empty());
}

#[tokio::test]
async fn test_history_reads_the_dcs() {
    use pg_ha_core::history::{HistoryEntry, HistoryEventType};
    let (state, dcs) = config_state("{}");
    *dcs.history.lock().unwrap() = vec![HistoryEntry {
        timestamp: 10,
        event_type: HistoryEventType::Failover,
        old_leader: Some("node1".into()),
        new_leader: Some("node2".into()),
        reason: "leader lock expired".into(),
        timeline: Some(2),
        lsn: Some(64),
    }];
    let app = build_router(state);
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/history")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    let entries: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["event_type"], "failover");
    assert_eq!(entries[0]["old_leader"], "node1");
    assert_eq!(entries[0]["new_leader"], "node2");
    assert_eq!(entries[0]["reason"], "leader lock expired");
    assert_eq!(entries[0]["timeline"], 2);
    assert_eq!(entries[0]["lsn"], "0/40");
    assert_eq!(entries[0]["timestamp"], "1970-01-01T00:00:10Z");
}
// ─── /config: lease timing constraint (R19) ───

/// DCS stub that only stores the /config value.
struct ConfigDcs {
    config: std::sync::Mutex<Option<String>>,
    /// Version of `config`: every write, by a handler or by the simulated
    /// concurrent writer, bumps it.
    config_version: std::sync::atomic::AtomicU64,
    /// Documents another writer stores right after each read of `/config`
    /// (one per read, in order): the race between a handler's read and its write.
    after_read: std::sync::Mutex<std::collections::VecDeque<String>>,
    /// When set, another writer changes `/config` after every read.
    change_after_every_read: std::sync::atomic::AtomicBool,
    history: std::sync::Mutex<Vec<pg_ha_core::history::HistoryEntry>>,
    /// Number of `set_config_value` calls.
    writes: std::sync::atomic::AtomicUsize,
    /// The `/sync` value `get_cluster` reports.
    sync: std::sync::Mutex<Option<pg_ha_core::cluster::SyncState>>,
    /// The leader `get_cluster` reports (`POST /vote` needs it empty).
    leader: std::sync::Mutex<Option<pg_ha_core::cluster::Leader>>,
    /// The `/recovery` grant `get_cluster` reports.
    recovery: std::sync::Mutex<Option<pg_ha_core::cluster::Recovery>>,
    /// The members `get_cluster` reports (`/cluster` role values).
    members: std::sync::Mutex<Vec<pg_ha_core::cluster::Member>>,
    /// Makes `get_cluster` fail (a DCS read error).
    fail_get_cluster: std::sync::atomic::AtomicBool,
    /// Makes `get_cluster` wait: it signals `get_cluster_entered`, then waits
    /// for `get_cluster_release`.
    block_get_cluster: std::sync::atomic::AtomicBool,
    get_cluster_entered: tokio::sync::Notify,
    get_cluster_release: tokio::sync::Notify,
    /// The identity `node_identity` reports (None: an adapter without one).
    identity: std::sync::Mutex<Option<pg_ha_core::dcs::NodeIdentityInfo>>,
    /// The role `raft_role_name` reports.
    raft_role: std::sync::Mutex<Option<&'static str>>,
    /// What `member_add` answers (None: an error like the trait default).
    member_reply:
        std::sync::Mutex<Option<Result<pg_ha_core::MemberOpOk, pg_ha_core::MemberOpError>>>,
    /// The requests `member_add` received.
    member_seen: std::sync::Mutex<Vec<pg_ha_core::AddMemberRequest>>,
    /// The node ids `member_promote` received, and how often `member_cancel`
    /// was called. Both answer with `member_reply`.
    promote_seen: std::sync::Mutex<Vec<String>>,
    cancel_calls: std::sync::atomic::AtomicUsize,
    /// The (node id, name) pairs `member_remove` received; it answers with
    /// `member_reply`.
    remove_seen: std::sync::Mutex<Vec<(String, String)>>,
    /// What `membership_view` reports.
    membership: std::sync::Mutex<Option<pg_ha_core::MembershipView>>,
    /// The rolling restart record `get_cluster` reports.
    restart_plan: std::sync::Mutex<Option<(pg_ha_core::restart_plan::RestartPlan, u64)>>,
}

#[async_trait::async_trait]
impl pg_ha_core::dcs::DcsAdapter for ConfigDcs {
    async fn member_add(
        &self,
        req: &pg_ha_core::AddMemberRequest,
    ) -> Result<pg_ha_core::MemberOpOk, pg_ha_core::MemberOpError> {
        self.member_seen.lock().unwrap().push(req.clone());
        match self.member_reply.lock().unwrap().clone() {
            Some(reply) => reply,
            None => Err(pg_ha_core::MemberOpError::new(
                pg_ha_core::MemberOpCode::DcsUnavailable,
                "no membership operations",
                serde_json::Value::Null,
            )),
        }
    }
    async fn member_promote(
        &self,
        node_id: &str,
    ) -> Result<pg_ha_core::MemberOpOk, pg_ha_core::MemberOpError> {
        self.promote_seen.lock().unwrap().push(node_id.to_string());
        self.member_reply
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| {
                Err(pg_ha_core::MemberOpError::new(
                    pg_ha_core::MemberOpCode::DcsUnavailable,
                    "no membership operations",
                    serde_json::Value::Null,
                ))
            })
    }
    async fn member_remove(
        &self,
        node_id: &str,
        name: &str,
    ) -> Result<pg_ha_core::MemberOpOk, pg_ha_core::MemberOpError> {
        self.remove_seen
            .lock()
            .unwrap()
            .push((node_id.to_string(), name.to_string()));
        self.member_reply
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| {
                Err(pg_ha_core::MemberOpError::new(
                    pg_ha_core::MemberOpCode::DcsUnavailable,
                    "no membership operations",
                    serde_json::Value::Null,
                ))
            })
    }
    async fn member_cancel(&self) -> Result<pg_ha_core::MemberOpOk, pg_ha_core::MemberOpError> {
        self.cancel_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.member_reply
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| {
                Err(pg_ha_core::MemberOpError::new(
                    pg_ha_core::MemberOpCode::DcsUnavailable,
                    "no membership operations",
                    serde_json::Value::Null,
                ))
            })
    }
    async fn membership_view(&self) -> Option<pg_ha_core::MembershipView> {
        self.membership.lock().unwrap().clone()
    }
    fn node_identity(&self) -> Option<pg_ha_core::dcs::NodeIdentityInfo> {
        self.identity.lock().unwrap().clone()
    }
    fn raft_role_name(&self) -> Option<&'static str> {
        *self.raft_role.lock().unwrap()
    }
    async fn get_cluster(&self) -> pg_ha_core::Result<pg_ha_core::cluster::Cluster> {
        if self
            .block_get_cluster
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            self.get_cluster_entered.notify_one();
            self.get_cluster_release.notified().await;
        }
        if self
            .fail_get_cluster
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(pg_ha_core::error::Error::Dcs("read failed".into()));
        }
        Ok(pg_ha_core::cluster::Cluster {
            sync_state: self.sync.lock().unwrap().clone(),
            leader: self.leader.lock().unwrap().clone(),
            recovery: self.recovery.lock().unwrap().clone(),
            members: self.members.lock().unwrap().clone(),
            restart_plan: self.restart_plan.lock().unwrap().clone(),
            ..Default::default()
        })
    }
    async fn attempt_to_acquire_leader(&self) -> pg_ha_core::Result<bool> {
        Ok(false)
    }
    async fn update_leader(&self, _: &pg_ha_core::cluster::Leader) -> pg_ha_core::Result<bool> {
        Ok(false)
    }
    async fn delete_leader(&self, _: &pg_ha_core::cluster::Leader) -> pg_ha_core::Result<bool> {
        Ok(false)
    }
    async fn touch_member(&self, _: &serde_json::Value) -> pg_ha_core::Result<bool> {
        Ok(true)
    }
    async fn initialize(&self, _: &str) -> pg_ha_core::Result<bool> {
        Ok(false)
    }
    async fn set_failover_value(&self, _: &str) -> pg_ha_core::Result<bool> {
        Ok(true)
    }
    async fn set_sync_value(&self, _: &str) -> pg_ha_core::Result<bool> {
        Ok(true)
    }
    async fn set_config_value(&self, value: &str) -> pg_ha_core::Result<bool> {
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.config.lock().unwrap() = Some(value.to_string());
        self.config_version
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(true)
    }
    async fn get_config_value(&self) -> pg_ha_core::Result<Option<String>> {
        let read = self.config.lock().unwrap().clone();
        self.concurrent_writer();
        Ok(read)
    }
    async fn read_config(&self) -> pg_ha_core::Result<Option<(String, u64)>> {
        let read = self.config.lock().unwrap().clone().map(|doc| {
            (
                doc,
                self.config_version
                    .load(std::sync::atomic::Ordering::SeqCst),
            )
        });
        self.concurrent_writer();
        Ok(read)
    }
    async fn write_config(&self, value: &str, expected: Option<u64>) -> pg_ha_core::Result<bool> {
        let mut config = self.config.lock().unwrap();
        let version = self
            .config_version
            .load(std::sync::atomic::Ordering::SeqCst);
        let current = config.as_ref().map(|_| version);
        if current != expected {
            return Ok(false);
        }
        self.writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *config = Some(value.to_string());
        self.config_version
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(true)
    }
    async fn write_cluster_timeline(
        &self,
        _: &pg_ha_core::cluster::TimelineRecord,
        _: Option<u64>,
    ) -> pg_ha_core::Result<bool> {
        Ok(true)
    }
    async fn read_history(
        &self,
    ) -> pg_ha_core::Result<(Vec<pg_ha_core::history::HistoryEntry>, Option<u64>)> {
        Ok((self.history.lock().unwrap().clone(), Some(1)))
    }
    async fn write_history(
        &self,
        _: &[pg_ha_core::history::HistoryEntry],
        _: Option<u64>,
    ) -> pg_ha_core::Result<bool> {
        Ok(true)
    }
    fn ttl(&self) -> u64 {
        15
    }
    fn loop_wait(&self) -> u64 {
        5
    }
}

impl ConfigDcs {
    /// What another writer does between a handler's read and its write.
    fn concurrent_writer(&self) {
        if let Some(doc) = self.after_read.lock().unwrap().pop_front() {
            *self.config.lock().unwrap() = Some(doc);
            self.config_version
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        } else if self
            .change_after_every_read
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            let mut config = self.config.lock().unwrap();
            let mut doc: serde_json::Value =
                serde_json::from_str(config.as_deref().unwrap()).unwrap();
            let next = doc["maximum_lag_on_failover"].as_u64().unwrap_or(0) + 1;
            doc["maximum_lag_on_failover"] = next.into();
            *config = Some(doc.to_string());
            self.config_version
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}
/// Docker cluster values: ttl 15, loop_wait 5, retry_timeout 5, margin 5.
fn config_state(stored: &str) -> (AppState, std::sync::Arc<ConfigDcs>) {
    let dcs = std::sync::Arc::new(ConfigDcs {
        config: std::sync::Mutex::new(Some(stored.to_string())),
        config_version: std::sync::atomic::AtomicU64::new(1),
        after_read: std::sync::Mutex::new(std::collections::VecDeque::new()),
        change_after_every_read: std::sync::atomic::AtomicBool::new(false),
        history: std::sync::Mutex::new(Vec::new()),
        writes: std::sync::atomic::AtomicUsize::new(0),
        sync: std::sync::Mutex::new(None),
        leader: std::sync::Mutex::new(None),
        recovery: std::sync::Mutex::new(None),
        members: std::sync::Mutex::new(Vec::new()),
        fail_get_cluster: std::sync::atomic::AtomicBool::new(false),
        block_get_cluster: std::sync::atomic::AtomicBool::new(false),
        get_cluster_entered: tokio::sync::Notify::new(),
        get_cluster_release: tokio::sync::Notify::new(),
        identity: std::sync::Mutex::new(None),
        raft_role: std::sync::Mutex::new(None),
        member_reply: std::sync::Mutex::new(None),
        remove_seen: std::sync::Mutex::new(Vec::new()),
        member_seen: std::sync::Mutex::new(Vec::new()),
        promote_seen: std::sync::Mutex::new(Vec::new()),
        cancel_calls: std::sync::atomic::AtomicUsize::new(0),
        membership: std::sync::Mutex::new(None),
        restart_plan: std::sync::Mutex::new(None),
    });
    let state = AppState::with_dcs(
        "node1".into(),
        "test-cluster".into(),
        15,
        dcs.clone(),
        pg_ha_core::config::LeaseTiming {
            ttl: 15,
            loop_wait: 5,
            retry_timeout: 5,
            safety_margin: 5,
        },
    );
    (state, dcs)
}

async fn send_config(state: AppState, method: &str, body: &str) -> (StatusCode, String) {
    let resp = build_router(state)
        .oneshot(
            Request::builder()
                .method(method)
                .uri("/config")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

fn stored_config(dcs: &ConfigDcs) -> serde_json::Value {
    serde_json::from_str(dcs.config.lock().unwrap().as_deref().unwrap()).unwrap()
}

#[tokio::test]
async fn test_patch_config_rejects_timing_below_lease_requirement() {
    let stored = r#"{"loop_wait":5,"ttl":15,"pause":false}"#;
    let (state, dcs) = config_state(stored);
    // 15 < 6 + 5 + 5
    let (status, body) = send_config(state, "PATCH", r#"{"loop_wait":6}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    for part in [
        "not changed",
        "ttl (15)",
        "loop_wait (6)",
        "retry_timeout (5)",
        "watchdog.safety_margin (5)",
        "= 16",
    ] {
        assert!(body.contains(part), "missing {part:?} in {body}");
    }
    let before: serde_json::Value = serde_json::from_str(stored).unwrap();
    assert_eq!(
        stored_config(&dcs),
        before,
        "the change must not be applied"
    );
}

#[tokio::test]
async fn test_put_config_rejects_timing_below_lease_requirement() {
    let stored = r#"{"loop_wait":5,"ttl":15}"#;
    let (state, dcs) = config_state(stored);
    // 14 < 5 + 5 + 5
    let (status, body) = send_config(state, "PUT", r#"{"loop_wait":5,"ttl":14}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body.contains("ttl (14)"), "{body}");
    let before: serde_json::Value = serde_json::from_str(stored).unwrap();
    assert_eq!(
        stored_config(&dcs),
        before,
        "the change must not be applied"
    );
}

#[tokio::test]
async fn test_config_accepts_timing_that_meets_lease_requirement() {
    let (state, dcs) = config_state(r#"{"loop_wait":5,"ttl":15}"#);
    // 30 >= 10 + 5 + 5
    let (status, body) = send_config(state.clone(), "PATCH", r#"{"loop_wait":10,"ttl":30}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(stored_config(&dcs)["ttl"], 30);
    // Updates that leave the three values alone are not checked.
    let (status, body) = send_config(state, "PATCH", r#"{"pause":true}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(stored_config(&dcs)["pause"], true);
}

const ACCEPTED: &str = r#"expected one of \"async\", \"sync\", \"quorum\" (lowercase)"#;

fn config_writes(dcs: &ConfigDcs) -> usize {
    dcs.writes.load(std::sync::atomic::Ordering::SeqCst)
}

/// Invalid `synchronous_mode` values are a 400 naming the accepted values,
/// and nothing reaches the DCS (PATCH and PUT).
#[tokio::test]
async fn test_config_rejects_invalid_synchronous_mode_and_writes_nothing() {
    let stored = r#"{"loop_wait":5,"ttl":15,"synchronous_mode":"sync"}"#;
    for bad in [
        "true",
        "false",
        r#""on""#,
        r#""off""#,
        r#""Sync""#,
        r#""QUORUM""#,
        r#""""#,
        "1",
        "[]",
    ] {
        for (method, body) in [
            ("PATCH", format!(r#"{{"synchronous_mode":{bad}}}"#)),
            (
                "PUT",
                format!(r#"{{"loop_wait":5,"ttl":15,"synchronous_mode":{bad}}}"#),
            ),
        ] {
            let (state, dcs) = config_state(stored);
            let (status, resp) = send_config(state, method, &body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {bad}: {resp}");
            assert!(
                resp.contains("synchronous_mode: invalid value"),
                "{method} {bad}: {resp}"
            );
            assert!(resp.contains(ACCEPTED), "{method} {bad}: {resp}");
            assert_eq!(config_writes(&dcs), 0, "{method} {bad}: nothing written");
            assert_eq!(dcs.config.lock().unwrap().as_deref(), Some(stored));
        }
    }
}

#[tokio::test]
async fn test_patch_config_accepts_the_three_strings() {
    for mode in ["async", "sync", "quorum"] {
        let (state, dcs) = config_state(r#"{"loop_wait":5,"ttl":15}"#);
        let (status, resp) = send_config(
            state.clone(),
            "PATCH",
            &format!(r#"{{"synchronous_mode":"{mode}"}}"#),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{mode}: {resp}");
        assert_eq!(stored_config(&dcs)["synchronous_mode"], mode);
        assert_eq!(stored_config(&dcs)["ttl"], 15, "other keys kept");
        // GET /config returns the string form.
        let (status, resp) = body_text(state, "/config").await;
        assert_eq!(status, StatusCode::OK);
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["synchronous_mode"], mode);
    }
    // An explicit null is rejected (PATCH and PUT): 400, nothing written. It
    // would otherwise silently mean async.
    for method in ["PATCH", "PUT"] {
        let (state, dcs) = config_state(r#"{"synchronous_mode":"quorum","ttl":15,"loop_wait":5}"#);
        let before = stored_config(&dcs);
        let (status, resp) = send_config(state, method, r#"{"synchronous_mode":null}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{method}: {resp}");
        assert!(resp.contains(r#"expected one of"#), "{method}: {resp}");
        assert_eq!(stored_config(&dcs), before, "{method}: nothing written");
    }
    // PUT with a valid value.
    let (state, dcs) = config_state("{}");
    let (status, resp) = send_config(state, "PUT", r#"{"synchronous_mode":"quorum"}"#).await;
    assert_eq!(status, StatusCode::OK, "{resp}");
    assert_eq!(stored_config(&dcs)["synchronous_mode"], "quorum");
}

/// A stored document that does not parse (an old `synchronous_mode: true`) is
/// never patched on top of the defaults: 409, nothing written. PUT repairs it.
#[tokio::test]
async fn test_patch_config_refuses_an_invalid_stored_document() {
    let stored = r#"{"synchronous_mode":true,"synchronous_node_count":2,"ttl":15,"loop_wait":5}"#;
    let (state, dcs) = config_state(stored);
    let (status, resp) = send_config(state.clone(), "PATCH", r#"{"pause":true}"#).await;
    assert_eq!(status, StatusCode::CONFLICT, "{resp}");
    assert!(resp.contains("stored /config is invalid"), "{resp}");
    assert!(resp.contains(ACCEPTED), "{resp}");
    assert_eq!(config_writes(&dcs), 0);
    assert_eq!(dcs.config.lock().unwrap().as_deref(), Some(stored));
    // Even a PATCH that carries a valid value for the bad key is refused:
    // the operator sees the whole document and replaces it.
    let (status, _) = send_config(state.clone(), "PATCH", r#"{"synchronous_mode":"sync"}"#).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(config_writes(&dcs), 0);
    let (status, resp) = send_config(
        state,
        "PUT",
        r#"{"synchronous_mode":"sync","synchronous_node_count":2,"ttl":15,"loop_wait":5}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resp}");
    assert_eq!(stored_config(&dcs)["synchronous_mode"], "sync");
    assert_eq!(config_writes(&dcs), 1);
}

/// Two PATCH requests based on the same stored document: the second writer
/// lands between the first one's read and write. Both changes must survive.
#[tokio::test]
async fn test_patch_config_keeps_a_change_made_between_read_and_write() {
    let (state, dcs) = config_state(r#"{"loop_wait":5,"ttl":15,"pause":false}"#);
    dcs.after_read.lock().unwrap().push_back(
        r#"{"loop_wait":5,"ttl":15,"pause":false,"maximum_lag_on_failover":777}"#.into(),
    );
    let (status, resp) = send_config(state, "PATCH", r#"{"pause":true}"#).await;
    assert_eq!(status, StatusCode::OK, "{resp}");
    let stored = stored_config(&dcs);
    assert_eq!(stored["pause"], true, "{stored}");
    assert_eq!(stored["maximum_lag_on_failover"], 777, "{stored}");
    let body: serde_json::Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(
        body["maximum_lag_on_failover"], 777,
        "the answer shows what was stored"
    );
}
/// Two conflicts in a row are retried; the third attempt lands.
#[tokio::test]
async fn test_patch_config_retries_after_repeated_conflicts() {
    let (state, dcs) = config_state(r#"{"loop_wait":5,"ttl":15,"pause":false}"#);
    for lag in [100, 200] {
        dcs.after_read.lock().unwrap().push_back(format!(
            r#"{{"loop_wait":5,"ttl":15,"pause":false,"maximum_lag_on_failover":{lag}}}"#
        ));
    }
    let (status, resp) = send_config(state, "PATCH", r#"{"pause":true}"#).await;
    assert_eq!(status, StatusCode::OK, "{resp}");
    let stored = stored_config(&dcs);
    assert_eq!(stored["pause"], true, "{stored}");
    assert_eq!(stored["maximum_lag_on_failover"], 200, "{stored}");
}
/// A document that changes after every read exhausts the retries: 409 with
/// the standard error object, and the patch is not written.
#[tokio::test]
async fn test_patch_config_answers_409_when_the_retries_are_exhausted() {
    let (state, dcs) = config_state(r#"{"loop_wait":5,"ttl":15,"pause":false}"#);
    dcs.change_after_every_read
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (status, resp) = send_config(state, "PATCH", r#"{"pause":true}"#).await;
    assert_eq!(status, StatusCode::CONFLICT, "{resp}");
    let body: serde_json::Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(body["code"], "write_conflict", "{resp}");
    assert!(
        body["message"].is_string() && body.get("details").is_some(),
        "{resp}"
    );
    assert_eq!(
        stored_config(&dcs)["pause"],
        false,
        "the patch was not written"
    );
}
/// PUT is validated against the document it replaces. The body repeats a
/// parameter the validation only tolerates because it is already stored; the
/// parameter is removed between the read and the write, so the write must
/// not go through unchecked.
#[tokio::test]
async fn test_put_config_is_validated_against_the_version_it_replaces() {
    let stored = r#"{"loop_wait":5,"ttl":15,"postgresql":{"parameters":{"bad-name":"1"}}}"#;
    let (state, dcs) = config_state(stored);
    dcs.after_read
        .lock()
        .unwrap()
        .push_back(r#"{"loop_wait":5,"ttl":15}"#.into());
    let (status, resp) = send_config(state, "PUT", stored).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{resp}");
    assert!(resp.contains("pg_parameter_rejected"), "{resp}");
    assert!(
        !dcs.config
            .lock()
            .unwrap()
            .as_deref()
            .unwrap()
            .contains("bad-name")
    );
}
async fn body_text(state: AppState, uri: &str) -> (StatusCode, String) {
    let resp = build_router(state)
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

/// A leaderless, stuck cluster makes `/replica` 503 with the reason;
/// `/primary` and `/health` keep answering from their own state, and clearing
/// the flag brings the replica back.
#[tokio::test]
async fn test_replica_is_503_with_the_reason_only_while_stuck() {
    let state = test_state();
    set_replica(&state).await;
    let (status, body) = body_text(state.clone(), "/replica").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(!body.contains("leaderless_stuck"), "{body}");
    state.update(|s| s.leaderless_stuck = true).await;
    let (status, body) = body_text(state.clone(), "/replica").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["reason"], "leaderless_stuck");
    // The lag query string does not change it.
    assert_eq!(
        status_of(state.clone(), "/replica?lag=100000").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Other endpoints are not affected by the flag.
    assert_eq!(
        status_of(state.clone(), "/primary").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "a replica is never primary"
    );
    assert_eq!(status_of(state.clone(), "/health").await, StatusCode::OK);
    state.update(|s| s.leaderless_stuck = false).await;
    assert_eq!(status_of(state, "/replica").await, StatusCode::OK);
}
/// The flag never touches `/primary` or `/health` of the primary.
#[tokio::test]
async fn test_stuck_flag_does_not_affect_the_primary_endpoints() {
    let state = test_state();
    set_primary(&state).await;
    state
        .update(|s| {
            s.leaderless_stuck = true;
            s.election_stalled = true;
        })
        .await;
    assert_eq!(status_of(state.clone(), "/primary").await, StatusCode::OK);
    assert_eq!(status_of(state, "/health").await, StatusCode::OK);
}
/// A node that is not a healthy replica for another reason keeps its
/// own 503 and does not claim the stuck reason when the cluster is fine.
#[tokio::test]
async fn test_replica_503_without_the_flag_has_no_stuck_reason() {
    let state = test_state();
    set_replica(&state).await;
    state.update(|s| s.rewind_check = true).await;
    let (status, body) = body_text(state, "/replica").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(!body.contains("leaderless_stuck"), "{body}");
    assert!(body.contains("rewind_check_pending"), "{body}");
}
/// An unknown lag fails open: 200 with `"replication_lag_bytes": null`, never 503.
#[tokio::test]
async fn test_replica_lag_unknown_fails_open() {
    let state = test_state();
    set_replica(&state).await;
    state.update(|s| s.replication_lag = None).await;
    let (status, body) = body_text(state, "/replica?lag=10").await;
    assert_eq!(status, StatusCode::OK);
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(json["replication_lag_bytes"].is_null());
    assert_eq!(json["lag_limit_bytes"], 10);
}

/// The limit is exclusive of equality: lag == max passes, max+1 fails.
#[tokio::test]
async fn test_replica_lag_known_boundary() {
    let state = test_state();
    set_replica(&state).await;
    assert_eq!(
        status_of(state.clone(), "/replica?lag=45").await,
        StatusCode::OK
    );
    assert_eq!(
        status_of(state, "/replica?lag=44").await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

/// Unknown timeline / lag omit the sample line (HELP/TYPE stay).
#[tokio::test]
async fn test_metrics_omit_unknown_samples() {
    let state = test_state();
    set_replica(&state).await;
    state
        .update(|s| {
            s.timeline = None;
            s.replication_lag = None;
        })
        .await;
    let (_, text) = body_text(state, "/metrics").await;
    assert!(text.contains("# TYPE pg_ha_replication_lag_bytes gauge"));
    assert!(text.contains("# TYPE pg_ha_timeline gauge"));
    assert!(!text.contains("\npg_ha_replication_lag_bytes "));
    assert!(!text.contains("\npg_ha_timeline "));
}

/// /primary and /node expose the three fields.
#[tokio::test]
async fn test_primary_and_node_show_fields() {
    let state = test_state();
    set_primary(&state).await;
    state.update(|s| s.replication_lag = Some(0)).await;
    let (status, body) = body_text(state.clone(), "/primary").await;
    assert_eq!(status, StatusCode::OK);
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["timeline"], 1);
    assert_eq!(json["wal_position"], "0/3039");
    let (_, body) = body_text(state, "/node").await;
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["timeline"], 1);
    assert_eq!(json["wal_position"], "0/3039");
    assert_eq!(json["replication_lag_bytes"], 0);
}

// ───────────────────────── GET /wal ─────────────────────────
mod wal_endpoint {
    use super::*;
    use async_trait::async_trait;
    use pg_ha_core::error::{Error, Result as CoreResult};
    use pg_ha_core::{LiveWalProbe, WalStatus};
    use std::sync::Arc;
    use tokio::sync::Notify;

    enum Script {
        Ok(Option<u64>),
        Fail,
        Park(Arc<Notify>),
        Hang,
    }
    struct FakeProbe(Script);
    #[async_trait]
    impl LiveWalProbe for FakeProbe {
        async fn probe(&self) -> CoreResult<WalStatus> {
            match &self.0 {
                Script::Ok(tl) => Ok(WalStatus {
                    timeline: *tl,
                    wal_position: 4242,
                    in_recovery: true,
                }),
                Script::Fail => Err(Error::Postgres("down".into())),
                Script::Park(n) => {
                    n.notified().await;
                    Ok(WalStatus {
                        timeline: Some(1),
                        wal_position: 1,
                        in_recovery: false,
                    })
                }
                Script::Hang => std::future::pending().await,
            }
        }
        async fn timeline_history(&self, timeline: u64) -> Option<Vec<(u64, u64)>> {
            (timeline == 2).then(|| vec![(1, 0x700_0040)])
        }
    }
    fn state_with(script: Script) -> AppState {
        test_state().with_wal_probe(Arc::new(FakeProbe(script)))
    }
    /// The `GET /wal` / `POST /vote` body: exact keys and JSON types.
    pub(super) fn assert_wal_shape(body: &serde_json::Value) {
        let obj = body.as_object().unwrap();
        let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "fenced",
                "name",
                "pg_ha_version",
                "pg_in_recovery",
                "scope",
                "timeline",
                "timeline_history",
                "wal_position"
            ]
        );
        assert!(body["name"].is_string() && body["scope"].is_string());
        assert!(body["timeline"].is_u64());
        let lsn = |v: &serde_json::Value| pg_ha_core::parse_lsn(v.as_str().unwrap()).is_some();
        assert!(lsn(&body["wal_position"]), "{body}");
        assert!(body["pg_in_recovery"].is_boolean() && body["fenced"].is_boolean());
        assert!(body["pg_ha_version"].is_string());
        for e in body["timeline_history"].as_array().unwrap() {
            assert_eq!(e.as_object().unwrap().len(), 2);
            assert!(e["timeline"].is_u64());
            assert!(lsn(&e["switchpoint"]), "{e}");
        }
    }
    async fn get_wal(app: axum::Router) -> (StatusCode, serde_json::Value) {
        let resp = app
            .oneshot(Request::builder().uri("/wal").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn default_state_is_503() {
        let (status, _) = get_wal(build_router(test_state())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
    #[tokio::test]
    async fn ok_has_all_fields() {
        let (status, body) = get_wal(build_router(state_with(Script::Ok(Some(7))))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["name"], "node1");
        assert_eq!(body["scope"], "test-cluster");
        assert_eq!(body["timeline"], 7);
        assert_eq!(body["pg_ha_version"], pg_ha_core::VERSION);
        assert_eq!(body["wal_position"], "0/1092");
        assert_eq!(body["pg_in_recovery"], true);
        assert_eq!(body["fenced"], false);
    }
    /// Every key is always present with a fixed type, with and without a
    /// history file; `/vote` has the same key set.
    #[tokio::test]
    async fn body_has_the_fixed_key_set() {
        for tl in [7u64, 2] {
            let (_, body) = get_wal(build_router(state_with(Script::Ok(Some(tl))))).await;
            assert_wal_shape(&body);
        }
    }
    /// The node's own history file for its timeline is published; `[]`
    /// (never absent or null) when there is none.
    #[tokio::test]
    async fn timeline_history_is_published() {
        let (_, body) = get_wal(build_router(state_with(Script::Ok(Some(2))))).await;
        assert_eq!(
            body["timeline_history"],
            serde_json::json!([{"timeline": 1, "switchpoint": "0/7000040"}])
        );
        let (_, body) = get_wal(build_router(state_with(Script::Ok(Some(7))))).await;
        assert_eq!(body["timeline_history"], serde_json::json!([]));
    }
    #[tokio::test]
    async fn probe_error_is_503() {
        let (status, body) = get_wal(build_router(state_with(Script::Fail))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "wal_unavailable");
        assert!(body["message"].as_str().unwrap().contains("down"));
    }
    #[tokio::test]
    async fn unknown_timeline_is_503() {
        let (status, body) = get_wal(build_router(state_with(Script::Ok(None)))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "wal_unavailable");
    }
    #[tokio::test]
    async fn ninth_concurrent_request_is_busy_then_recovers() {
        let gate = Arc::new(Notify::new());
        let state = state_with(Script::Park(gate.clone()));
        let app = build_router(state);
        let mut parked = Vec::new();
        for _ in 0..crate::state::WAL_MAX_CONCURRENT {
            parked.push(tokio::spawn(get_wal(app.clone())));
        }
        // Let every parked request take its permit and reach the probe.
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        let (status, body) = get_wal(app.clone()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "busy");
        gate.notify_waiters();
        for h in parked {
            assert_eq!(h.await.unwrap().0, StatusCode::OK);
        }
        // Permits are back: a later request is served (parks again, so notify it).
        let later = tokio::spawn(get_wal(app.clone()));
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        gate.notify_waiters();
        assert_eq!(later.await.unwrap().0, StatusCode::OK);
    }
    #[tokio::test]
    async fn hanging_probe_times_out_503() {
        // The probe never completes; only the outer timeout (shrunk) can end it.
        let state = state_with(Script::Hang).with_wal_timeout(std::time::Duration::from_millis(20));
        let (status, body) = get_wal(build_router(state)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "timeout");
        assert!(body["message"].as_str().unwrap().contains("timed out"));
    }
    #[tokio::test]
    async fn open_when_basic_auth_configured() {
        let app = build_router_with_commands(
            state_with(Script::Ok(Some(1))),
            None,
            AuthConfig {
                username: Some("u".into()),
                password: Some("p".into()),
            },
        );
        let (status, _) = get_wal(app).await;
        assert_eq!(status, StatusCode::OK);
    }
}

/// The node's own configured tags reach the API state: `/node` reports
/// them and a healthy replica with `noloadbalance` is 503 on `/replica`.
#[tokio::test]
async fn test_own_noloadbalance_tag_from_config_makes_replica_503() {
    let state = test_state();
    set_replica(&state).await;
    let (status, _) = body_text(state.clone(), "/replica").await;
    assert_eq!(status, StatusCode::OK, "healthy replica without the tag");

    let tags = pg_ha_core::config::Tags {
        noloadbalance: true,
        nosync: true,
        ..Default::default()
    };
    state.update(|s| s.set_own_tags(&tags)).await;

    let (status, body) = body_text(state.clone(), "/replica").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["reason"], "noloadbalance");

    let (_, body) = body_text(state, "/node").await;
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["tags"]["noloadbalance"], true);
    assert_eq!(json["tags"]["nosync"], true);
    assert_eq!(json["tags"]["failover_priority"], 1);
}

#[tokio::test]
async fn test_default_own_tags_keep_replica_200_and_report_defaults() {
    let state = test_state();
    set_replica(&state).await;
    state
        .update(|s| s.set_own_tags(&pg_ha_core::config::Tags::default()))
        .await;
    let (status, _) = body_text(state.clone(), "/replica").await;
    assert_eq!(status, StatusCode::OK);
    let (_, body) = body_text(state, "/node").await;
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(json["tags"]["nofailover"], false);
    assert_eq!(json["tags"]["noloadbalance"], false);
}

// ─── GET /cluster: the `sync` object ───

fn sync_value(
    voters: Option<&str>,
    quorum: u32,
    kind: pg_ha_core::cluster::SyncKind,
) -> pg_ha_core::cluster::SyncState {
    pg_ha_core::cluster::SyncState {
        leader: "node1".into(),
        sync_standby: voters.map(Into::into),
        quorum,
        kind,
    }
}

async fn cluster_sync(
    sync: Option<pg_ha_core::cluster::SyncState>,
    quorum_n: Option<usize>,
) -> serde_json::Value {
    let (state, dcs) = config_state("{}");
    *dcs.sync.lock().unwrap() = sync;
    state.update(|s| s.quorum_n = quorum_n).await;
    let resp = build_router(state)
        .oneshot(
            Request::builder()
                .uri("/cluster")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["scope"], "test-cluster");
    json
}

#[tokio::test]
async fn cluster_sync_is_null_without_a_sync_state() {
    let json = cluster_sync(None, None).await;
    assert!(json.as_object().unwrap().contains_key("sync"));
    assert!(json["sync"].is_null());
}

/// `/cluster` carries the `election` object; `hint` only when stuck.
#[tokio::test]
async fn cluster_election_follows_the_flags() {
    let (state, _dcs) = config_state("{}");
    let get = |state: AppState| async move {
        let resp = build_router(state)
            .oneshot(
                Request::builder()
                    .uri("/cluster")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()
    };
    let json = get(state.clone()).await;
    assert_eq!(json["election"]["stalled"], false);
    assert_eq!(json["election"]["leaderless_stuck"], false);
    assert!(json["election"]["hint"].is_null());
    state.update(|s| s.election_stalled = true).await;
    let json = get(state.clone()).await;
    assert_eq!(json["election"]["stalled"], true);
    assert_eq!(json["election"]["leaderless_stuck"], false);
    assert!(json["election"]["hint"].is_null());
    state.update(|s| s.leaderless_stuck = true).await;
    let json = get(state).await;
    assert_eq!(json["election"]["leaderless_stuck"], true);
    assert_eq!(json["election"]["hint"], "pg-ha-ctl recover");
}
#[tokio::test]
async fn cluster_sync_reports_an_unrelaxed_quorum_window() {
    use pg_ha_core::cluster::SyncKind;
    let json = cluster_sync(
        Some(sync_value(Some("node2,node3"), 2, SyncKind::Quorum)),
        Some(1),
    )
    .await;
    assert_eq!(
        json["sync"],
        serde_json::json!({
            "kind": "quorum",
            "voters": ["node2", "node3"],
            "quorum": 2,
            "n": 1,
            "settled": false,
        })
    );
}

#[tokio::test]
async fn cluster_sync_reports_a_settled_quorum() {
    use pg_ha_core::cluster::SyncKind;
    let json = cluster_sync(
        Some(sync_value(Some("node2,node3"), 1, SyncKind::Quorum)),
        Some(1),
    )
    .await;
    assert_eq!(json["sync"]["quorum"], 1);
    assert_eq!(json["sync"]["settled"], true);
}

#[tokio::test]
async fn cluster_sync_has_null_n_and_settled_when_this_node_does_not_know_n() {
    use pg_ha_core::cluster::SyncKind;
    // A replica, or a leader before its first read: kind, voters and q only.
    let json = cluster_sync(
        Some(sync_value(Some("node2,node3"), 2, SyncKind::Quorum)),
        None,
    )
    .await;
    assert_eq!(json["sync"]["kind"], "quorum");
    assert_eq!(
        json["sync"]["voters"],
        serde_json::json!(["node2", "node3"])
    );
    assert_eq!(json["sync"]["quorum"], 2);
    assert!(json["sync"]["n"].is_null());
    assert!(json["sync"]["settled"].is_null());
}

#[tokio::test]
async fn cluster_sync_for_priority_hides_the_legacy_quorum_field() {
    use pg_ha_core::cluster::SyncKind;
    // Even with an `n` left over from a quorum period: not a quorum `/sync`.
    let json = cluster_sync(
        Some(sync_value(Some("node2"), 1, SyncKind::Priority)),
        Some(1),
    )
    .await;
    assert_eq!(
        json["sync"],
        serde_json::json!({
            "kind": "priority",
            "voters": ["node2"],
            "quorum": null,
            "n": null,
            "settled": null,
        })
    );
}

// ───────────────────────── POST /vote ─────────────────────────
mod vote_endpoint {
    use super::wal_endpoint::assert_wal_shape;
    use super::*;
    use async_trait::async_trait;
    use pg_ha_core::error::{Error, Result as CoreResult};
    use pg_ha_core::{VoteFencer, WalStatus};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    enum Script {
        Ok,
        Fail,
        Hang,
    }
    struct FakeFencer {
        script: Script,
        calls: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl VoteFencer for FakeFencer {
        async fn fence_and_read(&self) -> CoreResult<WalStatus> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match self.script {
                Script::Ok => Ok(WalStatus {
                    timeline: Some(3),
                    wal_position: 777,
                    in_recovery: true,
                }),
                Script::Fail => Err(Error::Postgres("fence not confirmed".into())),
                Script::Hang => std::future::pending().await,
            }
        }
    }
    fn fencer(script: Script) -> (Arc<dyn VoteFencer>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(FakeFencer {
                script,
                calls: calls.clone(),
            }),
            calls,
        )
    }
    async fn post_vote(app: axum::Router) -> (StatusCode, serde_json::Value) {
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/vote")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    fn auth_app() -> (axum::Router, Arc<AtomicUsize>) {
        let (f, calls) = fencer(Script::Ok);
        let app = build_router_with_commands(
            test_state().with_vote_fencer(f),
            None,
            AuthConfig {
                username: Some("u".into()),
                password: Some("p".into()),
            },
        );
        (app, calls)
    }

    async fn post_vote_with(app: axum::Router, authorization: Option<&str>) -> StatusCode {
        let mut req = Request::builder().method("POST").uri("/vote");
        if let Some(value) = authorization {
            req = req.header("authorization", value);
        }
        app.oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn requires_basic_auth_when_configured() {
        let (app, calls) = auth_app();
        assert_eq!(
            post_vote_with(app.clone(), None).await,
            StatusCode::UNAUTHORIZED
        );
        // base64("u:wrong")
        assert_eq!(
            post_vote_with(app.clone(), Some("Basic dTp3cm9uZw==")).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0, "no fence without auth");
        // base64("u:p")
        assert_eq!(
            post_vote_with(app, Some("Basic dTpw")).await,
            StatusCode::OK
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn without_fencer_is_503() {
        let (status, body) = post_vote(build_router(test_state())).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "wal_unavailable");
    }

    #[tokio::test]
    async fn ok_answers_after_the_fence_and_is_not_a_get() {
        let (f, calls) = fencer(Script::Ok);
        let app = build_router(test_state().with_vote_fencer(f));
        let (status, body) = post_vote(app.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["name"], "node1");
        assert_eq!(body["timeline"], 3);
        assert_eq!(body["wal_position"], "0/309");
        assert_eq!(body["fenced"], true);
        assert_wal_shape(&body);
        assert_eq!(body["timeline_history"], serde_json::json!([]));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // A GET (the plain read) never fences.
        let resp = app
            .oneshot(Request::builder().uri("/vote").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// The vote answer carries the same history as `GET /wal`.
    #[tokio::test]
    async fn answer_carries_the_timeline_history() {
        struct History;
        #[async_trait]
        impl pg_ha_core::LiveWalProbe for History {
            async fn probe(&self) -> CoreResult<WalStatus> {
                Err(Error::Postgres("unused".into()))
            }
            async fn timeline_history(&self, _timeline: u64) -> Option<Vec<(u64, u64)>> {
                Some(vec![(1, 0x1_0000_0028), (2, 0xFF)])
            }
        }
        let (f, _) = fencer(Script::Ok);
        let state = test_state()
            .with_vote_fencer(f)
            .with_wal_probe(Arc::new(History));
        let (status, body) = post_vote(build_router(state)).await;
        assert_eq!(status, StatusCode::OK);
        assert_wal_shape(&body);
        assert_eq!(
            body["timeline_history"],
            serde_json::json!([
                {"timeline": 1, "switchpoint": "1/28"},
                {"timeline": 2, "switchpoint": "0/FF"}
            ])
        );
    }
    #[tokio::test]
    async fn unconfirmed_fence_is_503_and_gives_no_position() {
        let (f, _) = fencer(Script::Fail);
        let (status, body) = post_vote(build_router(test_state().with_vote_fencer(f))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "wal_unavailable");
        assert!(body["message"].as_str().unwrap().contains("fence"));
        assert!(body.get("wal_position").is_none());
    }

    #[tokio::test]
    async fn hanging_fence_times_out_503() {
        let (f, _) = fencer(Script::Hang);
        let state = test_state()
            .with_vote_fencer(f)
            .with_wal_timeout(std::time::Duration::from_millis(20));
        let (status, body) = post_vote(build_router(state)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "timeout");
        assert!(body["message"].as_str().unwrap().contains("timed out"));
    }

    #[tokio::test]
    async fn refused_while_the_leader_lock_is_held() {
        let (state, dcs) = config_state("{}");
        *dcs.leader.lock().unwrap() = Some(pg_ha_core::cluster::Leader {
            name: "node9".into(),
            version: 1,
        });
        let (f, calls) = fencer(Script::Ok);
        let (status, body) = post_vote(build_router(state.with_vote_fencer(f))).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_error_object(&body, "leader_lock_held");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "no fence while a leader holds the lock"
        );
    }

    #[tokio::test]
    async fn served_when_the_lock_is_free() {
        let (state, _dcs) = config_state("{}");
        let (f, calls) = fencer(Script::Ok);
        let (status, _) = post_vote(build_router(state.with_vote_fencer(f))).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

// ───────────────────────── /recovery ─────────────────────────
mod recovery {
    use super::*;
    use pg_ha_core::commands::{CommandResponse, ManagementCommand};
    use std::sync::{Arc, Mutex};

    const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    /// A fake HA loop: records every command and answers with `reply`.
    fn app_with(
        auth: bool,
        reply: CommandResponse,
    ) -> (axum::Router, Arc<Mutex<Vec<ManagementCommand>>>) {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(
            ManagementCommand,
            tokio::sync::mpsc::Sender<CommandResponse>,
        )>(8);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            while let Some((cmd, reply_tx)) = rx.recv().await {
                log.lock().unwrap().push(cmd);
                let _ = reply_tx.send(reply.clone()).await;
            }
        });
        let auth = if auth {
            AuthConfig {
                username: Some("u".into()),
                password: Some("p".into()),
            }
        } else {
            AuthConfig {
                username: None,
                password: None,
            }
        };
        (
            build_router_with_commands(test_state(), Some(tx), auth),
            seen,
        )
    }

    async fn call(
        app: axum::Router,
        method: &str,
        body: Option<&str>,
        authorization: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut req = Request::builder().method(method).uri("/recovery");
        if let Some(a) = authorization {
            req = req.header("authorization", a);
        }
        let req = match body {
            Some(b) => req
                .header("content-type", "application/json")
                .body(Body::from(b.to_string()))
                .unwrap(),
            None => req.body(Body::empty()).unwrap(),
        };
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    fn grant_body() -> String {
        format!(r#"{{"lost":["node1"],"digest":"{DIGEST}"}}"#)
    }

    #[tokio::test]
    async fn every_method_requires_auth_when_configured() {
        let (app, seen) = app_with(
            true,
            CommandResponse::accepted("ok").with_data(assessment(will_heal(), None)),
        );
        let body = grant_body();
        for (method, b) in [
            ("GET", None),
            ("POST", Some(body.as_str())),
            ("DELETE", None),
        ] {
            let (status, _) = call(app.clone(), method, b, None).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method}");
            // base64("u:wrong")
            let (status, _) = call(app.clone(), method, b, Some("Basic dTp3cm9uZw==")).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method}");
        }
        assert!(
            seen.lock().unwrap().is_empty(),
            "nothing reached the HA loop"
        );
        // base64("u:p")
        for (method, b) in [
            ("GET", None),
            ("POST", Some(body.as_str())),
            ("DELETE", None),
        ] {
            let (status, _) = call(app.clone(), method, b, Some("Basic dTpw")).await;
            assert_eq!(status, StatusCode::OK, "{method}");
        }
        assert_eq!(seen.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn get_only_asks_for_the_explain_and_returns_the_assessment() {
        let (app, seen) = app_with(
            false,
            CommandResponse::accepted("will heal by itself")
                .with_data(assessment(will_heal(), None)),
        );
        let (status, body) = call(app, "GET", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["outcome"], "will_heal");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(matches!(seen[0], ManagementCommand::RecoveryExplain));
    }

    #[tokio::test]
    async fn post_passes_lower_cased_names_and_the_digest() {
        let (app, seen) = app_with(false, CommandResponse::accepted("authorized"));
        let body = format!(
            r#"{{"lost":["Node1","node5"],"digest":"{}"}}"#,
            DIGEST.to_uppercase()
        );
        let (status, _) = call(app, "POST", Some(&body), None).await;
        assert_eq!(status, StatusCode::OK);
        match &seen.lock().unwrap()[0] {
            ManagementCommand::RecoveryGrant { lost, digest } => {
                assert_eq!(lost, &["node1", "node5"]);
                assert_eq!(digest, DIGEST);
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn post_validation_table() {
        let (app, seen) = app_with(false, CommandResponse::accepted("ok"));
        let short = &DIGEST[..63];
        let bad_hex = format!("{}g", &DIGEST[..63]);
        let cases = [
            r#"{"lost":[],"digest":"DIG"}"#.replace("DIG", DIGEST),
            r#"{"lost":["node1","NODE1"],"digest":"DIG"}"#.replace("DIG", DIGEST),
            r#"{"lost":[" "],"digest":"DIG"}"#.replace("DIG", DIGEST),
            r#"{"lost":["node1"],"digest":"DIG"}"#.replace("DIG", short),
            r#"{"lost":["node1"],"digest":"DIG"}"#.replace("DIG", &bad_hex),
            r#"{"lost":["node1"],"digest":"DIG","force":true}"#.replace("DIG", DIGEST),
            r#"{"lost":"node1","digest":"DIG"}"#.replace("DIG", DIGEST),
            r#"{"lost":["node1"]}"#.to_string(),
            "not json".to_string(),
        ];
        for body in &cases {
            let (status, json) = call(app.clone(), "POST", Some(body), None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {json}");
            assert_eq!(json["code"], "invalid_request", "{body}");
        }
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejection_is_409_and_error_is_500() {
        let (app, _) = app_with(false, CommandResponse::rejected("digest differs"));
        let (status, json) = call(app, "POST", Some(&grant_body()), None).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(json["message"], "digest differs");
        assert_error_object(&json, "command_rejected");
        let (app, _) = app_with(false, CommandResponse::error("raft timeout"));
        let (status, _) = call(app, "DELETE", None, None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn cluster_shows_the_grant() {
        let (state, dcs) = config_state("{}");
        let get = |state: AppState| async move {
            let resp = build_router(state)
                .oneshot(
                    Request::builder()
                        .uri("/cluster")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let body = axum::body::to_bytes(resp.into_body(), 16384).await.unwrap();
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()
        };
        assert!(get(state.clone()).await["recovery"].is_null());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        *dcs.recovery.lock().unwrap() = Some(pg_ha_core::cluster::Recovery {
            candidate: "node2".into(),
            lost: vec!["node1".into()],
            snapshot: pg_ha_core::cluster::RecoverySnapshot {
                sync_leader: "node1".into(),
                voters: vec!["node2".into(), "node3".into()],
                quorum: 1,
                timeline: None,
                timeline_version: None,
            },
            timeline_loss: false,
            named_online: true,
            digest: DIGEST.into(),
            created_by: "node3".into(),
            pg_ha_version: pg_ha_core::VERSION.into(),
            expire_at_ms: Some(now + 10_500),
        });
        let json = get(state).await;
        assert_eq!(json["recovery"]["candidate"], "node2");
        assert_eq!(json["recovery"]["lost"], serde_json::json!(["node1"]));
        assert_eq!(json["recovery"]["named_online"], true);
        let left = json["recovery"]["expires_in_ms"].as_u64().unwrap();
        assert!((9_000..=10_500).contains(&left), "{left}");
    }

    /// The `status` of an accepted command and the `code` of an error are pinned.
    #[tokio::test]
    async fn status_values_are_pinned_lowercase() {
        for (reply, text, code) in [
            (
                CommandResponse::accepted("m").with_data(assessment(will_heal(), None)),
                "will_heal",
                StatusCode::OK,
            ),
            (
                CommandResponse::rejected("m"),
                "command_rejected",
                StatusCode::CONFLICT,
            ),
            (
                CommandResponse::error("m"),
                "command_failed",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ] {
            let (app, seen) = app_with(false, reply);
            let (status, body) = call(app, "GET", None, None).await;
            // Accepted is the assessment, errors carry the error object.
            assert!(body.get("status").is_none(), "{body}");
            assert_eq!(body.get("outcome").or(body.get("code")).unwrap(), text);
            assert_eq!(status, code, "{text}");
            assert_eq!(
                seen.lock().unwrap().len(),
                1,
                "the command reached the loop"
            );
        }
    }

    use pg_ha_core::quorum::recovery::{Assessment, GrantView, Outcome, Risk, VoterReport};

    const ASSESSMENT_KEYS: [&str; 9] = [
        "outcome",
        "candidate",
        "lost",
        "risk",
        "digest",
        "reason",
        "voters",
        "quorum",
        "grant",
    ];

    fn will_heal() -> Outcome {
        Outcome::WillHeal {
            candidate: "node2".into(),
            reason: "node2 can win the vote".into(),
        }
    }

    fn needs_acceptance() -> Outcome {
        Outcome::NeedsAcceptance {
            candidate: "node2".into(),
            lost: vec!["node1".into()],
            risk: Risk {
                possible: true,
                pre_timeline_safe: true,
                timeline_loss: false,
                named_online: false,
            },
            digest: DIGEST.into(),
        }
    }

    /// An assessment as the HA loop sends it (`CommandResponse::data`).
    fn assessment(outcome: Outcome, grant: Option<GrantView>) -> serde_json::Value {
        serde_json::to_value(Assessment {
            outcome,
            voters: vec![
                VoterReport {
                    name: "node1".into(),
                    timeline: None,
                    lsn: None,
                    status: "unreachable".into(),
                },
                VoterReport {
                    name: "node2".into(),
                    timeline: Some(3),
                    lsn: Some(0x3000060),
                    status: "candidate".into(),
                },
            ],
            quorum: Some(2),
            grant,
        })
        .unwrap()
    }

    fn sorted_keys(v: &serde_json::Value) -> Vec<String> {
        let mut k: Vec<String> = v
            .as_object()
            .unwrap_or_else(|| panic!("not an object: {v}"))
            .keys()
            .cloned()
            .collect();
        k.sort();
        k
    }

    fn assert_assessment_shape(body: &serde_json::Value) {
        let mut expected: Vec<String> = ASSESSMENT_KEYS.iter().map(|k| k.to_string()).collect();
        expected.sort();
        assert_eq!(sorted_keys(body), expected, "{body}");
        assert!(body["outcome"].is_string(), "{body}");
        assert!(body["voters"].is_array(), "{body}");
        for v in body["voters"].as_array().unwrap() {
            assert_eq!(sorted_keys(v), ["lsn", "name", "status", "timeline"], "{v}");
            assert!(v["lsn"].is_null() || v["lsn"].is_string(), "{v}");
            assert!(v["timeline"].is_null() || v["timeline"].is_u64(), "{v}");
        }
        assert!(
            body["quorum"].is_null() || body["quorum"].is_u64(),
            "{body}"
        );
    }

    /// `GET /recovery` is the assessment itself; every key is present for
    /// every outcome, `null` where the outcome does not have it.
    #[tokio::test]
    async fn get_has_every_key_for_every_outcome() {
        let grant = GrantView {
            candidate: "node2".into(),
            lost: vec!["node1".into()],
            expires_in_ms: Some(12_345),
            current: true,
        };
        let cases = [
            (
                Outcome::NothingToDo {
                    reason: "a leader holds the lock".into(),
                },
                "nothing_to_do",
            ),
            (
                Outcome::Blocked {
                    reason: "no /sync".into(),
                },
                "blocked",
            ),
            (will_heal(), "will_heal"),
            (needs_acceptance(), "needs_acceptance"),
        ];
        for (outcome, name) in cases {
            for g in [None, Some(grant.clone())] {
                let (app, _) = app_with(
                    false,
                    CommandResponse::accepted("m")
                        .with_data(assessment(outcome.clone(), g.clone())),
                );
                let (status, body) = call(app, "GET", None, None).await;
                assert_eq!(status, StatusCode::OK, "{name}");
                assert_assessment_shape(&body);
                assert_eq!(body["outcome"], name);
                assert_eq!(body["voters"][0]["lsn"], serde_json::Value::Null);
                assert_eq!(body["voters"][1]["lsn"], "0/3000060");
                assert_eq!(body["quorum"], 2);
                match name {
                    "nothing_to_do" | "blocked" => {
                        for k in ["candidate", "lost", "risk", "digest"] {
                            assert!(body[k].is_null(), "{name} {k}: {body}");
                        }
                        assert!(body["reason"].is_string(), "{body}");
                    }
                    "will_heal" => {
                        assert_eq!(body["candidate"], "node2");
                        for k in ["lost", "risk", "digest"] {
                            assert!(body[k].is_null(), "{name} {k}: {body}");
                        }
                        assert!(body["reason"].is_string(), "{body}");
                    }
                    _ => {
                        assert_eq!(body["candidate"], "node2");
                        assert_eq!(body["lost"], serde_json::json!(["node1"]));
                        assert_eq!(body["digest"], DIGEST);
                        assert!(body["reason"].is_null(), "{body}");
                        assert_eq!(
                            sorted_keys(&body["risk"]),
                            [
                                "named_online",
                                "possible",
                                "pre_timeline_safe",
                                "timeline_loss"
                            ]
                        );
                        assert!(body["risk"]["possible"].is_boolean());
                    }
                }
                if g.is_some() {
                    assert_eq!(
                        sorted_keys(&body["grant"]),
                        ["candidate", "current", "expires_in_ms", "lost"]
                    );
                    assert_eq!(body["grant"]["expires_in_ms"], 12_345);
                    assert_eq!(body["grant"]["current"], true);
                } else {
                    assert!(body["grant"].is_null(), "{body}");
                }
            }
        }
    }

    /// `POST /recovery` 200 is `{"message", "candidate"}`; `DELETE` 200 is
    /// `{"message"}`.
    #[tokio::test]
    async fn post_and_delete_success_bodies_are_fixed() {
        let (app, _) = app_with(
            false,
            CommandResponse::accepted("quorum recovery authorized")
                .with_data(assessment(needs_acceptance(), None)),
        );
        let (status, body) = call(app, "POST", Some(&grant_body()), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            serde_json::json!({"message": "quorum recovery authorized", "candidate": "node2"})
        );
        let (app, _) = app_with(
            false,
            CommandResponse::accepted("quorum recovery grant deleted"),
        );
        let (status, body) = call(app, "DELETE", None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body,
            serde_json::json!({"message": "quorum recovery grant deleted"})
        );
    }

    /// A refused `POST /recovery` carries the fixed-shape assessment in
    /// `details`.
    #[tokio::test]
    async fn refused_post_has_the_assessment_in_details() {
        let (app, _) = app_with(
            false,
            CommandResponse::rejected("digest differs")
                .with_data(assessment(needs_acceptance(), None)),
        );
        let (status, body) = call(app, "POST", Some(&grant_body()), None).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_error_object(&body, "command_rejected");
        assert_assessment_shape(&body["details"]);
        assert_eq!(body["details"]["voters"][1]["lsn"], "0/3000060");
    }
}

async fn json_of(state: &AppState, uri: &str) -> (StatusCode, serde_json::Value) {
    let (status, body) = body_text(state.clone(), uri).await;
    let json = serde_json::from_str(&body).unwrap_or_else(|e| panic!("{uri}: {e}: {body}"));
    (status, json)
}

/// `/node` pins the exact JSON values for every role and state.
#[tokio::test]
async fn test_node_pins_lowercase_role_and_state_values() {
    let roles = [
        (MemberRole::Primary, "primary"),
        (MemberRole::Replica, "replica"),
        (MemberRole::StandbyLeader, "standby_leader"),
        (MemberRole::Uninitialized, "uninitialized"),
    ];
    let states = [
        (MemberState::Running, "running"),
        (MemberState::Stopped, "stopped"),
        (MemberState::Starting, "starting"),
        (MemberState::Crashed, "crashed"),
        (MemberState::Unknown, "unknown"),
    ];
    // The tables must cover every variant, or a new one would go unpinned.
    assert_eq!(roles.len(), MemberRole::ALL.len());
    assert_eq!(states.len(), MemberState::ALL.len());
    for (role, role_text) in roles {
        for (st, state_text) in &states {
            let state = test_state();
            let (r, s) = (role.clone(), st.clone());
            state
                .update(move |n| {
                    n.role = r;
                    n.state = s;
                })
                .await;
            let (status, json) = json_of(&state, "/node").await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(json["role"], role_text);
            assert_eq!(json["state"], *state_text);
        }
    }
}

/// Every endpoint that returns `role`/`state` uses the lowercase value,
/// in the 503 bodies as well. No emitted role/state value has an uppercase letter.
#[tokio::test]
async fn test_no_emitted_role_or_state_value_has_an_uppercase_letter() {
    let endpoints = [
        "/node",
        "/health",
        "/primary",
        "/replica",
        "/standby-leader",
        "/sync",
        "/async",
    ];
    for (role, state_v) in [
        (MemberRole::StandbyLeader, MemberState::Stopped),
        (MemberRole::Uninitialized, MemberState::Starting),
        (MemberRole::Replica, MemberState::Crashed),
        (MemberRole::Primary, MemberState::Unknown),
    ] {
        let state = test_state();
        let (r, s) = (role.clone(), state_v.clone());
        state
            .update(move |n| {
                n.role = r;
                n.state = s;
                n.pg_running = false;
                n.is_leader = false;
            })
            .await;
        let mut seen = 0;
        for uri in endpoints {
            let (status, json) = json_of(&state, uri).await;
            for key in ["role", "state"] {
                if let Some(v) = json.get(key) {
                    let v = v.as_str().expect("role/state are strings");
                    seen += 1;
                    assert!(
                        !v.chars().any(|c| c.is_uppercase()),
                        "{uri} {status} {key}={v}"
                    );
                    let expected = if key == "role" {
                        role.as_str()
                    } else {
                        state_v.as_str()
                    };
                    assert_eq!(v, expected, "{uri} {status} {key}");
                }
            }
        }
        // Precondition: the endpoints really returned values (not a vacuous pass).
        assert!(seen >= 8, "only {seen} role/state values were checked");
    }
    // Metrics labels use the same strings, `standby_leader` included.
    let state = test_state();
    state
        .update(|n| {
            n.role = MemberRole::StandbyLeader;
            n.state = MemberState::Running;
        })
        .await;
    let (status, body) = body_text(state, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains("pg_ha_node_role{role=\"standby_leader\"} 1"),
        "{body}"
    );
    assert!(
        body.contains("pg_ha_pg_state{state=\"running\"} 1"),
        "{body}"
    );
}

fn dcs_member(name: &str, role: &str) -> pg_ha_core::cluster::Member {
    serde_json::from_value(serde_json::json!({
        "name": name, "conn_url": "postgres://x", "api_url": "http://x",
        "state": "running", "role": role,
    }))
    .unwrap()
}
/// Collect the string values held by the given enum-valued keys, anywhere in `v`.
fn collect_enum_values(v: &serde_json::Value, keys: &[&str], out: &mut Vec<(String, String)>) {
    match v {
        serde_json::Value::Object(m) => {
            for (k, x) in m {
                if let (true, Some(t)) = (keys.contains(&k.as_str()), x.as_str()) {
                    out.push((k.clone(), t.to_string()));
                }
                collect_enum_values(x, keys, out);
            }
        }
        serde_json::Value::Array(a) => a.iter().for_each(|x| collect_enum_values(x, keys, out)),
        _ => {}
    }
}
/// `/cluster` pins `members[].role` for every role and `sync.kind`.
#[tokio::test]
async fn test_cluster_pins_member_roles_and_sync_kind() {
    use pg_ha_core::cluster::SyncKind;
    let (state, dcs) = config_state("{}");
    let roles = [
        ("n1", "primary"),
        ("n2", "replica"),
        ("n3", "standby_leader"),
        ("n4", "uninitialized"),
    ];
    assert_eq!(roles.len(), MemberRole::ALL.len());
    *dcs.members.lock().unwrap() = roles.iter().map(|(n, r)| dcs_member(n, r)).collect();
    for (kind, text) in [
        (SyncKind::Priority, "priority"),
        (SyncKind::Quorum, "quorum"),
    ] {
        *dcs.sync.lock().unwrap() = Some(sync_value(Some("n2"), 1, kind));
        let (status, json) = json_of(&state, "/cluster").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["sync"]["kind"], text);
        let members = json["members"].as_array().unwrap();
        assert_eq!(members.len(), roles.len());
        for (m, (name, role)) in members.iter().zip(roles) {
            assert_eq!(m["name"], name);
            assert_eq!(m["role"], role);
        }
    }
}
/// `/history` pins every `event_type`.
#[tokio::test]
async fn test_history_pins_every_event_type() {
    use pg_ha_core::history::{HistoryEntry, HistoryEventType as E};
    let (state, dcs) = config_state("{}");
    let all = [
        (E::Failover, "failover"),
        (E::Switchover, "switchover"),
        (E::Promote, "promote"),
        (E::QuorumRecovery, "quorum_recovery"),
    ];
    *dcs.history.lock().unwrap() = all
        .iter()
        .map(|(e, _)| HistoryEntry {
            timestamp: 1,
            event_type: e.clone(),
            old_leader: None,
            new_leader: Some("node2".into()),
            reason: "r".into(),
            timeline: None,
            lsn: None,
        })
        .collect();
    let (status, json) = json_of(&state, "/history").await;
    assert_eq!(status, StatusCode::OK);
    let entries = json.as_array().unwrap();
    assert_eq!(entries.len(), all.len());
    for (e, (_, text)) in entries.iter().zip(all) {
        assert_eq!(e["event_type"], text);
    }
}
/// `/config` returns `synchronous_mode` as `async`, `sync` or `quorum`.
#[tokio::test]
async fn test_config_pins_synchronous_mode_values() {
    for mode in ["async", "sync", "quorum"] {
        let (state, _dcs) = config_state(&format!(r#"{{"synchronous_mode":"{mode}"}}"#));
        let (status, json) = json_of(&state, "/config").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["synchronous_mode"], mode);
    }
}
/// `/sync` and `/async` report the node role and a reason code.
#[tokio::test]
async fn test_sync_and_async_bodies_are_pinned() {
    use pg_ha_core::cluster::SyncKind;
    let (state, dcs) = config_state("{}");
    set_replica(&state).await;
    // node1 is listed in /sync: /sync 200, /async 503.
    *dcs.sync.lock().unwrap() = Some(sync_value(Some("node1"), 1, SyncKind::Priority));
    let (s, j) = json_of(&state, "/sync").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["role"], "replica");
    assert!(j["reason"].is_null());
    let (s, j) = json_of(&state, "/async").await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(j["role"], "replica");
    assert_eq!(j["reason"], "is_sync_standby");
    // node1 is not listed: /async 200, /sync 503.
    *dcs.sync.lock().unwrap() = Some(sync_value(Some("node2"), 1, SyncKind::Priority));
    let (s, j) = json_of(&state, "/async").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(j["role"], "replica");
    assert!(j["reason"].is_null());
    let (s, j) = json_of(&state, "/sync").await;
    assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(j["role"], "replica");
    assert_eq!(j["reason"], "not_sync_standby");
}
/// One scan over every enum-valued key of every endpoint. The node is set
/// up so the 200 and the 503 bodies of all endpoints are reached.
#[tokio::test]
async fn test_no_enum_value_of_any_endpoint_has_an_uppercase_letter() {
    use pg_ha_core::cluster::SyncKind;
    use pg_ha_core::history::{HistoryEntry, HistoryEventType as E};
    let keys = ["role", "state", "kind", "event_type", "synchronous_mode"];
    let endpoints = [
        "/node",
        "/health",
        "/primary",
        "/replica",
        "/standby-leader",
        "/sync",
        "/async",
        "/cluster",
        "/history",
        "/config",
    ];
    // (role, state, node1 listed in /sync) per round.
    let rounds = [
        (MemberRole::Primary, MemberState::Running, false),
        (MemberRole::Replica, MemberState::Running, true),
        (MemberRole::Replica, MemberState::Running, false),
        (MemberRole::StandbyLeader, MemberState::Stopped, false),
        (MemberRole::Uninitialized, MemberState::Starting, false),
        (MemberRole::Replica, MemberState::Crashed, false),
        (MemberRole::Primary, MemberState::Unknown, false),
    ];
    let mut reached: std::collections::BTreeMap<String, usize> = Default::default();
    let mut statuses = std::collections::BTreeSet::new();
    for (role, st, listed) in rounds {
        let (state, dcs) = config_state(r#"{"synchronous_mode":"quorum"}"#);
        let (r, s) = (role.clone(), st.clone());
        state
            .update(move |n| {
                n.pg_running = s == MemberState::Running;
                n.is_leader = r == MemberRole::Primary && s == MemberState::Running;
                n.pg_in_recovery = Some(r != MemberRole::Primary);
                n.role = r;
                n.state = s;
                n.timeline = Some(1);
                n.wal_position = Some(1);
                n.replication_lag = Some(1);
                n.last_loop_at = Some(std::time::Instant::now());
            })
            .await;
        *dcs.members.lock().unwrap() = ["primary", "replica", "standby_leader", "uninitialized"]
            .iter()
            .enumerate()
            .map(|(i, r)| dcs_member(&format!("m{i}"), r))
            .collect();
        let voter = if listed { "node1" } else { "node2" };
        *dcs.sync.lock().unwrap() = Some(sync_value(Some(voter), 1, SyncKind::Quorum));
        *dcs.history.lock().unwrap() = [E::Failover, E::Switchover, E::Promote, E::QuorumRecovery]
            .into_iter()
            .map(|e| HistoryEntry {
                timestamp: 1,
                event_type: e,
                old_leader: None,
                new_leader: None,
                reason: "r".into(),
                timeline: None,
                lsn: None,
            })
            .collect();
        for uri in endpoints {
            let (status, json) = json_of(&state, uri).await;
            statuses.insert((uri, status));
            let mut seen = Vec::new();
            collect_enum_values(&json, &keys, &mut seen);
            for (k, v) in seen {
                assert!(
                    !v.chars().any(|c| c.is_uppercase()),
                    "{uri} {status} {k}={v} (role {role:?}, state {st:?})"
                );
                *reached.entry(k).or_default() += 1;
            }
        }
    }
    // Preconditions: every enum key was reached, and /sync and /async returned
    // both their 200 and their 503 body, so the scan is not vacuous.
    for k in keys {
        assert!(
            reached.get(k).copied().unwrap_or(0) > 0,
            "{k} never reached: {reached:?}"
        );
    }
    for uri in ["/sync", "/async"] {
        for code in [StatusCode::OK, StatusCode::SERVICE_UNAVAILABLE] {
            assert!(
                statuses.contains(&(uri, code)),
                "{uri} never {code}: {statuses:?}"
            );
        }
    }
}

/// Every REST error is exactly `{"code", "message", "details"}`: all three
/// keys, `code` a snake_case string equal to `code`, `message` a non-empty
/// string, `details` an object or null.
fn assert_error_object(body: &serde_json::Value, code: &str) {
    let obj = body
        .as_object()
        .unwrap_or_else(|| panic!("not an object: {body}"));
    let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, ["code", "details", "message"], "{body}");
    assert_eq!(obj["code"], code, "{body}");
    assert!(
        code.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
        "{code}"
    );
    assert!(
        obj["message"].as_str().is_some_and(|m| !m.is_empty()),
        "{body}"
    );
    assert!(
        obj["details"].is_null() || obj["details"].is_object(),
        "{body}"
    );
}
mod error_object {
    use super::*;
    use pg_ha_core::commands::CommandResponse;
    async fn send(
        app: axum::Router,
        method: &str,
        uri: &str,
        content_type: Option<&str>,
        body: &str,
        authorization: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, serde_json::Value) {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(ct) = content_type {
            req = req.header("content-type", ct);
        }
        if let Some(a) = authorization {
            req = req.header("authorization", a);
        }
        let resp = app
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let (status, headers) = (resp.status(), resp.headers().clone());
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let json = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| panic!("not JSON: {:?}", String::from_utf8_lossy(&bytes)));
        (status, headers, json)
    }
    const JSON: Option<&str> = Some("application/json");
    #[tokio::test]
    async fn unknown_route_is_404() {
        for method in ["GET", "POST"] {
            let (status, _, body) =
                send(build_router(test_state()), method, "/nope", None, "", None).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_error_object(&body, "not_found");
        }
    }
    #[tokio::test]
    async fn wrong_method_is_405() {
        for (method, uri) in [
            ("GET", "/switchover"),
            ("POST", "/primary"),
            ("PUT", "/wal"),
        ] {
            let (status, _, body) =
                send(build_router(test_state()), method, uri, None, "", None).await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {uri}");
            assert_error_object(&body, "method_not_allowed");
        }
    }
    #[tokio::test]
    async fn bad_json_body_is_the_error_object() {
        for (method, uri) in [
            ("POST", "/switchover"),
            ("POST", "/failover"),
            ("PUT", "/config"),
            ("PATCH", "/config"),
            ("POST", "/recovery"),
        ] {
            let app = build_router(test_state());
            let (status, _, body) = send(app.clone(), method, uri, JSON, "not json", None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {uri}");
            assert_error_object(&body, "invalid_request");
            // Missing Content-Type: axum answers 415.
            let (status, _, body) = send(app.clone(), method, uri, None, "{}", None).await;
            // /recovery has always answered 400 for every body problem.
            let expected = if uri == "/recovery" {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::UNSUPPORTED_MEDIA_TYPE
            };
            assert_eq!(status, expected, "{method} {uri}");
            assert_error_object(&body, "invalid_request");
        }
        // Valid JSON, wrong field type: 422.
        let (status, _, body) = send(
            build_router(test_state()),
            "POST",
            "/failover",
            JSON,
            r#"{"candidate": 5}"#,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_error_object(&body, "invalid_request");
    }
    #[tokio::test]
    async fn bad_replica_query_is_the_error_object() {
        let (status, _, body) = send(
            build_router(test_state()),
            "GET",
            "/replica?lag=abc",
            None,
            "",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_error_object(&body, "invalid_request");
    }
    fn auth_app() -> axum::Router {
        build_router_with_commands(
            test_state(),
            None,
            AuthConfig {
                username: Some("u".into()),
                password: Some("p".into()),
            },
        )
    }
    #[tokio::test]
    async fn unauthorized_keeps_the_challenge_header() {
        let (status, headers, body) = send(auth_app(), "POST", "/restart", None, "", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_error_object(&body, "unauthorized");
        assert_eq!(headers["www-authenticate"], "Basic realm=\"pg-ha\"");
    }
    #[tokio::test]
    async fn basic_auth_compares_user_and_password_exactly() {
        // base64: "u:p" "u:" "u:pp" "uu:p" ":p" "u:p:x"
        for (header, ok) in [
            ("Basic dTpw", true),
            ("Basic dTo=", false),
            ("Basic dTpwcA==", false),
            ("Basic dXU6cA==", false),
            ("Basic OnA=", false),
            ("Basic dTpwOng=", false),
        ] {
            let (status, _, _) = send(auth_app(), "POST", "/restart", None, "", Some(header)).await;
            // The command channel is absent, so an accepted login reaches 503.
            let expected = if ok {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::UNAUTHORIZED
            };
            assert_eq!(status, expected, "{header}");
        }
    }
    #[tokio::test]
    async fn bearer_scheme_is_not_accepted() {
        // base64("u:p") used to pass as a bearer token.
        let (status, _, body) = send(
            auth_app(),
            "POST",
            "/restart",
            None,
            "",
            Some("Bearer dTpw"),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_error_object(&body, "unauthorized");
    }
    #[tokio::test]
    async fn no_dcs_is_dcs_unavailable() {
        let app = build_router(test_state());
        for (method, body) in [("GET", ""), ("PUT", "{}"), ("PATCH", "{}")] {
            let (status, _, json) = send(app.clone(), method, "/config", JSON, body, None).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method}");
            assert_error_object(&json, "dcs_unavailable");
        }
    }
    #[tokio::test]
    async fn no_command_channel_is_ha_loop_unavailable() {
        let (status, _, body) = send(
            build_router(test_state()),
            "POST",
            "/restart",
            None,
            "",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "ha_loop_unavailable");
    }
    #[tokio::test]
    async fn closed_command_channel_is_ha_loop_unavailable() {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let app = build_router_with_commands(
            test_state(),
            Some(tx),
            AuthConfig {
                username: None,
                password: None,
            },
        );
        let (status, _, body) = send(app, "POST", "/restart", None, "", None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&body, "ha_loop_unavailable");
    }
    #[tokio::test]
    async fn config_errors_carry_their_codes() {
        let stored = r#"{"loop_wait":5,"ttl":15,"pause":false}"#;
        let (state, _) = config_state(stored);
        let app = build_router(state);
        let (status, _, body) = send(
            app.clone(),
            "PUT",
            "/config",
            JSON,
            r#"{"synchronous_mode":"on"}"#,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_error_object(&body, "invalid_config");
        let (status, _, body) = send(
            app.clone(),
            "PATCH",
            "/config",
            JSON,
            r#"{"synchronous_mode":"on"}"#,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_error_object(&body, "invalid_config");
        let (status, _, body) =
            send(app, "PATCH", "/config", JSON, r#"{"loop_wait":6}"#, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_error_object(&body, "lease_timing_rejected");
        let (state, _) = config_state(
            r#"{"synchronous_mode":true,"synchronous_node_count":2,"ttl":15,"loop_wait":5}"#,
        );
        let (status, _, body) = send(
            build_router(state),
            "PATCH",
            "/config",
            JSON,
            r#"{"pause":true}"#,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_error_object(&body, "stored_config_invalid");
    }
    #[tokio::test]
    async fn config_get_of_unparsable_document_is_stored_config_invalid() {
        let (state, _) = config_state("not json at all");
        let (status, _, body) = send(build_router(state), "GET", "/config", None, "", None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_error_object(&body, "stored_config_invalid");
    }
    #[tokio::test]
    async fn rejected_command_puts_structured_data_in_details() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(
            pg_ha_core::commands::ManagementCommand,
            tokio::sync::mpsc::Sender<CommandResponse>,
        )>(1);
        tokio::spawn(async move {
            while let Some((_, reply)) = rx.recv().await {
                let r = CommandResponse::rejected("no")
                    .with_data(serde_json::json!({"candidate": "node2"}));
                let _ = reply.send(r).await;
            }
        });
        let app = build_router_with_commands(
            test_state(),
            Some(tx),
            AuthConfig {
                username: None,
                password: None,
            },
        );
        let (status, _, body) = send(app, "GET", "/recovery", None, "", None).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_error_object(&body, "command_rejected");
        assert_eq!(body["details"], serde_json::json!({"candidate": "node2"}));
    }
    #[tokio::test]
    async fn failed_command_is_command_failed() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(
            pg_ha_core::commands::ManagementCommand,
            tokio::sync::mpsc::Sender<CommandResponse>,
        )>(1);
        tokio::spawn(async move {
            while let Some((_, reply)) = rx.recv().await {
                let _ = reply.send(CommandResponse::error("Stop failed")).await;
            }
        });
        let app = build_router_with_commands(
            test_state(),
            Some(tx),
            AuthConfig {
                username: None,
                password: None,
            },
        );
        let (status, _, body) = send(app, "POST", "/restart", None, "", None).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_error_object(&body, "command_failed");
        assert_eq!(body["message"], "Stop failed");
    }
    #[tokio::test]
    async fn accepted_command_is_a_message_object() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(
            pg_ha_core::commands::ManagementCommand,
            tokio::sync::mpsc::Sender<CommandResponse>,
        )>(1);
        tokio::spawn(async move {
            while let Some((_, reply)) = rx.recv().await {
                let _ = reply.send(CommandResponse::accepted("done")).await;
            }
        });
        let app = build_router_with_commands(
            test_state(),
            Some(tx),
            AuthConfig {
                username: None,
                password: None,
            },
        );
        let (status, _, body) = send(app, "POST", "/restart", None, "", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, serde_json::json!({"message": "done"}));
    }
    #[tokio::test]
    async fn health_503_is_not_an_error_object() {
        let (status, _, body) = send(
            build_router(test_state()),
            "GET",
            "/primary",
            None,
            "",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.get("code").is_none(), "{body}");
        assert!(body.get("role").is_some(), "{body}");
    }

    /// RFC 9110: 202 when the work finishes after the reply, 200 when it is
    /// done. Every success body is exactly `{"message": ...}`.
    #[tokio::test]
    async fn command_status_codes_follow_rfc_9110() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<(
            pg_ha_core::commands::ManagementCommand,
            tokio::sync::mpsc::Sender<CommandResponse>,
        )>(1);
        tokio::spawn(async move {
            while let Some((_, reply)) = rx.recv().await {
                let _ = reply.send(CommandResponse::accepted("done")).await;
            }
        });
        let app = build_router_with_commands(
            test_state(),
            Some(tx),
            AuthConfig {
                username: None,
                password: None,
            },
        );
        for (method, uri, body, expected) in [
            ("POST", "/switchover", "{}", StatusCode::ACCEPTED),
            ("POST", "/failover", "{}", StatusCode::ACCEPTED),
            ("POST", "/reinitialize", "", StatusCode::ACCEPTED),
            ("POST", "/restart", "", StatusCode::OK),
            ("DELETE", "/switchover", "", StatusCode::OK),
            ("DELETE", "/recovery", "", StatusCode::OK),
        ] {
            let ct = if body.is_empty() { None } else { JSON };
            let (status, _, json) = send(app.clone(), method, uri, ct, body, None).await;
            assert_eq!(status, expected, "{method} {uri}");
            assert_eq!(
                json,
                serde_json::json!({"message": "done"}),
                "{method} {uri}"
            );
        }
    }
}

// ───────────────────── fixed-shape response bodies ─────────────────────

const HEALTH_KEYS: [&str; 8] = [
    "name",
    "role",
    "state",
    "timeline",
    "wal_position",
    "replication_lag_bytes",
    "lag_limit_bytes",
    "reason",
];

/// The object has exactly these keys, no more and no fewer.
fn assert_keys(v: &serde_json::Value, keys: &[&str]) {
    let mut got: Vec<&str> = v
        .as_object()
        .unwrap_or_else(|| panic!("not an object: {v}"))
        .keys()
        .map(String::as_str)
        .collect();
    let mut want = keys.to_vec();
    got.sort_unstable();
    want.sort_unstable();
    assert_eq!(got, want, "{v}");
}

/// A health body: the 8 keys with their types, `reason` as expected.
fn assert_health(json: &serde_json::Value, reason: Option<&str>) {
    assert_keys(json, &HEALTH_KEYS);
    assert!(json["name"].is_string(), "{json}");
    assert!(json["role"].is_string(), "{json}");
    assert!(json["state"].is_string(), "{json}");
    assert!(
        json["timeline"].is_null() || json["timeline"].is_u64(),
        "{json}"
    );
    assert!(
        json["wal_position"].is_null() || json["wal_position"].is_string(),
        "{json}"
    );
    assert!(
        json["replication_lag_bytes"].is_null() || json["replication_lag_bytes"].is_u64(),
        "{json}"
    );
    assert!(
        json["lag_limit_bytes"].is_null() || json["lag_limit_bytes"].is_u64(),
        "{json}"
    );
    match reason {
        Some(r) => assert_eq!(json["reason"], r, "{json}"),
        None => assert!(json["reason"].is_null(), "{json}"),
    }
}

async fn assert_health_route(
    state: &AppState,
    uri: &str,
    status: StatusCode,
    reason: Option<&str>,
) -> serde_json::Value {
    let (got, json) = json_of(state, uri).await;
    assert_eq!(got, status, "{uri}: {json}");
    assert_health(&json, reason);
    json
}

#[tokio::test]
async fn health_primary_routes_have_the_fixed_body() {
    for uri in ["/primary", "/", "/read-write"] {
        let state = test_state();
        set_primary(&state).await;
        let json = assert_health_route(&state, uri, StatusCode::OK, None).await;
        assert_eq!(json["name"], "node1");
        assert_eq!(json["role"], "primary");
        assert_eq!(json["state"], "running");
        assert_eq!(json["timeline"], 1);
        assert_eq!(json["wal_position"], "0/3039");
        assert!(json["replication_lag_bytes"].is_null());
        assert!(json["lag_limit_bytes"].is_null());

        // Not running wins over everything else.
        state
            .update(|s| {
                s.pg_running = false;
                s.state = MemberState::Stopped;
            })
            .await;
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("pg_not_running"),
        )
        .await;

        // A leader that is draining.
        state
            .update(|s| {
                s.state = MemberState::Running;
                s.shutting_down = true;
            })
            .await;
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("shutting_down"),
        )
        .await;

        // Draining but not a primary with the lock: plain not_primary.
        state.update(|s| s.is_leader = false).await;
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("not_primary"),
        )
        .await;

        // A replica, and an unknown recovery observation.
        let state = test_state();
        set_replica(&state).await;
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("not_primary"),
        )
        .await;
        let state = test_state();
        set_primary(&state).await;
        state.update(|s| s.pg_in_recovery = None).await;
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("not_primary"),
        )
        .await;
    }
}

#[tokio::test]
async fn health_replica_has_the_fixed_body_and_every_reason() {
    let state = test_state();
    set_replica(&state).await;
    let json = assert_health_route(&state, "/replica", StatusCode::OK, None).await;
    assert_eq!(json["role"], "replica");
    assert_eq!(json["wal_position"], "0/300C");
    assert_eq!(json["replication_lag_bytes"], 45);
    assert!(json["lag_limit_bytes"].is_null());

    let json = assert_health_route(&state, "/replica?lag=100", StatusCode::OK, None).await;
    assert_eq!(json["lag_limit_bytes"], 100);
    let json = assert_health_route(
        &state,
        "/replica?lag=10",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("lag_exceeds_threshold"),
    )
    .await;
    assert_eq!(json["lag_limit_bytes"], 10);
    assert_eq!(json["replication_lag_bytes"], 45);

    // Unknown lag: still 200, null lag.
    state.update(|s| s.replication_lag = None).await;
    let json = assert_health_route(&state, "/replica?lag=10", StatusCode::OK, None).await;
    assert!(json["replication_lag_bytes"].is_null());
    state.update(|s| s.replication_lag = Some(45)).await;

    // noloadbalance
    state
        .update(|s| {
            s.tags
                .insert("noloadbalance".into(), serde_json::json!(true));
        })
        .await;
    assert_health_route(
        &state,
        "/replica",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("noloadbalance"),
    )
    .await;
    state.update(|s| s.tags.clear()).await;

    // Reasons in order: leaderless_stuck < rewind_check_pending.
    state
        .update(|s| {
            s.rewind_check = true;
            s.leaderless_stuck = true;
        })
        .await;
    assert_health_route(
        &state,
        "/replica",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("rewind_check_pending"),
    )
    .await;
    state.update(|s| s.rewind_check = false).await;
    assert_health_route(
        &state,
        "/replica",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("leaderless_stuck"),
    )
    .await;
    state.update(|s| s.leaderless_stuck = false).await;

    // Not a replica: wrong role, or not observed in recovery.
    state.update(|s| s.pg_in_recovery = Some(false)).await;
    assert_health_route(
        &state,
        "/replica",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("not_replica"),
    )
    .await;
    state
        .update(|s| {
            s.pg_in_recovery = Some(true);
            s.role = MemberRole::Primary;
        })
        .await;
    assert_health_route(
        &state,
        "/replica",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("not_replica"),
    )
    .await;

    // Not running wins.
    state
        .update(|s| {
            s.pg_running = false;
            s.state = MemberState::Crashed;
        })
        .await;
    assert_health_route(
        &state,
        "/replica",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("pg_not_running"),
    )
    .await;
}

#[tokio::test]
async fn health_and_liveness_have_the_fixed_body() {
    let state = test_state();
    set_replica(&state).await;
    let json = assert_health_route(&state, "/health", StatusCode::OK, None).await;
    assert_eq!(json["role"], "replica");
    assert_eq!(json["state"], "running");
    assert_health_route(&state, "/liveness", StatusCode::OK, None).await;

    state
        .update(|s| {
            s.pg_running = false;
            s.state = MemberState::Stopped;
            s.timeline = None;
            s.wal_position = None;
            s.last_loop_at = None;
        })
        .await;
    let json = assert_health_route(
        &state,
        "/health",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("pg_not_running"),
    )
    .await;
    assert_eq!(json["state"], "stopped");
    assert!(json["timeline"].is_null());
    assert!(json["wal_position"].is_null());
    assert_health_route(
        &state,
        "/liveness",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("ha_loop_stalled"),
    )
    .await;
}

#[tokio::test]
async fn health_standby_leader_has_the_fixed_body() {
    let state = test_state();
    state
        .update(|s| {
            s.role = MemberRole::StandbyLeader;
            s.state = MemberState::Running;
            s.last_loop_at = Some(std::time::Instant::now());
        })
        .await;
    let json = assert_health_route(&state, "/standby-leader", StatusCode::OK, None).await;
    assert_eq!(json["role"], "standby_leader");
    set_replica(&state).await;
    assert_health_route(
        &state,
        "/standby-leader",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("not_standby_leader"),
    )
    .await;
}

#[tokio::test]
async fn health_sync_and_async_have_the_fixed_body_and_every_reason() {
    use pg_ha_core::cluster::SyncKind;
    let (state, dcs) = config_state("{}");
    set_replica(&state).await;
    for (sync_uri, async_uri) in [("/sync", "/async"), ("/synchronous", "/asynchronous")] {
        *dcs.sync.lock().unwrap() = Some(sync_value(Some("node1"), 1, SyncKind::Priority));
        assert_health_route(&state, sync_uri, StatusCode::OK, None).await;
        assert_health_route(
            &state,
            async_uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("is_sync_standby"),
        )
        .await;
        *dcs.sync.lock().unwrap() = Some(sync_value(Some("node2"), 1, SyncKind::Priority));
        assert_health_route(&state, async_uri, StatusCode::OK, None).await;
        assert_health_route(
            &state,
            sync_uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("not_sync_standby"),
        )
        .await;
    }

    // The replica blocks apply to both, and noloadbalance / lag do not.
    *dcs.sync.lock().unwrap() = Some(sync_value(Some("node1"), 1, SyncKind::Priority));
    state
        .update(|s| {
            s.tags
                .insert("noloadbalance".into(), serde_json::json!(true));
        })
        .await;
    assert_health_route(&state, "/sync", StatusCode::OK, None).await;
    state.update(|s| s.tags.clear()).await;
    state.update(|s| s.rewind_check = true).await;
    for uri in ["/sync", "/async"] {
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("rewind_check_pending"),
        )
        .await;
    }
    state
        .update(|s| {
            s.rewind_check = false;
            s.leaderless_stuck = true;
        })
        .await;
    for uri in ["/sync", "/async"] {
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("leaderless_stuck"),
        )
        .await;
    }
    state
        .update(|s| {
            s.leaderless_stuck = false;
            s.role = MemberRole::Primary;
        })
        .await;
    for uri in ["/sync", "/async"] {
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("not_replica"),
        )
        .await;
    }
    state
        .update(|s| {
            s.role = MemberRole::Replica;
            s.pg_running = false;
            s.state = MemberState::Stopped;
        })
        .await;
    for uri in ["/sync", "/async"] {
        assert_health_route(
            &state,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("pg_not_running"),
        )
        .await;
    }
}

/// Without a DCS handle `/sync` is 503 and `/async` stays 200 (fail-closed
/// sync check).
#[tokio::test]
async fn health_sync_without_dcs_is_not_sync_standby() {
    let state = test_state();
    set_replica(&state).await;
    assert_health_route(
        &state,
        "/sync",
        StatusCode::SERVICE_UNAVAILABLE,
        Some("not_sync_standby"),
    )
    .await;
    assert_health_route(&state, "/async", StatusCode::OK, None).await;
}

#[tokio::test]
async fn node_has_the_fixed_body_and_patroni_is_gone() {
    let state = test_state();
    set_replica(&state).await;
    let (status, json) = json_of(&state, "/node").await;
    assert_eq!(status, StatusCode::OK);
    assert_keys(
        &json,
        &[
            "name",
            "scope",
            "node_id",
            "cluster_id",
            "raft_role",
            "raft_removed",
            "replay_stuck",
            "parameter_overrides",
            "overrides_replayed",
            "insufficient_parameters",
            "next_step",
            "role",
            "state",
            "timeline",
            "wal_position",
            "replication_lag_bytes",
            "paused",
            "pending_restart",
            "pg_in_recovery",
            "tags",
        ],
    );
    assert_eq!(json["name"], "node1");
    assert_eq!(json["scope"], "test-cluster");
    assert_eq!(json["role"], "replica");
    assert_eq!(json["state"], "running");
    assert_eq!(json["timeline"], 1);
    assert_eq!(json["wal_position"], "0/300C");
    assert_eq!(json["replication_lag_bytes"], 45);
    assert_eq!(json["paused"], false);
    assert_eq!(json["pending_restart"], false);
    assert_eq!(json["pg_in_recovery"], true);
    assert!(json["tags"].is_object());

    // Unknowns stay present as null.
    let state = test_state();
    let (_, json) = json_of(&state, "/node").await;
    assert!(json["timeline"].is_null());
    assert!(json["wal_position"].is_null());
    assert!(json["replication_lag_bytes"].is_null());
    assert!(json["pg_in_recovery"].is_null());

    let (status, json) = json_of(&state, "/patroni").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_error_object(&json, "not_found");
}

const CLUSTER_KEYS: [&str; 8] = [
    "scope",
    "cluster_id",
    "members",
    "sync",
    "election",
    "recovery",
    "restart_plan",
    "membership",
];
const MEMBER_KEYS: [&str; 6] = [
    "name",
    "node_id",
    "role",
    "upstream",
    "replicatefrom",
    "raft_role",
];

#[tokio::test]
async fn cluster_has_the_same_keys_on_every_branch() {
    // No DCS handle.
    let state = test_state();
    let (status, json) = json_of(&state, "/cluster").await;
    assert_eq!(status, StatusCode::OK);
    assert_keys(&json, &CLUSTER_KEYS);
    assert_eq!(json["members"], serde_json::json!([]));
    assert!(json["sync"].is_null());
    assert!(json["recovery"].is_null());
    assert_keys(&json["election"], &["stalled", "leaderless_stuck", "hint"]);

    // DCS read failure: an error object, not an empty cluster.
    let (state, dcs) = config_state("{}");
    dcs.fail_get_cluster
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (status, json) = json_of(&state, "/cluster").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_keys(&json, &["code", "message", "details"]);
    assert_eq!(json["code"], "dcs_unavailable");
    assert!(json["message"].as_str().unwrap().contains("read failed"));

    // DCS ok, no grant.
    dcs.fail_get_cluster
        .store(false, std::sync::atomic::Ordering::SeqCst);
    *dcs.members.lock().unwrap() = vec![dcs_member("n1", "primary"), dcs_member("n2", "replica")];
    let (status, json) = json_of(&state, "/cluster").await;
    assert_eq!(status, StatusCode::OK);
    assert_keys(&json, &CLUSTER_KEYS);
    assert_keys(&json["election"], &["stalled", "leaderless_stuck", "hint"]);
    assert!(json["recovery"].is_null());
    for m in json["members"].as_array().unwrap() {
        assert_keys(m, &MEMBER_KEYS);
        assert!(m["node_id"].is_null());
        assert!(m["replicatefrom"].is_null());
    }
    assert!(json["members"][0]["upstream"].is_null());
}

/// `GET /cluster` must not hold the AppState read lock while it waits for the
/// DCS: a writer (the HA loop's `update`) has to get the lock meanwhile.
#[tokio::test]
async fn cluster_does_not_hold_the_state_lock_across_the_dcs_read() {
    use std::time::Duration;
    let (state, dcs) = config_state("{}");
    dcs.block_get_cluster
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let request = tokio::spawn({
        let state = state.clone();
        async move { json_of(&state, "/cluster").await }
    });
    // The handler is now inside the DCS read.
    tokio::time::timeout(Duration::from_secs(5), dcs.get_cluster_entered.notified())
        .await
        .expect("the handler never reached the DCS");
    tokio::time::timeout(
        Duration::from_secs(2),
        state.update(|s| s.quorum_n = Some(2)),
    )
    .await
    .expect("a writer could not take the state lock while /cluster waited for the DCS");
    dcs.get_cluster_release.notify_one();
    let (status, json) = request.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["scope"], "test-cluster");
}

#[tokio::test]
async fn cluster_recovery_grant_has_the_fixed_keys() {
    let (state, dcs) = config_state("{}");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    *dcs.recovery.lock().unwrap() = Some(pg_ha_core::cluster::Recovery {
        candidate: "node2".into(),
        lost: vec!["node1".into()],
        snapshot: pg_ha_core::cluster::RecoverySnapshot {
            sync_leader: "node1".into(),
            voters: vec!["node2".into()],
            quorum: 1,
            timeline: None,
            timeline_version: None,
        },
        timeline_loss: false,
        named_online: true,
        digest: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
        created_by: "node3".into(),
        pg_ha_version: pg_ha_core::VERSION.into(),
        expire_at_ms: Some(now + 10_500),
    });
    let (_, json) = json_of(&state, "/cluster").await;
    assert_keys(&json, &CLUSTER_KEYS);
    assert_keys(
        &json["recovery"],
        &[
            "candidate",
            "lost",
            "timeline_loss",
            "named_online",
            "expires_in_ms",
        ],
    );
    assert!(json["recovery"]["expires_in_ms"].is_u64());
    assert!(json["recovery"].get("expires_in_s").is_none());
}

#[tokio::test]
async fn cluster_member_shows_replicatefrom_when_tagged() {
    let (state, dcs) = config_state("{}");
    let mut n3 = dcs_member("n3", "replica");
    n3.tags
        .insert("replicatefrom".into(), serde_json::json!("n2"));
    *dcs.members.lock().unwrap() =
        vec![dcs_member("n1", "primary"), dcs_member("n2", "replica"), n3];
    let (_, json) = json_of(&state, "/cluster").await;
    assert_eq!(json["members"][2]["replicatefrom"], "n2");
    assert!(json["members"][1]["replicatefrom"].is_null());
}

#[tokio::test]
async fn history_entries_have_the_fixed_keys_and_formats() {
    use pg_ha_core::history::{HistoryEntry, HistoryEventType};
    let (state, dcs) = config_state("{}");
    let (status, json) = json_of(&state, "/history").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json, serde_json::json!([]));

    *dcs.history.lock().unwrap() = vec![
        HistoryEntry {
            timestamp: 1_700_000_000,
            event_type: HistoryEventType::Switchover,
            old_leader: Some("node1".into()),
            new_leader: Some("node2".into()),
            reason: "manual".into(),
            timeline: Some(3),
            lsn: Some((1 << 32) + 0xAB),
        },
        HistoryEntry {
            timestamp: 0,
            event_type: HistoryEventType::Promote,
            old_leader: None,
            new_leader: None,
            reason: "r".into(),
            timeline: None,
            lsn: None,
        },
    ];
    let (_, json) = json_of(&state, "/history").await;
    let entries = json.as_array().unwrap();
    assert_eq!(entries.len(), 2);
    let keys = [
        "timestamp",
        "event_type",
        "old_leader",
        "new_leader",
        "reason",
        "timeline",
        "lsn",
    ];
    for e in entries {
        assert_keys(e, &keys);
        let ts = e["timestamp"].as_str().unwrap();
        let b = ts.as_bytes();
        assert_eq!(b.len(), 20, "{ts}");
        for (i, c) in b.iter().enumerate() {
            match i {
                4 | 7 => assert_eq!(*c, b'-', "{ts}"),
                10 => assert_eq!(*c, b'T', "{ts}"),
                13 | 16 => assert_eq!(*c, b':', "{ts}"),
                19 => assert_eq!(*c, b'Z', "{ts}"),
                _ => assert!(c.is_ascii_digit(), "{ts}"),
            }
        }
    }
    assert_eq!(entries[0]["timestamp"], "2023-11-14T22:13:20Z");
    assert_eq!(entries[0]["timeline"], 3);
    assert_eq!(entries[0]["lsn"], "1/AB");
    assert_eq!(entries[0]["old_leader"], "node1");
    assert_eq!(entries[1]["timestamp"], "1970-01-01T00:00:00Z");
    assert!(entries[1]["timeline"].is_null());
    assert!(entries[1]["lsn"].is_null());
    assert!(entries[1]["old_leader"].is_null());
    assert!(entries[1]["new_leader"].is_null());
}

// ───────────────────── /config fixed shape ─────────────────────

const CONFIG_KEYS: [&str; 12] = [
    "failsafe_mode",
    "loop_wait",
    "maximum_lag_on_failover",
    "maximum_lag_on_syncnode",
    "pause",
    "postgresql",
    "retry_timeout",
    "standby_cluster",
    "synchronous_mode",
    "synchronous_mode_strict",
    "synchronous_node_count",
    "ttl",
];

fn assert_config_shape(json: &serde_json::Value) {
    let mut keys: Vec<&str> = json
        .as_object()
        .unwrap_or_else(|| panic!("not an object: {json}"))
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort();
    assert_eq!(keys, CONFIG_KEYS, "{json}");
    for k in [
        "loop_wait",
        "ttl",
        "retry_timeout",
        "maximum_lag_on_failover",
        "maximum_lag_on_syncnode",
        "synchronous_node_count",
    ] {
        assert!(json[k].is_null() || json[k].is_u64(), "{k}: {json}");
    }
    for k in ["synchronous_mode_strict", "failsafe_mode", "pause"] {
        assert!(json[k].is_null() || json[k].is_boolean(), "{k}: {json}");
    }
    assert!(
        json["synchronous_mode"].is_null() || json["synchronous_mode"].is_string(),
        "{json}"
    );
    let pg = &json["postgresql"];
    if !pg.is_null() {
        let keys: Vec<&String> = pg.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["parameters"], "{json}");
        assert!(pg["parameters"].is_object(), "{json}");
    }
    let sc = &json["standby_cluster"];
    if !sc.is_null() {
        let mut keys: Vec<&str> = sc.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                "create_replica_methods",
                "host",
                "port",
                "primary_slot_name",
                "restore_command"
            ],
            "{json}"
        );
        assert!(sc["host"].is_string() && sc["port"].is_u64(), "{json}");
        assert!(sc["create_replica_methods"].is_array(), "{json}");
    }
}

/// `GET /config` has every known key; unset keys are `null`.
#[tokio::test]
async fn test_config_get_has_every_key() {
    for stored in [
        "{}",
        r#"{"ttl":15}"#,
        r#"{"loop_wait":5,"ttl":15,"retry_timeout":5,"maximum_lag_on_failover":1048576,
            "maximum_lag_on_syncnode":1024,"synchronous_mode":"quorum","synchronous_mode_strict":true,
            "synchronous_node_count":2,"failsafe_mode":false,"pause":true,
            "postgresql":{"parameters":{"work_mem":"8MB"}},
            "standby_cluster":{"host":"remote","port":5433,"create_replica_methods":["basebackup"]}}"#,
    ] {
        let (state, _) = config_state(stored);
        let (status, json) = json_of(&state, "/config").await;
        assert_eq!(status, StatusCode::OK, "{stored}");
        assert_config_shape(&json);
    }
    let (state, _) = config_state("{}");
    let (_, json) = json_of(&state, "/config").await;
    for k in CONFIG_KEYS {
        assert!(json[k].is_null(), "{k}: {json}");
    }
    let (state, _) = config_state(r#"{"postgresql":{},"standby_cluster":{"host":"remote"}}"#);
    let (_, json) = json_of(&state, "/config").await;
    assert_config_shape(&json);
    assert_eq!(json["postgresql"]["parameters"], serde_json::json!({}));
    assert_eq!(json["standby_cluster"]["port"], 5432);
    assert!(json["standby_cluster"]["primary_slot_name"].is_null());
    assert!(json["standby_cluster"]["restore_command"].is_null());
    assert_eq!(
        json["standby_cluster"]["create_replica_methods"],
        serde_json::json!([])
    );
    // No /config key in the DCS at all.
    let (state, dcs) = config_state("{}");
    *dcs.config.lock().unwrap() = None;
    let (status, json) = json_of(&state, "/config").await;
    assert_eq!(status, StatusCode::OK);
    assert_config_shape(&json);
}

/// PUT and PATCH answer with the `GET /config` shape; the stored document
/// keeps its own format (unset keys are absent, not `null`).
#[tokio::test]
async fn test_config_put_and_patch_return_the_get_shape() {
    let (state, dcs) = config_state(r#"{"loop_wait":5,"ttl":15,"pause":false}"#);
    let (status, body) = send_config(
        state.clone(),
        "PATCH",
        r#"{"pause":null,"synchronous_mode":"sync"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_config_shape(&json);
    assert!(json["pause"].is_null(), "null removes the key: {json}");
    assert_eq!(json["synchronous_mode"], "sync");
    assert_eq!(json["ttl"], 15);
    assert_eq!(
        stored_config(&dcs),
        serde_json::json!({"loop_wait":5,"ttl":15,"synchronous_mode":"sync"})
    );
    let (_, get) = json_of(&state, "/config").await;
    assert_eq!(get, json, "PATCH answers what GET shows");

    let (status, body) = send_config(
        state.clone(),
        "PUT",
        r#"{"ttl":15,"loop_wait":5,"postgresql":{"parameters":{"work_mem":"8MB"}}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let json: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_config_shape(&json);
    assert_eq!(json["postgresql"]["parameters"]["work_mem"], "8MB");
    assert!(json["synchronous_mode"].is_null());
    assert_eq!(
        stored_config(&dcs),
        serde_json::json!({"ttl":15,"loop_wait":5,"postgresql":{"parameters":{"work_mem":"8MB"}}})
    );
    let (_, get) = json_of(&state, "/config").await;
    assert_eq!(get, json, "PUT answers what GET shows");
}

/// A stored document that is JSON but not a valid configuration is no longer
/// passed through: 500 `stored_config_invalid`.
#[tokio::test]
async fn test_config_get_of_invalid_stored_document_is_an_error() {
    let (state, _) = config_state(r#"{"synchronous_mode":true}"#);
    let (status, json) = json_of(&state, "/config").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{json}");
    assert_eq!(json["code"], "stored_config_invalid");
}

const NODE_HEX: &str = "00ab12cd34ef5678";
const CLUSTER_HEX: &str = "0123456789abcdef00ab12cd34ef5678";
fn is_lower_hex(v: &serde_json::Value, len: usize) -> bool {
    v.as_str().is_some_and(|s| {
        s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}
/// `/node` and `/cluster` show the identity as hex strings; null when unknown.
#[tokio::test]
async fn node_and_cluster_show_the_identity_as_hex_strings() {
    let (state, dcs) = config_state("{}");
    // An adapter without identity: keys present, null.
    let (_, node) = json_of(&state, "/node").await;
    assert!(node["node_id"].is_null() && node["cluster_id"].is_null());
    let (_, cl) = json_of(&state, "/cluster").await;
    assert!(cl["cluster_id"].is_null());
    // Node id known, not in a cluster yet.
    *dcs.identity.lock().unwrap() = Some(pg_ha_core::dcs::NodeIdentityInfo {
        node_id: NODE_HEX.into(),
        cluster_id: None,
    });
    let (_, node) = json_of(&state, "/node").await;
    assert!(is_lower_hex(&node["node_id"], 16));
    assert_eq!(node["node_id"], NODE_HEX);
    assert!(node["cluster_id"].is_null());
    // The cluster id appears later, without a restart.
    *dcs.identity.lock().unwrap() = Some(pg_ha_core::dcs::NodeIdentityInfo {
        node_id: NODE_HEX.into(),
        cluster_id: Some(CLUSTER_HEX.into()),
    });
    let (_, node) = json_of(&state, "/node").await;
    assert!(is_lower_hex(&node["cluster_id"], 32));
    assert_eq!(node["cluster_id"], CLUSTER_HEX);
    // `raft_role` is null for a node in no membership, then the role name.
    assert!(node["raft_role"].is_null());
    *dcs.raft_role.lock().unwrap() = Some("learner");
    let (_, node) = json_of(&state, "/node").await;
    assert_eq!(node["raft_role"], "learner");
    assert_eq!(node["raft_removed"], false, "a node nobody removed");
    // /cluster: top-level cluster_id, member node_id string or null.
    let mut n1 = dcs_member("n1", "primary");
    n1.node_id = Some("ffffffffffffffff".into());
    *dcs.members.lock().unwrap() = vec![n1, dcs_member("n2", "replica")];
    let (_, cl) = json_of(&state, "/cluster").await;
    assert_keys(&cl, &CLUSTER_KEYS);
    assert!(is_lower_hex(&cl["cluster_id"], 32));
    assert_eq!(cl["cluster_id"], CLUSTER_HEX);
    for m in cl["members"].as_array().unwrap() {
        assert_keys(m, &MEMBER_KEYS);
    }
    assert!(is_lower_hex(&cl["members"][0]["node_id"], 16));
    assert!(cl["members"][1]["node_id"].is_null());
    // The DCS read failure branch is an error object.
    dcs.fail_get_cluster
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (status, cl) = json_of(&state, "/cluster").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(cl["code"], "dcs_unavailable");
}

/// A stale HA loop (never ran, or last ran longer than the TTL ago) fails
/// every role check closed with `ha_loop_stalled`, the same rule `/liveness`
/// uses, instead of answering from state the loop published earlier.
#[tokio::test]
async fn role_checks_answer_ha_loop_stalled_when_the_loop_is_stale() {
    const ROLE_ROUTES: [&str; 11] = [
        "/primary",
        "/",
        "/read-write",
        "/replica",
        "/sync",
        "/synchronous",
        "/async",
        "/asynchronous",
        "/standby-leader",
        "/replica?lag=1000000",
        "/replica?lag=0",
    ];
    for primary in [true, false] {
        let state = test_state();
        let ttl = std::time::Duration::from_secs(state.read().await.ttl_seconds);
        if primary {
            set_primary(&state).await;
        } else {
            set_replica(&state).await;
        }
        let healthy = if primary { "/primary" } else { "/replica" };
        assert_health_route(&state, healthy, StatusCode::OK, None).await;
        assert_health_route(&state, "/liveness", StatusCode::OK, None).await;
        for stale in [
            None,
            std::time::Instant::now().checked_sub(ttl + std::time::Duration::from_secs(1)),
        ] {
            state.update(|s| s.last_loop_at = stale).await;
            for uri in ROLE_ROUTES {
                let json = assert_health_route(
                    &state,
                    uri,
                    StatusCode::SERVICE_UNAVAILABLE,
                    Some("ha_loop_stalled"),
                )
                .await;
                assert_eq!(json["name"], "node1", "{uri}");
            }
            assert_health_route(
                &state,
                "/liveness",
                StatusCode::SERVICE_UNAVAILABLE,
                Some("ha_loop_stalled"),
            )
            .await;
            // /health keeps its meaning (the PostgreSQL process is running),
            // and /node and /cluster still answer.
            assert_health_route(&state, "/health", StatusCode::OK, None).await;
            assert_eq!(json_of(&state, "/node").await.0, StatusCode::OK);
            assert_eq!(json_of(&state, "/cluster").await.0, StatusCode::OK);
        }
    }
}

mod member {
    use super::*;
    use pg_ha_core::{MemberOpCode, MemberOpError, MemberOpOk, MembershipNode, MembershipView};
    use serde_json::{Value, json};
    use std::sync::Arc;

    const ID: &str = "00000000000000a1";

    fn good_body() -> String {
        json!({"name": "node4", "addr": "node4:2380", "node_id": ID}).to_string()
    }

    fn ok_reply() -> MemberOpOk {
        MemberOpOk {
            code: "member_added".into(),
            message: "node4 joined as a learner".into(),
            node_id: Some(ID.into()),
            name: Some("node4".into()),
            addr: Some("node4:2380".into()),
            role: Some("learner".into()),
            change: None,
            notices: vec!["even_voter_count".into()],
        }
    }

    fn auth_router(state: AppState, auth: bool) -> axum::Router {
        let auth = if auth {
            AuthConfig {
                username: Some("u".into()),
                password: Some("p".into()),
            }
        } else {
            AuthConfig {
                username: None,
                password: None,
            }
        };
        build_router_with_commands(state, None, auth)
    }

    async fn post(
        app: axum::Router,
        body: &str,
        authorization: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder()
            .method("POST")
            .uri("/member")
            .header("content-type", "application/json");
        if let Some(a) = authorization {
            req = req.header("authorization", a);
        }
        let resp = app
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    fn assert_error_shape(body: &Value, code: &str) {
        let obj = body.as_object().expect("error object");
        assert_eq!(obj.len(), 3, "{body}");
        assert_eq!(obj["code"], code, "{body}");
        assert!(obj["message"].is_string(), "{body}");
        assert!(obj.contains_key("details"), "{body}");
    }

    #[tokio::test]
    async fn requires_basic_auth() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(ok_reply()));
        let app = auth_router(state, true);
        let (status, _) = post(app.clone(), &good_body(), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        // base64("u:wrong")
        let (status, _) = post(app.clone(), &good_body(), Some("Basic dTp3cm9uZw==")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(dcs.member_seen.lock().unwrap().is_empty());
        // base64("u:p")
        let (status, _) = post(app, &good_body(), Some("Basic dTpw")).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn rejects_bad_bodies_before_the_dcs() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(ok_reply()));
        let app = auth_router(state, false);
        let bad = [
            "not json".to_string(),
            "{}".to_string(),
            json!({"name": "node4", "addr": "node4:2380", "node_id": ID, "extra": 1}).to_string(),
            json!({"name": "-bad", "addr": "node4:2380", "node_id": ID}).to_string(),
            json!({"name": "node4", "addr": "node4", "node_id": ID}).to_string(),
            json!({"name": "node4", "addr": "node4:0", "node_id": ID}).to_string(),
            json!({"name": "node4", "addr": "node4:2380", "node_id": "xyz"}).to_string(),
            json!({"name": "node4", "addr": "node4:2380", "node_id": "0000000000000000"})
                .to_string(),
        ];
        for body in &bad {
            let (status, json) = post(app.clone(), body, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_error_shape(&json, "invalid_request");
        }
        assert!(dcs.member_seen.lock().unwrap().is_empty());
        let (status, _) = post(app, &good_body(), None).await;
        assert_eq!(status, StatusCode::OK, "negative control");
    }

    #[tokio::test]
    async fn success_body_has_the_eight_keys() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(ok_reply()));
        let (status, body) = post(auth_router(state, false), &good_body(), None).await;
        assert_eq!(status, StatusCode::OK);
        let mut keys: Vec<&str> = body
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "addr", "change", "code", "message", "name", "node_id", "notices", "role"
            ]
        );
        assert_eq!(body["code"], "member_added");
        assert_eq!(body["role"], "learner");
        assert_eq!(body["notices"], serde_json::json!(["even_voter_count"]));
        let seen = dcs.member_seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].name, "node4");
    }

    #[tokio::test]
    async fn every_error_code_keeps_status_and_the_three_keys() {
        for code in MemberOpCode::ALL {
            for details in [Value::Null, json!({"reason": "x", "addr": "a:1"})] {
                let (state, dcs) = config_state("{}");
                *dcs.member_reply.lock().unwrap() =
                    Some(Err(MemberOpError::new(code, "refused", details.clone())));
                let (status, body) = post(auth_router(state, false), &good_body(), None).await;
                assert_eq!(status.as_u16(), code.http_status(), "{code:?}");
                assert_error_shape(&body, code.as_str());
                assert_eq!(body["message"], "refused");
                assert_eq!(body["details"], details, "{code:?}");
            }
        }
    }

    #[tokio::test]
    async fn no_dcs_is_503_dcs_unavailable() {
        let app = build_router(test_state());
        let (status, body) = post(app, &good_body(), None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_shape(&body, "dcs_unavailable");
    }

    async fn send(
        app: axum::Router,
        method: &str,
        uri: &str,
        authorization: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(a) = authorization {
            req = req.header("authorization", a);
        }
        let resp = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }
    fn promote_reply() -> MemberOpOk {
        MemberOpOk {
            code: "member_promoted".into(),
            message: "node node4 is now a voting member".into(),
            node_id: Some(ID.into()),
            name: Some("node4".into()),
            addr: Some("node4:2380".into()),
            role: Some("voter".into()),
            change: None,
            notices: vec!["even_voter_count".into()],
        }
    }
    #[tokio::test]
    async fn promote_and_cancel_require_basic_auth() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(promote_reply()));
        let app = auth_router(state, true);
        let uri = format!("/member/{ID}/promote");
        for (method, uri) in [("POST", uri.as_str()), ("DELETE", "/membership/change")] {
            let (status, _) = send(app.clone(), method, uri, None).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
            let (status, _) = send(app.clone(), method, uri, Some("Basic dTp3cm9uZw==")).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
        }
        assert!(dcs.promote_seen.lock().unwrap().is_empty());
        assert_eq!(
            dcs.cancel_calls.load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        // base64("u:p")
        for (method, uri) in [("POST", uri.as_str()), ("DELETE", "/membership/change")] {
            let (status, _) = send(app.clone(), method, uri, Some("Basic dTpw")).await;
            assert_eq!(status, StatusCode::OK, "{method} {uri}");
        }
    }
    #[tokio::test]
    async fn promote_rejects_a_bad_id_before_the_dcs() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(promote_reply()));
        let app = auth_router(state, false);
        for bad in [
            "xyz",
            "a1",
            "0000000000000000",
            "00000000000000g1",
            "00000000000000a10",
        ] {
            let (status, body) =
                send(app.clone(), "POST", &format!("/member/{bad}/promote"), None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
            assert_error_shape(&body, "invalid_request");
            assert_eq!(body["details"]["field"], "node_id");
        }
        assert!(dcs.promote_seen.lock().unwrap().is_empty());
        let (status, body) = send(app, "POST", &format!("/member/{ID}/promote"), None).await;
        assert_eq!(status, StatusCode::OK, "negative control");
        assert_eq!(body["code"], "member_promoted");
        assert_eq!(body["role"], "voter");
        assert_eq!(body["notices"], serde_json::json!(["even_voter_count"]));
        assert_eq!(*dcs.promote_seen.lock().unwrap(), vec![ID.to_string()]);
    }
    #[tokio::test]
    async fn promote_and_cancel_errors_keep_status_and_the_three_keys() {
        let routes = [
            ("POST", format!("/member/{ID}/promote")),
            ("DELETE", "/membership/change".to_string()),
        ];
        for code in MemberOpCode::ALL {
            for (method, uri) in &routes {
                let (state, dcs) = config_state("{}");
                let details = json!({"reason": "x", "joint_voters": [["a"], ["a", "b"]]});
                *dcs.member_reply.lock().unwrap() =
                    Some(Err(MemberOpError::new(code, "refused", details.clone())));
                let (status, body) = send(auth_router(state, false), method, uri, None).await;
                assert_eq!(status.as_u16(), code.http_status(), "{code:?} {method}");
                assert_error_shape(&body, code.as_str());
                assert_eq!(body["details"], details);
            }
        }
    }
    #[tokio::test]
    async fn cancel_answers_the_dcs_reply_and_no_dcs_is_503() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(MemberOpOk {
            code: "change_cancelled".into(),
            role: Some("learner".into()),
            notices: vec![],
            ..promote_reply()
        }));
        let (status, body) = send(
            auth_router(state, false),
            "DELETE",
            "/membership/change",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["code"], "change_cancelled");
        assert_eq!(body["role"], "learner");
        assert_eq!(
            dcs.cancel_calls.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        let app = build_router(test_state());
        for (method, uri) in [
            ("POST", format!("/member/{ID}/promote")),
            ("DELETE", "/membership/change".to_string()),
        ] {
            let (status, body) = send(app.clone(), method, &uri, None).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_error_shape(&body, "dcs_unavailable");
        }
    }
    fn remove_reply(code: &str) -> MemberOpOk {
        MemberOpOk {
            code: code.into(),
            message: "node node4 was removed from the cluster".into(),
            node_id: Some(ID.into()),
            name: Some("node4".into()),
            addr: None,
            role: Some("voter".into()),
            change: None,
            notices: vec![],
        }
    }
    #[tokio::test]
    async fn remove_requires_basic_auth() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(remove_reply("member_removed")));
        let app = auth_router(state, true);
        let uri = format!("/member/{ID}?name=node4");
        let (status, _) = send(app.clone(), "DELETE", &uri, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = send(app.clone(), "DELETE", &uri, Some("Basic dTp3cm9uZw==")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(dcs.remove_seen.lock().unwrap().is_empty());
        let (status, body) = send(app, "DELETE", &uri, Some("Basic dTpw")).await;
        assert_eq!(status, StatusCode::OK, "negative control");
        assert_eq!(body["code"], "member_removed");
    }
    #[tokio::test]
    async fn remove_checks_the_id_and_the_name_before_the_dcs() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(remove_reply("member_removed")));
        let app = auth_router(state, false);
        for bad in ["xyz", "a1", "0000000000000000", "00000000000000g1"] {
            let (status, body) = send(
                app.clone(),
                "DELETE",
                &format!("/member/{bad}?name=n"),
                None,
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
            assert_error_shape(&body, "invalid_request");
            assert_eq!(body["details"]["field"], "node_id");
        }
        let long = "n".repeat(256);
        for uri in [
            format!("/member/{ID}"),
            format!("/member/{ID}?name="),
            format!("/member/{ID}?other=x"),
            format!("/member/{ID}?name={long}"),
            format!("/member/{ID}?name=a%0Ab"),
        ] {
            let (status, body) = send(app.clone(), "DELETE", &uri, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
            assert_error_shape(&body, "invalid_request");
            assert_eq!(body["details"]["field"], "name", "{uri}");
        }
        assert!(dcs.remove_seen.lock().unwrap().is_empty());
        let (status, _) = send(app, "DELETE", &format!("/member/{ID}?name=node4"), None).await;
        assert_eq!(status, StatusCode::OK, "negative control");
        assert_eq!(
            *dcs.remove_seen.lock().unwrap(),
            vec![(ID.to_string(), "node4".to_string())]
        );
    }
    /// A repeated `name` key cannot be parsed into the query struct: the
    /// answer is the error object, not axum's plain-text 400.
    #[tokio::test]
    async fn remove_with_a_repeated_name_is_the_error_object() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(remove_reply("member_removed")));
        let app = auth_router(state, false);
        let uri = format!("/member/{ID}?name=a&name=b");
        let (status, body) = send(app, "DELETE", &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_error_shape(&body, "invalid_request");
        assert!(
            body["message"]
                .as_str()
                .unwrap()
                .starts_with("invalid query")
        );
        assert!(dcs.remove_seen.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn remove_answers_200_for_done_and_202_for_draining() {
        for (code, expected) in [
            ("member_removed", StatusCode::OK),
            ("already_removed", StatusCode::OK),
            ("drain_in_progress", StatusCode::ACCEPTED),
            ("removal_finishing", StatusCode::ACCEPTED),
        ] {
            let (state, dcs) = config_state("{}");
            let mut reply = remove_reply(code);
            if code == "drain_in_progress" {
                reply.change = Some(json!({"op": "remove", "phase": "draining"}));
            }
            *dcs.member_reply.lock().unwrap() = Some(Ok(reply));
            let (status, body) = send(
                auth_router(state, false),
                "DELETE",
                &format!("/member/{ID}?name=node4"),
                None,
            )
            .await;
            assert_eq!(status, expected, "{code}");
            assert_eq!(body["code"], code);
            if code == "drain_in_progress" {
                assert_eq!(body["change"]["phase"], "draining");
            }
        }
    }
    #[tokio::test]
    async fn remove_errors_keep_status_and_the_three_keys() {
        for code in MemberOpCode::ALL {
            let (state, dcs) = config_state("{}");
            let details = json!({"reason": "x", "followers": ["a"]});
            *dcs.member_reply.lock().unwrap() =
                Some(Err(MemberOpError::new(code, "refused", details.clone())));
            let (status, body) = send(
                auth_router(state, false),
                "DELETE",
                &format!("/member/{ID}?name=node4"),
                None,
            )
            .await;
            assert_eq!(status.as_u16(), code.http_status(), "{code:?}");
            assert_error_shape(&body, code.as_str());
            assert_eq!(body["details"], details);
        }
        // The two the removal adds on top of the other membership calls.
        assert_eq!(MemberOpCode::NodeRemoved.http_status(), 409);
        assert_eq!(MemberOpCode::ChangePastPointOfNoReturn.http_status(), 409);
        let (state, _) = config_state("{}");
        let app = build_router(state_without_dcs(state));
        let (status, body) = send(app, "DELETE", &format!("/member/{ID}?name=node4"), None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_shape(&body, "dcs_unavailable");
    }
    #[tokio::test]
    async fn cancel_of_a_removal_answers_200() {
        let (state, dcs) = config_state("{}");
        *dcs.member_reply.lock().unwrap() = Some(Ok(MemberOpOk {
            code: "change_cancelled".into(),
            message: "the removal of node node4 is cancelled; it is still a member".into(),
            role: None,
            notices: vec![],
            ..remove_reply("change_cancelled")
        }));
        let (status, body) = send(
            auth_router(state, false),
            "DELETE",
            "/membership/change",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["code"], "change_cancelled");
        assert!(body["message"].as_str().unwrap().contains("still a member"));
    }
    fn state_without_dcs(_with: AppState) -> AppState {
        test_state()
    }
    #[test]
    fn raft_role_is_injected_into_the_members_of_the_cluster() {
        use pg_ha_core::cascading::CascadeNode;
        let node = |name: &str, id: Option<&str>| CascadeNode {
            name: name.into(),
            node_id: id.map(str::to_string),
            role: "replica".into(),
            upstream: None,
            replicatefrom: None,
            parameter_overrides: Vec::new(),
        };
        let topology = vec![
            node("voter", Some("00000000000000a1")),
            node("learner", Some("00000000000000A2")),
            node("gone", Some("00000000000000a9")),
            node("noid", None),
        ];
        let view = |nodes: Vec<(&str, &str)>| MembershipView {
            raft_leader: None,
            voters: vec![],
            learners: vec![],
            joint: false,
            nodes: nodes
                .into_iter()
                .map(|(id, role)| MembershipNode {
                    node_id: id.into(),
                    addr: "h:1".into(),
                    name: None,
                    role: role.into(),
                    caught_up: None,
                    lag_entries: None,
                })
                .collect(),
            change: None,
            notices: vec![],
        };
        let m = view(vec![
            ("00000000000000a1", "voter"),
            ("00000000000000a2", "learner"),
        ]);
        let out = super::health::members_json(&topology, Some(&m));
        assert_eq!(out[0]["raft_role"], "voter");
        assert_eq!(out[1]["raft_role"], "learner", "ids compare without case");
        assert!(
            out[2]["raft_role"].is_null(),
            "an id outside the membership"
        );
        assert!(out[3]["raft_role"].is_null(), "a record without an id");
        assert_eq!(out[0]["name"], "voter", "the topology keys stay");
        // No membership: every role is null, and the key is still there.
        let out = super::health::members_json(&topology, None);
        for member in out.as_array().unwrap() {
            assert!(member["raft_role"].is_null());
        }
    }
    async fn get_cluster_json(state: AppState) -> Value {
        let resp = build_router(state)
            .oneshot(
                Request::builder()
                    .uri("/cluster")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn cluster_has_the_membership_key() {
        let (state, dcs) = config_state("{}");
        let json = get_cluster_json(state.clone()).await;
        assert!(json["membership"].is_null(), "{json}");
        let mut old: Vec<&str> = json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        old.sort_unstable();
        assert_eq!(
            old,
            [
                "cluster_id",
                "election",
                "members",
                "membership",
                "recovery",
                "restart_plan",
                "scope",
                "sync"
            ]
        );

        *dcs.membership.lock().unwrap() = Some(MembershipView {
            raft_leader: Some(ID.into()),
            voters: vec![ID.into()],
            learners: vec!["00000000000000a2".into()],
            joint: false,
            nodes: vec![MembershipNode {
                node_id: "00000000000000a2".into(),
                addr: "node4:2380".into(),
                name: None,
                role: "learner".into(),
                caught_up: Some(false),
                lag_entries: None,
            }],
            change: None,
            notices: vec![],
        });
        let json = get_cluster_json(state.clone()).await;
        let m = &json["membership"];
        assert_eq!(m["raft_leader"], ID);
        assert_eq!(m["learners"], serde_json::json!(["00000000000000a2"]));
        assert_eq!(m["joint"], false);
        assert!(m["change"].is_null());
        assert_eq!(m["nodes"][0]["role"], "learner");
        assert!(m["nodes"][0]["name"].is_null());
        assert_eq!(m["nodes"][0]["caught_up"], false);
        assert!(m["nodes"][0]["lag_entries"].is_null());
        assert_eq!(json["scope"], "test-cluster");

        // A failed DCS read is an error object, not a cluster without members.
        dcs.fail_get_cluster
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let json = get_cluster_json(state).await;
        assert_eq!(json["code"], "dcs_unavailable", "{json}");
        assert!(json.get("members").is_none(), "{json}");
        let _ = Arc::strong_count(&dcs);
    }
}

#[tokio::test]
async fn a_node_with_stuck_replay_is_not_a_healthy_replica() {
    for path in ["/replica", "/sync", "/async"] {
        let state = test_state();
        set_replica(&state).await;
        // What the HA engine reports for a stuck standby: advertised
        // `unknown` and no position. The reason must be the real one, not
        // `pg_not_ready`.
        state
            .update(|s| {
                s.state = MemberState::Unknown;
                s.wal_position = None;
                s.replay_stuck = true;
            })
            .await;
        assert_health_route(
            &state,
            path,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("replay_stuck"),
        )
        .await;
    }
    let state = test_state();
    set_replica(&state).await;
    state
        .update(|s| {
            s.state = MemberState::Unknown;
            s.wal_position = None;
            s.replay_stuck = true;
        })
        .await;
    let (_, node) = json_of(&state, "/node").await;
    assert_eq!(node["replay_stuck"], true);
    assert_eq!(node["state"], "unknown");
    assert!(node["wal_position"].is_null());
    let (_, metrics) = body_text(state, "/metrics").await;
    assert!(metrics.contains("# TYPE pg_ha_replay_stuck gauge"));
    assert!(metrics.contains("\npg_ha_replay_stuck 1\n"));
}

#[tokio::test]
async fn a_healthy_replica_reports_replay_not_stuck() {
    let state = test_state();
    set_replica(&state).await;
    let (_, node) = json_of(&state, "/node").await;
    assert_eq!(node["replay_stuck"], false);
    let (_, metrics) = body_text(state, "/metrics").await;
    assert!(metrics.contains("\npg_ha_replay_stuck 0\n"));
}

fn refused_parameter() -> pg_ha_core::postgresql::InsufficientParameter {
    pg_ha_core::postgresql::InsufficientParameter {
        name: "max_connections".into(),
        local: 100,
        required: 120,
    }
}
#[tokio::test]
async fn a_standby_refused_for_parameters_says_so_ahead_of_other_reasons() {
    for path in ["/replica", "/sync", "/async"] {
        let state = test_state();
        set_replica(&state).await;
        // Down, and (stale) stuck flag set as well: the specific reason wins.
        state
            .update(|s| {
                s.pg_running = false;
                s.state = MemberState::Stopped;
                s.replay_stuck = true;
                s.insufficient_parameters = Some(refused_parameter());
            })
            .await;
        assert_health_route(
            &state,
            path,
            StatusCode::SERVICE_UNAVAILABLE,
            Some("insufficient_parameters"),
        )
        .await;
    }
    let state = test_state();
    set_replica(&state).await;
    state
        .update(|s| {
            s.pg_running = false;
            s.state = MemberState::Stopped;
            s.insufficient_parameters = Some(refused_parameter());
        })
        .await;
    let (_, node) = json_of(&state, "/node").await;
    assert_eq!(node["insufficient_parameters"]["required"], 120);
    assert!(
        node["next_step"]
            .as_str()
            .is_some_and(|t| t.contains("Restart this node after the primary")),
        "{node}"
    );
}
#[tokio::test]
async fn a_standby_running_with_raised_parameters_stays_a_healthy_replica() {
    let state = test_state();
    set_replica(&state).await;
    state
        .update(|s| {
            s.pending_restart = true;
            s.parameter_overrides = vec![pg_ha_core::postgresql::ParameterOverride {
                name: "max_connections".into(),
                configured: 100,
                used: 120,
            }];
        })
        .await;
    assert_health_route(&state, "/replica", StatusCode::OK, None).await;
    let (_, node) = json_of(&state, "/node").await;
    assert_eq!(node["pending_restart"], true);
    assert_eq!(
        node["parameter_overrides"],
        serde_json::json!([{"name": "max_connections", "configured": 100, "running": 120}])
    );
    assert!(node["next_step"].is_string(), "{node}");
    assert!(node["overrides_replayed"].is_null(), "{node}");
    state.update(|s| s.overrides_replayed = Some(true)).await;
    let (_, node) = json_of(&state, "/node").await;
    assert_eq!(node["overrides_replayed"], true);
    let (_, metrics) = body_text(state, "/metrics").await;
    assert!(metrics.contains("\npg_ha_parameter_overrides 1\n"));
}
#[tokio::test]
async fn a_primary_with_an_override_is_told_to_restart_the_primary_not_to_wait_for_it() {
    let state = test_state();
    set_primary(&state).await;
    state
        .update(|s| {
            s.pending_restart = true;
            s.parameter_overrides = vec![pg_ha_core::postgresql::ParameterOverride {
                name: "max_connections".into(),
                configured: 50,
                used: 100,
            }];
        })
        .await;
    let (_, node) = json_of(&state, "/node").await;
    let step = node["next_step"].as_str().unwrap();
    assert!(step.starts_with("Restart this primary"), "{step}");
    assert!(step.contains("pg-ha-ctl restart --pending"), "{step}");
    assert!(
        !step.contains("after the primary has been restarted"),
        "{step}"
    );
    // A primary that is only pending gets the same advice; a quiet one none.
    state.update(|s| s.parameter_overrides = Vec::new()).await;
    let (_, node) = json_of(&state, "/node").await;
    assert!(
        node["next_step"]
            .as_str()
            .unwrap()
            .starts_with("Restart this primary")
    );
    state.update(|s| s.pending_restart = false).await;
    let (_, node) = json_of(&state, "/node").await;
    assert!(node["next_step"].is_null());
}
#[tokio::test]
async fn a_standby_next_step_names_the_command() {
    let state = test_state();
    set_replica(&state).await;
    state
        .update(|s| {
            s.pending_restart = true;
            s.parameter_overrides = vec![pg_ha_core::postgresql::ParameterOverride {
                name: "max_connections".into(),
                configured: 50,
                used: 100,
            }];
        })
        .await;
    let (_, node) = json_of(&state, "/node").await;
    let step = node["next_step"].as_str().unwrap();
    assert!(
        step.starts_with("Restart this node after the primary"),
        "{step}"
    );
    assert!(step.contains("pg-ha-ctl restart --pending"), "{step}");
}
#[tokio::test]
async fn a_standby_without_overrides_has_no_next_step() {
    let state = test_state();
    set_replica(&state).await;
    let (_, node) = json_of(&state, "/node").await;
    assert_eq!(node["parameter_overrides"], serde_json::json!([]));
    assert!(node["next_step"].is_null());
    let (_, metrics) = body_text(state, "/metrics").await;
    assert!(metrics.contains("\npg_ha_parameter_overrides 0\n"));
}
/// `/wal` and `/vote` answer 503 when the live read fails because replay is
/// stuck (the probe error is the stuck-replay error).
mod stuck_replay_probes {
    use super::*;
    use async_trait::async_trait;
    use pg_ha_core::error::{Error, Result as CoreResult};
    use pg_ha_core::{LiveWalProbe, VoteFencer, WalStatus};
    use std::sync::Arc;

    const STUCK: &str = "replay stuck: received WAL up to 0/407E000 but replay has stayed at 0/404B7D0 for at least 60 s";

    struct Stuck;
    #[async_trait]
    impl LiveWalProbe for Stuck {
        async fn probe(&self) -> CoreResult<WalStatus> {
            Err(Error::Postgres(STUCK.into()))
        }
    }
    #[async_trait]
    impl VoteFencer for Stuck {
        async fn fence_and_read(&self) -> CoreResult<WalStatus> {
            Err(Error::Postgres(STUCK.into()))
        }
    }

    async fn call(app: axum::Router, method: &str, uri: &str) -> (StatusCode, serde_json::Value) {
        let resp = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn wal_and_vote_refuse_while_replay_is_stuck() {
        let state = test_state()
            .with_wal_probe(Arc::new(Stuck))
            .with_vote_fencer(Arc::new(Stuck));
        let app = build_router(state);
        for (method, uri) in [("GET", "/wal"), ("POST", "/vote")] {
            let (status, body) = call(app.clone(), method, uri).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}");
            assert!(
                body["message"].as_str().unwrap().contains("replay stuck"),
                "{body}"
            );
            assert!(body.get("wal_position").is_none(), "{body}");
        }
    }
}

/// `POST /cluster/restart` and `restart_plan` in `GET /cluster`.
mod cluster_restart {
    use super::*;
    use pg_ha_core::restart_plan::{Phase, PlanState, PlanStep, RestartPlan};
    use pg_ha_core::rolling_restart::{ClusterRestart, PlanPreview};
    use std::sync::{Arc, Mutex};

    /// Answers with a fixed result and counts the calls.
    struct Fake {
        reply: Result<PlanPreview, String>,
        previews: Mutex<usize>,
        starts: Mutex<usize>,
    }

    #[async_trait::async_trait]
    impl ClusterRestart for Fake {
        async fn preview(&self) -> Result<PlanPreview, String> {
            *self.previews.lock().unwrap() += 1;
            self.reply.clone()
        }
        async fn start(&self) -> Result<PlanPreview, String> {
            *self.starts.lock().unwrap() += 1;
            self.reply.clone()
        }
    }

    fn preview(steps: &[(&str, Phase)]) -> PlanPreview {
        PlanPreview {
            id: Some("p1".into()),
            primary: "node1".into(),
            timeline: Some(2),
            steps: steps
                .iter()
                .map(|(n, p)| PlanStep::pending(n, *p))
                .collect(),
        }
    }

    fn fake(reply: Result<PlanPreview, String>) -> Arc<Fake> {
        Arc::new(Fake {
            reply,
            previews: Mutex::new(0),
            starts: Mutex::new(0),
        })
    }

    fn app(fake: Arc<Fake>, auth: bool) -> axum::Router {
        let auth = AuthConfig {
            username: auth.then(|| "u".to_string()),
            password: auth.then(|| "p".to_string()),
        };
        build_router_with_commands(test_state().with_cluster_restart(fake), None, auth)
    }

    async fn post(
        app: axum::Router,
        body: &str,
        authorization: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut req = Request::builder()
            .method("POST")
            .uri("/cluster/restart")
            .header("content-type", "application/json");
        if let Some(a) = authorization {
            req = req.header("authorization", a);
        }
        let resp = app
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn needs_the_management_credentials() {
        let f = fake(Ok(preview(&[("node1", Phase::Primary)])));
        let (status, body) = post(app(f.clone(), true), "{}", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_error_object(&body, "unauthorized");
        assert_eq!(*f.starts.lock().unwrap(), 0);
        // "u:p" in Basic form.
        let (status, _) = post(app(f.clone(), true), "{}", Some("Basic dTpw")).await;
        assert_eq!(status, StatusCode::ACCEPTED);
    }

    #[tokio::test]
    async fn an_unknown_field_is_a_bad_request() {
        let f = fake(Ok(preview(&[])));
        for body in [r#"{"pending_only":true}"#, r#"{"dry_run":"yes"}"#, "nope"] {
            let (status, json) = post(app(f.clone(), false), body, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_error_object(&json, "invalid_request");
        }
        assert_eq!(*f.starts.lock().unwrap() + *f.previews.lock().unwrap(), 0);
    }

    #[tokio::test]
    async fn a_start_is_accepted_and_returns_the_plan() {
        let f = fake(Ok(preview(&[
            ("node2", Phase::Standby),
            ("node1", Phase::Primary),
        ])));
        let (status, body) = post(app(f.clone(), false), "{}", None).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["plan"]["primary"], "node1");
        assert_eq!(body["plan"]["id"], "p1");
        assert_eq!(body["plan"]["steps"][0]["node"], "node2");
        assert_eq!(body["plan"]["steps"][1]["phase"], "primary");
        assert_eq!(body["plan"]["steps"][0]["state"], "pending");
        assert_eq!(
            (*f.starts.lock().unwrap(), *f.previews.lock().unwrap()),
            (1, 0)
        );
    }

    #[tokio::test]
    async fn a_dry_run_only_previews() {
        let f = fake(Ok(preview(&[("node1", Phase::Primary)])));
        let (status, body) = post(app(f.clone(), false), r#"{"dry_run":true}"#, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["dry_run"], true);
        assert!(
            body["note"].as_str().unwrap().contains("once more"),
            "{body}"
        );
        assert_eq!(
            (*f.starts.lock().unwrap(), *f.previews.lock().unwrap()),
            (0, 1)
        );
    }

    #[tokio::test]
    async fn nothing_to_restart_is_ok_with_no_steps() {
        let f = fake(Ok(preview(&[])));
        for body in ["{}", r#"{"dry_run":true}"#] {
            let (status, json) = post(app(f.clone(), false), body, None).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(json["plan"]["steps"], serde_json::json!([]));
            assert!(
                json["message"]
                    .as_str()
                    .unwrap()
                    .contains("Nothing to restart")
            );
        }
    }

    #[tokio::test]
    async fn a_refusal_is_409_with_the_message() {
        let f = fake(Err("The cluster is in pause mode.".into()));
        for body in ["{}", r#"{"dry_run":true}"#] {
            let (status, json) = post(app(f.clone(), false), body, None).await;
            assert_eq!(status, StatusCode::CONFLICT);
            assert_error_object(&json, "command_rejected");
            assert_eq!(json["message"], "The cluster is in pause mode.");
        }
    }

    #[tokio::test]
    async fn without_a_coordinator_it_is_503() {
        let app = build_router_with_commands(
            test_state(),
            None,
            AuthConfig {
                username: None,
                password: None,
            },
        );
        let (status, json) = post(app, "{}", None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_error_object(&json, "ha_loop_unavailable");
    }

    fn record(state: PlanState, updated_ms: u64) -> RestartPlan {
        RestartPlan {
            id: "p1".into(),
            coordinator: "node3".into(),
            state,
            started_ms: 1,
            updated_ms,
            finished_ms: None,
            primary: "node1".into(),
            timeline: Some(2),
            steps: vec![PlanStep::pending("node2", Phase::Standby)],
            current: Some(0),
            last_error: Some("restart of node2 failed: boom".into()),
        }
    }

    #[tokio::test]
    async fn cluster_shows_the_plan_and_derives_interrupted() {
        let (state, dcs) = config_state("{}");
        assert!(get_cluster_json(state.clone()).await["restart_plan"].is_null());
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        *dcs.restart_plan.lock().unwrap() = Some((record(PlanState::Running, now), 3));
        let json = get_cluster_json(state.clone()).await;
        assert_eq!(json["restart_plan"]["state"], "running");
        assert_eq!(json["restart_plan"]["coordinator"], "node3");
        assert_eq!(json["restart_plan"]["steps"][0]["node"], "node2");
        assert_eq!(
            json["restart_plan"]["last_error"],
            "restart of node2 failed: boom"
        );
        *dcs.restart_plan.lock().unwrap() = Some((record(PlanState::Running, now - 60_000), 4));
        let json = get_cluster_json(state.clone()).await;
        assert_eq!(json["restart_plan"]["state"], "interrupted");
        *dcs.restart_plan.lock().unwrap() = Some((record(PlanState::Failed, now - 60_000), 5));
        let json = get_cluster_json(state).await;
        assert_eq!(json["restart_plan"]["state"], "failed");
    }

    async fn get_cluster_json(state: AppState) -> serde_json::Value {
        let resp = build_router(state)
            .oneshot(
                Request::builder()
                    .uri("/cluster")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }
}
