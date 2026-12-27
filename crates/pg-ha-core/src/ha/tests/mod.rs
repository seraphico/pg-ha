//! Shared fixtures for the `Ha` unit tests, and the themed test modules.
mod candidate_selection_tests;
mod cascade_promote_tests;
mod failover_and_peer_tests;
mod follow_gate_tests;
mod insufficient_parameters_tests;
mod lease_and_start_tests;
mod pg_parameters_tests;
mod promote_and_history_tests;
mod quorum_vote_tests;
mod quorum_win_tests;
mod recampaign_tests;
mod rejoin_and_shutdown_tests;
mod renewal_limit_tests;
mod restart_lease_tests;
mod restartpoint_wiring_tests;
mod state_files_tests;
mod stop_bounded_tests;
mod stuck_replay_tests;
mod wipe_guard_tests;
use super::*;
use crate::cluster::{
    ClusterTimeline, Failover, Leader, Member, MemberRole, MemberState, TimelineRecord,
};
use crate::commands::{CommandStatus, ManagementCommand};
use crate::config::*;
use crate::error::Result;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;

/// Mock DCS for testing HA logic without Raft
/// The mock's /history key.
#[derive(Default)]
struct HistoryMock {
    /// Stored entries and key version (None: absent).
    stored: Mutex<(Vec<crate::history::HistoryEntry>, Option<u64>)>,
    /// Number of write_history calls, failed or not.
    writes: std::sync::atomic::AtomicUsize,
    /// When set, write_history returns Err.
    fail: std::sync::atomic::AtomicBool,
    /// Number of upcoming writes answered `Ok(false)` after another
    /// writer "changed" the key (the version moves on).
    conflicts: std::sync::atomic::AtomicUsize,
}
struct MockDcs {
    cluster: Mutex<Cluster>,
    leader_held_by: Mutex<Option<String>>,
    last_failover_value: Mutex<Option<String>>,
    /// Every value passed to `set_sync_value`, in order, so tests can
    /// assert what was written to `/sync` (and that nothing was written).
    sync_writes: Mutex<Vec<String>>,
    /// When set, `set_failover_value` returns Err.
    fail_failover_writes: std::sync::atomic::AtomicBool,
    /// When set, leader-lock writes return Err (a DCS write failure).
    fail_leader_writes: std::sync::atomic::AtomicBool,
    /// When set, `delete_leader` returns Err and the lock stays.
    fail_delete_leader: std::sync::atomic::AtomicBool,
    /// The persistent /timeline key (D6).
    timeline: Mutex<ClusterTimeline>,
    /// Every write_cluster_timeline record, including rejected ones.
    timeline_writes: Mutex<Vec<TimelineRecord>>,
    /// The /history key and its fault injection.
    history: HistoryMock,
    /// When set, write_cluster_timeline returns Err.
    fail_timeline_writes: std::sync::atomic::AtomicBool,
    /// The last data passed to touch_member.
    last_member_data: Mutex<Option<serde_json::Value>>,
    /// When set, leader-lock writes never return (R19: a minority Raft
    /// leader); checked after `leader_write_delay`.
    hang_leader_writes: std::sync::atomic::AtomicBool,
    /// How long each leader-lock write takes before it answers.
    leader_write_delay: Mutex<std::time::Duration>,
    /// The `limit` of every `update_leader_within` call, in order.
    renewal_limits: Mutex<Vec<std::time::Duration>>,
    /// `ttl()`: the TTL written into the lock.
    lock_ttl: std::sync::atomic::AtomicU64,
    /// Number of `update_leader` calls (lock renewals), whatever they return.
    leader_renewals: std::sync::atomic::AtomicUsize,
    /// `update_leader` fails from this renewal number on (1-based).
    fail_renewals_from: std::sync::atomic::AtomicUsize,
    /// Number of `touch_member` calls.
    touch_count: std::sync::atomic::AtomicUsize,
    /// Dynamic `/config` value for `get_config_value`.
    config_value: Mutex<Option<String>>,
    /// Version of `config_value`, bumped by `set_config_value`, `write_config`
    /// and the `config_after_read` writer.
    config_version: std::sync::atomic::AtomicU64,
    /// A document another writer stores right after the next read of `/config`:
    /// the race between a caller's read and its write.
    config_after_read: Mutex<Option<String>>,
    /// When set, `get_config_value` returns Err (a transient DCS read error).
    fail_config_reads: std::sync::atomic::AtomicBool,
    /// When set, `get_cluster` returns Err.
    fail_cluster_reads: std::sync::atomic::AtomicBool,
    /// Number of `get_cluster` calls.
    cluster_reads: std::sync::atomic::AtomicUsize,
    /// `quorum_confirmed()`; true by default.
    quorum_confirmed: std::sync::atomic::AtomicBool,
}

impl MockDcs {
    fn new() -> Self {
        Self {
            cluster: Mutex::new(Cluster::empty()),
            leader_held_by: Mutex::new(None),
            last_failover_value: Mutex::new(None),
            sync_writes: Mutex::new(Vec::new()),
            fail_failover_writes: std::sync::atomic::AtomicBool::new(false),
            fail_leader_writes: std::sync::atomic::AtomicBool::new(false),
            fail_delete_leader: std::sync::atomic::AtomicBool::new(false),
            timeline: Mutex::new(ClusterTimeline::Absent),
            timeline_writes: Mutex::new(Vec::new()),
            history: HistoryMock::default(),
            fail_timeline_writes: std::sync::atomic::AtomicBool::new(false),
            last_member_data: Mutex::new(None),
            hang_leader_writes: std::sync::atomic::AtomicBool::new(false),
            leader_write_delay: Mutex::new(std::time::Duration::ZERO),
            renewal_limits: Mutex::new(Vec::new()),
            lock_ttl: std::sync::atomic::AtomicU64::new(30),
            leader_renewals: std::sync::atomic::AtomicUsize::new(0),
            fail_renewals_from: std::sync::atomic::AtomicUsize::new(usize::MAX),
            touch_count: std::sync::atomic::AtomicUsize::new(0),
            config_value: Mutex::new(None),
            config_after_read: Mutex::new(None),
            config_version: std::sync::atomic::AtomicU64::new(1),
            fail_config_reads: std::sync::atomic::AtomicBool::new(false),
            fail_cluster_reads: std::sync::atomic::AtomicBool::new(false),
            cluster_reads: std::sync::atomic::AtomicUsize::new(0),
            quorum_confirmed: std::sync::atomic::AtomicBool::new(true),
        }
    }

    fn with_leader(name: &str) -> Self {
        let cluster = Cluster {
            timeline: rec(1),
            leader: Some(Leader {
                name: name.to_string(),
                version: 1,
            }),
            ..Default::default()
        };
        Self {
            cluster: Mutex::new(cluster),
            leader_held_by: Mutex::new(Some(name.to_string())),
            last_failover_value: Mutex::new(None),
            sync_writes: Mutex::new(Vec::new()),
            fail_failover_writes: std::sync::atomic::AtomicBool::new(false),
            fail_leader_writes: std::sync::atomic::AtomicBool::new(false),
            fail_delete_leader: std::sync::atomic::AtomicBool::new(false),
            timeline: Mutex::new(ClusterTimeline::Absent),
            timeline_writes: Mutex::new(Vec::new()),
            history: HistoryMock::default(),
            fail_timeline_writes: std::sync::atomic::AtomicBool::new(false),
            last_member_data: Mutex::new(None),
            hang_leader_writes: std::sync::atomic::AtomicBool::new(false),
            leader_write_delay: Mutex::new(std::time::Duration::ZERO),
            renewal_limits: Mutex::new(Vec::new()),
            lock_ttl: std::sync::atomic::AtomicU64::new(30),
            leader_renewals: std::sync::atomic::AtomicUsize::new(0),
            fail_renewals_from: std::sync::atomic::AtomicUsize::new(usize::MAX),
            touch_count: std::sync::atomic::AtomicUsize::new(0),
            config_value: Mutex::new(None),
            config_after_read: Mutex::new(None),
            config_version: std::sync::atomic::AtomicU64::new(1),
            fail_config_reads: std::sync::atomic::AtomicBool::new(false),
            fail_cluster_reads: std::sync::atomic::AtomicBool::new(false),
            cluster_reads: std::sync::atomic::AtomicUsize::new(0),
            quorum_confirmed: std::sync::atomic::AtomicBool::new(true),
        }
    }

    /// Store the `config_after_read` document, if any, as another writer would.
    fn apply_config_after_read(&self) {
        if let Some(doc) = self.config_after_read.lock().unwrap().take() {
            *self.config_value.lock().unwrap() = Some(doc);
            self.config_version
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    fn set_cluster(&self, cluster: Cluster) {
        *self.cluster.lock().unwrap() = cluster;
    }

    /// Make the DCS answer `get_cluster` with `cluster`, timeline
    /// included (the snapshot a test put in `ha.cluster`).
    fn mirror_cluster(&self, cluster: &Cluster) {
        self.set_cluster(cluster.clone());
        *self.timeline.lock().unwrap() = cluster.timeline.clone();
    }
    fn with_timeline(self, timeline: u64) -> Self {
        *self.timeline.lock().unwrap() = ClusterTimeline::Record {
            record: test_record(timeline),
            version: 1,
        };
        self
    }

    fn timeline_value(&self) -> ClusterTimeline {
        self.timeline.lock().unwrap().clone()
    }

    fn timeline_writes(&self) -> Vec<TimelineRecord> {
        self.timeline_writes.lock().unwrap().clone()
    }

    fn fail_timeline_writes(&self) {
        self.fail_timeline_writes
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Fail every lock renewal from the `n`-th (1-based) on.
    fn fail_renewals_from(&self, n: usize) {
        self.fail_renewals_from
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }

    fn fail_leader_writes(&self) {
        self.fail_leader_writes
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn fail_delete_leader(&self) {
        self.fail_delete_leader
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn fail_cluster_reads(&self) {
        self.fail_cluster_reads
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    fn fail_failover_writes(&self) {
        self.fail_failover_writes
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn hang_leader_writes(&self, hang: bool) {
        self.hang_leader_writes
            .store(hang, std::sync::atomic::Ordering::SeqCst);
    }

    /// Delay and hang injection for leader-lock writes.
    async fn leader_write_latency(&self) {
        let delay = *self.leader_write_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if self
            .hang_leader_writes
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
        }
    }

    fn leader_writes_fail(&self) -> Result<()> {
        if self
            .fail_leader_writes
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs(
                "injected DCS write failure".into(),
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl DcsAdapter for MockDcs {
    async fn get_cluster(&self) -> Result<Cluster> {
        self.cluster_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self
            .fail_cluster_reads
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs("injected DCS read failure".into()));
        }
        let mut cluster = self.cluster.lock().unwrap().clone();
        cluster.timeline = self.timeline_value();
        Ok(cluster)
    }

    async fn attempt_to_acquire_leader(&self) -> Result<bool> {
        self.leader_write_latency().await;
        self.leader_writes_fail()?;
        let mut held = self.leader_held_by.lock().unwrap();
        if held.is_none() {
            *held = Some("test_node".to_string());
            // Update cluster leader
            let mut cluster = self.cluster.lock().unwrap();
            cluster.leader = Some(Leader {
                name: "test_node".to_string(),
                version: 1,
            });
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn update_leader(&self, leader: &Leader) -> Result<bool> {
        let nth = self
            .leader_renewals
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        if nth
            >= self
                .fail_renewals_from
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs("injected renewal failure".into()));
        }
        self.leader_write_latency().await;
        self.leader_writes_fail()?;
        let held = self.leader_held_by.lock().unwrap();
        Ok(held.as_deref() == Some(leader.name.as_str()))
    }

    async fn update_leader_within(
        &self,
        leader: &Leader,
        limit: std::time::Duration,
    ) -> Result<bool> {
        self.renewal_limits.lock().unwrap().push(limit);
        self.update_leader(leader).await
    }

    async fn delete_leader(&self, _leader: &Leader) -> Result<bool> {
        if self
            .fail_delete_leader
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs(
                "injected leader-lock delete failure".into(),
            ));
        }
        let mut held = self.leader_held_by.lock().unwrap();
        *held = None;
        let mut cluster = self.cluster.lock().unwrap();
        cluster.leader = None;
        Ok(true)
    }

    async fn touch_member(&self, data: &serde_json::Value) -> Result<bool> {
        self.touch_count
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.last_member_data.lock().unwrap() = Some(data.clone());
        Ok(true)
    }

    async fn initialize(&self, _sysid: &str) -> Result<bool> {
        Ok(true)
    }

    async fn set_failover_value(&self, value: &str) -> Result<bool> {
        if self
            .fail_failover_writes
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs(
                "injected /failover write failure".into(),
            ));
        }
        *self.last_failover_value.lock().unwrap() = Some(value.to_string());
        Ok(true)
    }

    async fn set_sync_value(&self, value: &str) -> Result<bool> {
        self.sync_writes.lock().unwrap().push(value.to_string());
        Ok(true)
    }
    async fn create_recovery(&self, value: &str) -> Result<bool> {
        let grant = crate::cluster::Recovery::parse(value)
            .ok_or_else(|| crate::error::Error::Dcs("unparsable grant (mock)".into()))?;
        let mut cluster = self.cluster.lock().unwrap();
        if cluster.recovery.is_some() {
            return Ok(false);
        }
        cluster.recovery = Some(grant);
        Ok(true)
    }
    async fn delete_recovery(&self) -> Result<bool> {
        Ok(self.cluster.lock().unwrap().recovery.take().is_some())
    }

    async fn set_config_value(&self, value: &str) -> Result<bool> {
        *self.config_value.lock().unwrap() = Some(value.to_string());
        self.config_version
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(true)
    }
    async fn read_config(&self) -> Result<Option<(String, u64)>> {
        if self
            .fail_config_reads
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs("config read failed (mock)".into()));
        }
        let version = self
            .config_version
            .load(std::sync::atomic::Ordering::SeqCst);
        let read = self
            .config_value
            .lock()
            .unwrap()
            .clone()
            .map(|v| (v, version));
        self.apply_config_after_read();
        Ok(read)
    }
    async fn write_config(&self, value: &str, expected: Option<u64>) -> Result<bool> {
        let mut config = self.config_value.lock().unwrap();
        let version = self
            .config_version
            .load(std::sync::atomic::Ordering::SeqCst);
        if config.as_ref().map(|_| version) != expected {
            return Ok(false);
        }
        *config = Some(value.to_string());
        self.config_version
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(true)
    }

    async fn get_config_value(&self) -> Result<Option<String>> {
        if self
            .fail_config_reads
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs("config read failed (mock)".into()));
        }
        let read = self.config_value.lock().unwrap().clone();
        self.apply_config_after_read();
        Ok(read)
    }

    async fn read_history(&self) -> Result<(Vec<crate::history::HistoryEntry>, Option<u64>)> {
        Ok(self.history.stored.lock().unwrap().clone())
    }
    async fn write_history(
        &self,
        entries: &[crate::history::HistoryEntry],
        expected: Option<u64>,
    ) -> Result<bool> {
        use std::sync::atomic::Ordering::SeqCst;
        self.history.writes.fetch_add(1, SeqCst);
        if self.history.fail.load(SeqCst) {
            return Err(crate::error::Error::Dcs(
                "injected history write failure".into(),
            ));
        }
        let mut stored = self.history.stored.lock().unwrap();
        if self
            .history
            .conflicts
            .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            stored.1 = Some(stored.1.unwrap_or(0) + 1);
            return Ok(false);
        }
        if stored.1 != expected {
            return Ok(false);
        }
        *stored = (entries.to_vec(), Some(stored.1.unwrap_or(0) + 1));
        Ok(true)
    }
    async fn write_cluster_timeline(
        &self,
        record: &TimelineRecord,
        expected: Option<u64>,
    ) -> Result<bool> {
        self.timeline_writes.lock().unwrap().push(record.clone());
        if self
            .fail_timeline_writes
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(crate::error::Error::Dcs(
                "injected timeline write failure".into(),
            ));
        }
        let mut stored = self.timeline.lock().unwrap();
        if stored.version() != expected {
            return Ok(false);
        }
        let version = stored.version().unwrap_or(0) + 1;
        *stored = ClusterTimeline::Record {
            record: record.clone(),
            version,
        };
        Ok(true)
    }

    fn ttl(&self) -> u64 {
        self.lock_ttl.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn loop_wait(&self) -> u64 {
        10
    }
    fn quorum_confirmed(&self) -> bool {
        self.quorum_confirmed
            .load(std::sync::atomic::Ordering::SeqCst)
    }
    fn set_lock_timing(&self, ttl: u64, _retry_timeout: u64) {
        self.lock_ttl
            .store(ttl.max(1), std::sync::atomic::Ordering::SeqCst);
    }
}

fn test_config(name: &str) -> Config {
    Config {
        name: name.to_string(),
        scope: "test-cluster".to_string(),
        namespace: "service".to_string(),
        loop_wait: 10,
        ttl: 30,
        retry_timeout: 10,
        postgresql: PostgresqlConfig {
            data_dir: PathBuf::from("/tmp/pg-ha-test-nonexist"),
            bin_dir: PathBuf::from("/usr/bin"),
            listen: "127.0.0.1".to_string(),
            port: 5432,
            superuser: ConnectionParams {
                username: "postgres".to_string(),
                password: None,
                dbname: "postgres".to_string(),
            },
            replication: ConnectionParams {
                username: "replicator".to_string(),
                password: None,
                dbname: "postgres".to_string(),
            },
            remove_data_directory_on_rewind_failure: false,
            tool_stall_timeout: 600,
            parameters: HashMap::new(),
        },
        restapi: RestApiConfig {
            listen: "127.0.0.1".to_string(),
            port: 8008,
            username: None,
            password: None,
            tls: None,
        },
        raft: RaftConfig {
            self_addr: "127.0.0.1:2380".to_string(),
            partner_addrs: vec!["127.0.0.2:2380".to_string()],
            data_dir: None,
            node_id: None,
            tls: None,
            allow_insecure_raft: true,
        },
        state_dir: Some(PathBuf::from("/tmp/pg-ha-test-nonexist-state")),
        proxy: ProxyConfig {
            rw_listen: "0.0.0.0".to_string(),
            rw_port: 6432,
            ro_listen: "0.0.0.0".to_string(),
            ro_port: 6433,
        },
        watchdog: WatchdogConfig::default(),
        tags: Tags::default(),
        bootstrap: None,
        shutdown: ShutdownConfig::default(),
        log_format: LogFormat::default(),
    }
}

fn running_member(name: &str, wal: u64) -> Member {
    Member {
        name: name.to_string(),
        conn_url: String::new(),
        api_url: String::new(),
        state: MemberState::Running,
        role: MemberRole::Replica,
        wal_position: Some(wal),
        timeline: Some(1),
        tags: Default::default(),
        version: None,
        rewind_check: false,
        lineage: Some(test_lineage(1)),
        watchdog_failed: false,
        node_id: None,
        quorum_settled: None,
        parameter_overrides: Vec::new(),
    }
}

/// Begin LSN the tests give timeline `t`.
fn tl_begin(t: u64) -> u64 {
    if t <= 1 { 0 } else { t * 0x1000 }
}

fn test_record(t: u64) -> TimelineRecord {
    TimelineRecord {
        timeline: t,
        begin: tl_begin(t),
        primary: String::new(),
        generation: 0,
        pending: None,
    }
}

fn rec(t: u64) -> ClusterTimeline {
    ClusterTimeline::Record {
        record: test_record(t),
        version: 1,
    }
}

/// Make timeline `t` the newest history in `dir`, with WAL on it.
fn put_history(dir: &std::path::Path, t: u64) {
    let wal = dir.join("pg_wal");
    std::fs::create_dir_all(&wal).unwrap();
    if t > 1 {
        let b = tl_begin(t);
        std::fs::write(
            wal.join(format!("{t:08X}.history")),
            format!(
                "{}\t{:X}/{:X}\tno recovery target specified\n",
                t - 1,
                b >> 32,
                b & 0xFFFF_FFFF
            ),
        )
        .unwrap();
    }
    std::fs::write(wal.join(format!("{t:08X}0000000000000001")), "").unwrap();
}

/// The server run `with_fake_running_pg` writes into postmaster.pid.
fn fake_run() -> String {
    format!("pid={} start=1793000000", std::process::id())
}

/// Evidence of a member on timeline `t` with WAL on it.
fn test_lineage(t: u64) -> crate::cluster::Lineage {
    crate::cluster::Lineage {
        timeline_begin: Some(tl_begin(t)),
        history: Some(crate::cluster::HistoryEvidence {
            timeline: t,
            begin: tl_begin(t),
            wal: true,
        }),
        postmaster_start: Some("run".into()),
        generation: 0,
    }
}

/// System identifier of the fake database `with_fake_running_pg` creates.
const FAKE_SYSTEM_IDENTIFIER: u64 = 7_000_000_000_000_000_001;
/// Write a `global/pg_control` that carries `sysid` (first 8 bytes, native
/// endian, like PostgreSQL's ControlFileData).
fn put_pg_control(data_dir: &std::path::Path, sysid: u64) {
    std::fs::create_dir_all(data_dir.join("global")).unwrap();
    let mut bytes = sysid.to_ne_bytes().to_vec();
    bytes.resize(64, 0);
    std::fs::write(data_dir.join("global").join("pg_control"), bytes).unwrap();
}
/// pg-ha's state directory for a fixture data directory: a sibling, so it is
/// never inside PGDATA.
fn state_of(data_dir: &std::path::Path) -> PathBuf {
    let mut name = data_dir.file_name().unwrap().to_os_string();
    name.push("-state");
    data_dir.with_file_name(name)
}
fn with_fake_running_pg(config: &Config, label: &str) -> (Postgresql, PathBuf) {
    let data_dir = std::env::temp_dir().join(format!("pg-ha-test-{label}-{}", std::process::id()));
    let _ = std::fs::create_dir_all(data_dir.join("pg_wal"));
    // postmaster.pid lines 1 and 3: PID (this process, so it is alive)
    // and start time; pg_wal holds one timeline-1 segment (D6 evidence).
    std::fs::write(
        data_dir.join("postmaster.pid"),
        format!(
            "{}\n{}\n1793000000\n5432\n",
            std::process::id(),
            data_dir.display()
        ),
    )
    .unwrap();
    std::fs::write(data_dir.join("pg_wal").join("000000010000000000000001"), "").unwrap();
    // A database: pg_control starts with the 8-byte system identifier.
    put_pg_control(&data_dir, FAKE_SYSTEM_IDENTIFIER);
    // pg-ha's own state directory for this fixture (see `state_of`).
    let _ = std::fs::remove_dir_all(state_of(&data_dir));
    std::fs::create_dir_all(state_of(&data_dir)).unwrap();
    let mut pg_config = config.postgresql.clone();
    pg_config.data_dir = data_dir.clone();
    let mut pg = Postgresql::new(pg_config);
    // Test seam: accept the fixture's own PID as a running PostgreSQL on
    // every platform. The PID written above is alive (passes `kill(pid,0)`)
    // but is not a "postgres" process, so the Linux `/proc` identity check
    // would otherwise reject it and collapse the tests. is_running() still
    // honours postmaster.pid, so tests that delete it read as not-running.
    pg.set_fake_running(true);
    (pg, data_dir)
}

// ─────────────────── Identity-driven decisions ───────────────────
// Each decision branch is driven by the recovery observation, never by
// the recorded role. The fake server listens on port 1, so no test can
// reach (or ALTER) a real local PostgreSQL.

fn identity_test_ha(
    name: &str,
    label: &str,
    dcs: Arc<MockDcs>,
    in_recovery: Option<bool>,
    standby_signal: bool,
) -> (Ha, PathBuf) {
    let (ha, data_dir, _cmd_tx) =
        identity_test_ha_with_cmd(name, label, dcs, in_recovery, standby_signal, None);
    (ha, data_dir)
}

/// A bin_dir that never exists, so no test can run a real PostgreSQL tool
/// even on a host with /usr/bin/pg_ctl.
fn no_bin_dir() -> PathBuf {
    let p = std::env::temp_dir().join(format!("pg-ha-no-bin-{}", std::process::id()));
    assert!(!p.exists(), "{} must not exist", p.display());
    p
}

/// Like `identity_test_ha`, but keeps the command sender and takes the
/// PostgreSQL bin_dir (None: `no_bin_dir()`).
fn identity_test_ha_with_cmd(
    name: &str,
    label: &str,
    dcs: Arc<MockDcs>,
    in_recovery: Option<bool>,
    standby_signal: bool,
    bin_dir: Option<PathBuf>,
) -> (Ha, PathBuf, CommandSender) {
    identity_test_ha_on_port(name, label, dcs, in_recovery, standby_signal, bin_dir, 1)
}

/// `identity_test_ha_with_cmd` with PostgreSQL at 127.0.0.1:`port`.
fn identity_test_ha_on_port(
    name: &str,
    label: &str,
    dcs: Arc<MockDcs>,
    in_recovery: Option<bool>,
    standby_signal: bool,
    bin_dir: Option<PathBuf>,
    port: u16,
) -> (Ha, PathBuf, CommandSender) {
    identity_test_ha_full(
        name,
        label,
        dcs,
        in_recovery,
        standby_signal,
        bin_dir,
        port,
        Tags::default(),
    )
}

/// `identity_test_ha_on_port` with this node's own configured tags.
#[allow(clippy::too_many_arguments)]
fn identity_test_ha_full(
    name: &str,
    label: &str,
    dcs: Arc<MockDcs>,
    in_recovery: Option<bool>,
    standby_signal: bool,
    bin_dir: Option<PathBuf>,
    port: u16,
    tags: Tags,
) -> (Ha, PathBuf, CommandSender) {
    let mut config = test_config(name);
    config.tags = tags;
    config.postgresql.port = port;
    config.postgresql.bin_dir = bin_dir.unwrap_or_else(no_bin_dir);
    let (pg, data_dir) = with_fake_running_pg(&config, label);
    config.postgresql.data_dir = data_dir.clone();
    config.state_dir = Some(state_of(&data_dir));
    let _ = std::fs::remove_file(data_dir.join("standby.signal"));
    if standby_signal {
        std::fs::write(data_dir.join("standby.signal"), "").unwrap();
    }
    let (mut ha, cmd_tx) = Ha::new(config, dcs, pg);
    ha.postgresql.set_observed_in_recovery(in_recovery);
    (ha, data_dir, cmd_tx)
}

/// Send one management command and run it, like the HA loop does.
async fn send_cmd(ha: &mut Ha, tx: &CommandSender, cmd: ManagementCommand) -> CommandResponse {
    let (reply_tx, mut reply_rx) = mpsc::channel(1);
    tx.send((cmd, reply_tx)).await.unwrap();
    ha.process_commands().await;
    reply_rx.recv().await.unwrap()
}

fn leader_cluster(leader: &str, other: &str) -> Cluster {
    Cluster {
        timeline: rec(1),
        leader: Some(Leader {
            name: leader.to_string(),
            version: 1,
        }),
        members: vec![running_member(leader, 100), running_member(other, 50)],
        ..Default::default()
    }
}

/// `leader_cluster` with the pause flag set: the lock holder keeps renewing
/// under pause (W1), so a cycle driven through `run_cycle_bounded` reaches the
/// decision after the renewal even when PostgreSQL cannot be observed.
fn paused_leader_cluster(leader: &str, other: &str) -> Cluster {
    let mut cluster = leader_cluster(leader, other);
    cluster.config = Some(crate::cluster::ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".to_string(), serde_json::json!(true))]),
    });
    cluster
}

fn lock_held_by(dcs: &MockDcs) -> Option<String> {
    dcs.leader_held_by.lock().unwrap().clone()
}

// ─────────────────── commands validate a fresh cluster ───────────────────

fn with_member_state(mut cluster: Cluster, name: &str, state: MemberState) -> Cluster {
    for m in cluster.members.iter_mut().filter(|m| m.name == name) {
        m.state = state.clone();
    }
    cluster
}

fn switchover_to(candidate: Option<&str>) -> ManagementCommand {
    ManagementCommand::Switchover {
        leader: Some("node1".into()),
        candidate: candidate.map(Into::into),
        scheduled_at: None,
    }
}

fn failover_to(candidate: &str) -> ManagementCommand {
    ManagementCommand::Failover {
        candidate: Some(candidate.into()),
    }
}

// ─────────────────── Standby config writer and sync cache (D7) ───────────────────

const SYNC_LINE: &str = "synchronous_standby_names = 'FIRST 1 (node2)'";

fn applied_sync() -> Option<String> {
    Some("FIRST 1 (node2)".to_string())
}

fn auto_conf(dir: &std::path::Path) -> String {
    std::fs::read_to_string(dir.join("postgresql.auto.conf")).unwrap_or_default()
}

fn preset_auto_conf(dir: &std::path::Path, upstream_host: &str) {
    std::fs::write(
        dir.join("postgresql.auto.conf"),
        format!("{SYNC_LINE}\nprimary_conninfo = 'host={upstream_host} port=5432'\n"),
    )
    .unwrap();
}

fn member_at(name: &str, conn_url: &str) -> Member {
    Member {
        conn_url: conn_url.to_string(),
        ..running_member(name, 50)
    }
}

// ─────────────────── the quorum executor seam ───────────────────

/// The sync-related inputs of one `quorum_executor_applies` probe.
fn probe_applies(
    ha: &mut Ha,
    mode: Option<SynchronousMode>,
    sync_state: Option<SyncState>,
) -> bool {
    ha.dynamic_config_state.apply_new_config(GlobalConfig {
        synchronous_mode: mode,
        ..Default::default()
    });
    ha.cluster.sync_state = sync_state;
    ha.quorum_executor_applies()
}

fn switchover_test_ha(
    label: &str,
    upstream_host: &str,
) -> (Ha, PathBuf, CommandSender, Arc<MockDcs>) {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) =
        identity_test_ha_with_cmd("node1", label, dcs.clone(), Some(false), false, None);
    preset_auto_conf(&dir, upstream_host);
    ha.is_leader = true;
    ha.applied_sync_standby_names = applied_sync();
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: Some(Leader {
            name: "node1".into(),
            version: 1,
        }),
        members: vec![
            member_at("node1", "host=node1 port=5432"),
            member_at("node2", "host=node2 port=5432"),
        ],
        ..Default::default()
    };
    (ha, dir, tx, dcs)
}

// ─────────────────── Demotion writes standby.signal first (D2, D3) ───────────────────

use crate::node_state::REWIND_CHECK_MARKER;

/// A data dir path that does not exist and is never created (M2: tests
/// never touch the shared `test_config` default).
fn missing_data_dir(label: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("pg-ha-test-missing-{label}-{}", std::process::id()));
    assert!(!p.exists(), "{} must not exist", p.display());
    p
}

fn marker(dir: &std::path::Path) -> Option<String> {
    std::fs::read_to_string(state_of(dir).join(REWIND_CHECK_MARKER)).ok()
}

/// Cluster where `leader` holds the lock and is reachable at
/// `host=<leader> port=5432` (`conn_url` overrides it).
fn cluster_led_by(leader: &str, conn_url: Option<&str>, other: &str) -> Cluster {
    let url = conn_url.map_or_else(|| format!("host={leader} port=5432"), str::to_string);
    Cluster {
        timeline: rec(1),
        leader: Some(Leader {
            name: leader.to_string(),
            version: 1,
        }),
        members: vec![
            Member {
                role: MemberRole::Primary,
                ..member_at(leader, &url)
            },
            running_member(other, 50),
        ],
        ..Default::default()
    }
}

fn assert_demoted_files(dir: &std::path::Path, ha: &Ha, reason: &str) {
    assert!(dir.join("standby.signal").is_file());
    let m = marker(dir).expect("rewind-check marker");
    assert!(m.contains(reason), "{m}");
    assert_eq!(ha.read_current_upstream(), None, "D3: conninfo removed");
    assert!(
        auto_conf(dir).contains(SYNC_LINE),
        "ALTER SYSTEM lines kept"
    );
}

// ─────────────────── Leader lease (R19, L5 time bound) ───────────────────

/// The lock holder with a lease taken now; the mock DCS reports the same
/// cluster (`run_cycle` reloads it).
fn lease_test_ha(label: &str, dcs: Arc<MockDcs>) -> (Ha, PathBuf) {
    dcs.set_cluster(leader_cluster("test_node", "node2"));
    let (mut ha, dir) = identity_test_ha("test_node", label, dcs, Some(false), false);
    preset_auto_conf(&dir, "old");
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;
    ha.extend_leader_lease(LeaseAnchor::now());
    (ha, dir)
}

fn assert_lease_fenced(dir: &std::path::Path, ha: &Ha) {
    assert_demoted_files(dir, ha, LEASE_EXPIRED_REASON);
    assert!(!ha.is_leader());
    assert!(ha.stop_pending, "no pg_ctl: the stop failed");
    assert_eq!(ha.leader_lease, None);
    assert_eq!(ha.postgresql().role(), &MemberRole::Replica);
}

async fn dcs_error_demotion(label: &str) -> (Ha, PathBuf, String) {
    let (mut ha, dir) = identity_test_ha(
        "node1",
        label,
        Arc::new(MockDcs::with_leader("node1")),
        Some(false),
        false,
    );
    preset_auto_conf(&dir, "old");
    ha.is_leader = true;
    let result = ha.handle_dcs_error().await;
    (ha, dir, format!("{result}"))
}

// ─────────────────── Start rule (D1) and upstream reconfiguration (D3) ───────────────────

use crate::postgresql::PgState;

/// Data directory with PG_VERSION, no postmaster.pid: PostgreSQL not
/// running. `bin_dir` None: `no_bin_dir()`. Port 1, so no test can reach
/// a real local PostgreSQL.
fn stopped_pg_test_ha(
    name: &str,
    label: &str,
    dcs: Arc<MockDcs>,
    bin_dir: Option<PathBuf>,
) -> (Ha, PathBuf, CommandSender) {
    let mut config = test_config(name);
    config.postgresql.port = 1;
    config.postgresql.bin_dir = bin_dir.unwrap_or_else(no_bin_dir);
    let data_dir = std::env::temp_dir().join(format!("pg-ha-test-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::write(data_dir.join("PG_VERSION"), "16\n").unwrap();
    put_pg_control(&data_dir, FAKE_SYSTEM_IDENTIFIER);
    let _ = std::fs::remove_dir_all(state_of(&data_dir));
    std::fs::create_dir_all(state_of(&data_dir)).unwrap();
    // Set before both Postgresql::new and Ha::new (Ha keeps its own copy).
    config.postgresql.data_dir = data_dir.clone();
    config.state_dir = Some(state_of(&data_dir));
    let mut pg = Postgresql::new(config.postgresql.clone());
    // Test seam: when a fake pg_ctl/pg_rewind later writes a postmaster.pid
    // with the (alive) test PID, is_running() must read it as a running
    // PostgreSQL on every platform — the Linux `/proc` identity check would
    // otherwise reject it. No pid file exists yet, so is_running() is still
    // false here; the seam only bypasses the identity check.
    pg.set_fake_running(true);
    let (ha, cmd_tx) = Ha::new(config, dcs, pg);
    assert!(!ha.postgresql().is_running());
    (ha, data_dir, cmd_tx)
}

/// Fake PostgreSQL tool directories (see `fake_pg_bin`).
#[derive(Debug, Clone, Copy)]
enum FakeBin {
    /// pg_controldata: `Database cluster state: in production`.
    ControldataInProduction,
    /// pg_controldata: `Database cluster state: shut down in recovery`.
    ControldataShutDownInRecovery,
    /// pg_controldata prints `<dir>/pg-ha-test.controldata`.
    ControldataFromFile,
    /// pg_ctl: `stop` succeeds and removes postmaster.pid; anything else
    /// fails at once. Only for tests that never call start().
    PgCtlStopOk,
    /// pg_rewind succeeds ("no rewind required"); psql answers `f`.
    RewindOk,
    /// pg_rewind fails with a WAL error; psql answers `f`.
    RewindFail,
    /// pg_rewind succeeds; psql answers `t` (source in recovery).
    SourceInRecovery,
    /// pg_rewind succeeds and leaves a postmaster.pid of the test process
    /// (pg_ctl -w timed out while the postmaster keeps starting); psql `f`.
    RewindOkThenRunning,
    /// psql answers `f` once per counter file, then fails (the source
    /// stopped during the local stop). The counter file is the
    /// `application_name=` value at the end of the conn_url. pg_rewind
    /// as `RewindOk`.
    SourceStopsAfterFirstProbe,
    /// pg_ctl stop: `-m fast` hangs (sleeps 30 s); `-m immediate`
    /// removes postmaster.pid and succeeds. Every stop mode is appended
    /// to `pg-ha-test.stop_modes` (see `stop_modes`).
    PgCtlFastStopHangs,
    /// pg_ctl stop: `-m fast` fails; `-m immediate` removes
    /// postmaster.pid and succeeds. Modes recorded.
    PgCtlFastStopFails,
    /// pg_ctl stop: every mode fails. Modes recorded.
    PgCtlStopFails,
    /// Pg_controldata prints the state in `pg-ha-test.state`; a
    /// `postgres --single` that dies when standby.signal / recovery.signal
    /// exists, otherwise sets the state to `shut down`; pg_rewind fails
    /// unless the state is clean (like the real one on a single-user
    /// failure). Every tool appends its name to `pg-ha-test.calls`.
    UncleanTarget,
    /// As `UncleanTarget`, but the single-user run fails (PANIC).
    UncleanTargetSingleUserFails,
    /// Pg_ctl records every invocation in
    /// `pg-ha-test.pg_ctl_calls` and succeeds (`promote -D <dir> -w`:
    /// `$3` is the data directory).
    PgCtlRecords,
    /// As `PgCtlRecords`, and `promote` creates `pg_wal/00000003.history`
    /// like a real promote of a timeline 2 standby (begin 0/3000).
    PgCtlPromotes,
    /// pg_ctl stop: the signal is "sent" (exit 0, mode recorded) but a
    /// frozen postmaster does nothing: `postmaster.pid` stays, unless
    /// `pg-ha-test.stop_works` exists (the postmaster runs again).
    PgCtlStopSilent,
    /// pg_ctl stop: the call itself never returns (sleeps 30 s).
    PgCtlStopSendHangs,
    /// pg_ctl stop: the postmaster answers (`stopping` on line 8 of
    /// `postmaster.pid`) and finishes 2.5 s later: a healthy slow stop.
    PgCtlStopSlowButAnswers,
    /// pg_ctl stop: the postmaster answers (`stopping` on line 8 of
    /// `postmaster.pid`) and never finishes (until the test removes the
    /// file): a stop that is answered and stuck.
    PgCtlStopAnswersNeverFinishes,
    /// pg_ctl for a restart: `stop -m fast` answers (`stopping`) and never
    /// finishes unless `pg-ha-test.fast_works` exists; other stops remove
    /// postmaster.pid. Modes recorded. `start` is recorded in
    /// `pg-ha-test.pg_ctl_calls`; it fails when `pg-ha-test.start_fails`
    /// exists, never returns when `pg-ha-test.start_hangs` exists (the
    /// postmaster is up by then), otherwise writes postmaster.pid.
    PgCtlRestartable,
    /// A standby with parameter requirements. `pg_controldata` prints
    /// `<dir>/pg-ha-test.controldata`; `postgres -C <name>` prints
    /// `<dir>/pg-ha-test.conf.<name>` (default 100); `pg_ctl start` fails
    /// with PostgreSQL's insufficient-parameter FATAL for the first line
    /// `<name> <value>` of `<dir>/pg-ha-test.need` that the command line
    /// does not carry as `-c <name>=<value>`, or whatever the line says
    /// when `<dir>/pg-ha-test.unsat` exists; `<dir>/pg-ha-test.other_fatal`
    /// makes it fail with an unrelated FATAL. Every `pg_ctl` call goes to
    /// `pg-ha-test.pg_ctl_calls`; `postgres` and `pg_rewind` calls to
    /// `pg-ha-test.calls`.
    ParameterStandby,
    /// pg_rewind fails (the source is a ready primary), so an enabled rebuild
    /// runs: `pg_basebackup -D <dir>` writes `PG_VERSION` and a
    /// `global/pg_control` with the system identifier bytes `BACKUPID` into
    /// the data directory, and lists this fixture's state
    /// directory (`<dir>-state`) into `pg-ha-test.state_at_basebackup`. pg_ctl succeeds without a server.
    BasebackupCopies,
}

/// pg_rewind --target-pgdata <dir> ...: $2 is the data directory.
const FAKE_REWIND_OK: &str =
    "touch \"$2/pg-ha-test.rewind_called\"\necho 'pg_rewind: no rewind required'\nexit 0\n";
const FAKE_PSQL_PRIMARY: &str = "echo f\nexit 0\n";

impl FakeBin {
    const ALL: [FakeBin; 23] = [
        FakeBin::ControldataInProduction,
        FakeBin::ControldataShutDownInRecovery,
        FakeBin::ControldataFromFile,
        FakeBin::PgCtlStopOk,
        FakeBin::RewindOk,
        FakeBin::RewindFail,
        FakeBin::SourceInRecovery,
        FakeBin::RewindOkThenRunning,
        FakeBin::SourceStopsAfterFirstProbe,
        FakeBin::PgCtlFastStopHangs,
        FakeBin::PgCtlFastStopFails,
        FakeBin::PgCtlStopFails,
        FakeBin::UncleanTarget,
        FakeBin::UncleanTargetSingleUserFails,
        FakeBin::PgCtlRecords,
        FakeBin::PgCtlPromotes,
        FakeBin::PgCtlStopSilent,
        FakeBin::PgCtlStopSendHangs,
        FakeBin::PgCtlStopSlowButAnswers,
        FakeBin::PgCtlStopAnswersNeverFinishes,
        FakeBin::PgCtlRestartable,
        FakeBin::ParameterStandby,
        FakeBin::BasebackupCopies,
    ];

    fn dir_name(self) -> &'static str {
        match self {
            FakeBin::ControldataInProduction => "controldata-in-production",
            FakeBin::ControldataShutDownInRecovery => "controldata-shut-down-in-recovery",
            FakeBin::ControldataFromFile => "controldata-from-file",
            FakeBin::PgCtlStopOk => "pg-ctl-stop-ok",
            FakeBin::RewindOk => "rewind-ok",
            FakeBin::RewindFail => "rewind-fail",
            FakeBin::SourceInRecovery => "source-in-recovery",
            FakeBin::RewindOkThenRunning => "rewind-ok-then-running",
            FakeBin::SourceStopsAfterFirstProbe => "source-stops-after-first-probe",
            FakeBin::PgCtlFastStopHangs => "pg-ctl-fast-stop-hangs",
            FakeBin::PgCtlFastStopFails => "pg-ctl-fast-stop-fails",
            FakeBin::PgCtlStopFails => "pg-ctl-stop-fails",
            FakeBin::UncleanTarget => "unclean-target",
            FakeBin::UncleanTargetSingleUserFails => "unclean-target-single-user-fails",
            FakeBin::PgCtlRecords => "pg-ctl-records",
            FakeBin::PgCtlPromotes => "pg-ctl-promotes",
            FakeBin::PgCtlStopSilent => "pg-ctl-stop-silent",
            FakeBin::PgCtlStopSendHangs => "pg-ctl-stop-send-hangs",
            FakeBin::PgCtlStopSlowButAnswers => "pg-ctl-stop-slow-but-answers",
            FakeBin::PgCtlStopAnswersNeverFinishes => "pg-ctl-stop-answers-never-finishes",
            FakeBin::PgCtlRestartable => "pg-ctl-restartable",
            FakeBin::ParameterStandby => "parameter-standby",
            FakeBin::BasebackupCopies => "basebackup-copies",
        }
    }

    /// (tool name, shell script body)
    fn scripts(self) -> Vec<(&'static str, &'static str)> {
        match self {
            FakeBin::ControldataInProduction => vec![(
                "pg_controldata",
                "echo 'Database cluster state:               in production'\n",
            )],
            FakeBin::ControldataShutDownInRecovery => vec![(
                "pg_controldata",
                "echo 'Database cluster state:               shut down in recovery'\n",
            )],
            // -D <dir>: $2 is the data directory.
            FakeBin::ControldataFromFile => {
                vec![("pg_controldata", "cat \"$2/pg-ha-test.controldata\"\n")]
            }
            // stop -D <dir> -m <mode> -w: $3 is the data directory.
            FakeBin::PgCtlStopOk => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\nrm -f \"$3/postmaster.pid\"\nexit 0\n",
            )],
            FakeBin::RewindOk => {
                vec![("pg_rewind", FAKE_REWIND_OK), ("psql", FAKE_PSQL_PRIMARY)]
            }
            FakeBin::RewindFail => vec![
                (
                    "pg_rewind",
                    "touch \"$2/pg-ha-test.rewind_called\"\necho 'pg_rewind: error: could not find previous WAL record at 0/3000060' >&2\nexit 1\n",
                ),
                ("psql", FAKE_PSQL_PRIMARY),
            ],
            FakeBin::SourceInRecovery => {
                vec![("pg_rewind", FAKE_REWIND_OK), ("psql", "echo t\nexit 0\n")]
            }
            FakeBin::RewindOkThenRunning => vec![
                (
                    "pg_rewind",
                    "touch \"$2/pg-ha-test.rewind_called\"\necho \"$PPID\" > \"$2/postmaster.pid\"\nexit 0\n",
                ),
                ("psql", FAKE_PSQL_PRIMARY),
            ],
            // -X -tAq -w -d <conn_url> -c ...: $5 is the conn_url.
            FakeBin::SourceStopsAfterFirstProbe => vec![
                ("pg_rewind", FAKE_REWIND_OK),
                (
                    "psql",
                    "m=\"${5##*application_name=}\"\n[ -e \"$m\" ] && exit 2\n: > \"$m\"\necho f\n",
                ),
            ],
            // stop -D <dir> -m <mode> -w: $3 is the data directory, $5 the mode.
            FakeBin::PgCtlFastStopHangs => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\necho \"$5\" >> \"$3/pg-ha-test.stop_modes\"\n[ \"$5\" = fast ] && exec sleep 30\nrm -f \"$3/postmaster.pid\"\nexit 0\n",
            )],
            FakeBin::PgCtlFastStopFails => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\necho \"$5\" >> \"$3/pg-ha-test.stop_modes\"\n[ \"$5\" = fast ] && exit 1\nrm -f \"$3/postmaster.pid\"\nexit 0\n",
            )],
            FakeBin::PgCtlStopFails => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\necho \"$5\" >> \"$3/pg-ha-test.stop_modes\"\nexit 1\n",
            )],
            FakeBin::UncleanTarget => unclean_target_scripts(FAKE_UNCLEAN_SINGLE_OK),
            FakeBin::UncleanTargetSingleUserFails => {
                unclean_target_scripts(FAKE_UNCLEAN_SINGLE_FAILS)
            }
            FakeBin::PgCtlRecords => vec![(
                "pg_ctl",
                "echo \"$*\" >> \"$3/pg-ha-test.pg_ctl_calls\"\nexit 0\n",
            )],
            FakeBin::PgCtlPromotes => vec![(
                "pg_ctl",
                "echo \"$*\" >> \"$3/pg-ha-test.pg_ctl_calls\"\n\
                     if [ \"$1\" = promote ]; then printf '2\\t0/3000\\tno recovery target specified\\n' > \"$3/pg_wal/00000003.history\"; fi\nexit 0\n",
            )],
            // stop -D <dir> -m <mode> -W: $3 is the data directory, $5 the mode.
            FakeBin::PgCtlStopSilent => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\necho \"$5\" >> \"$3/pg-ha-test.stop_modes\"\n[ -e \"$3/pg-ha-test.stop_works\" ] && rm -f \"$3/postmaster.pid\"\nexit 0\n",
            )],
            FakeBin::PgCtlStopSendHangs => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\necho \"$5\" >> \"$3/pg-ha-test.stop_modes\"\nexec sleep 30\n",
            )],
            FakeBin::PgCtlStopSlowButAnswers => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\necho \"$5\" >> \"$3/pg-ha-test.stop_modes\"\nprintf '%s\\n%s\\n1\\n5432\\n/tmp\\n*\\n1\\nstopping\\n' \"$PPID\" \"$3\" > \"$3/postmaster.pid\"\n(sleep 2.5; rm -f \"$3/postmaster.pid\") >/dev/null 2>&1 &\nexit 0\n",
            )],
            // start -D <dir> -l <log> -w / stop -D <dir> -m <mode> -W: $3 is the
            // data directory, $5 the stop mode.
            FakeBin::PgCtlRestartable => vec![(
                "pg_ctl",
                "d=\"$3\"\n\
                 pid() { printf '%s\\n%s\\n1\\n5432\\n/tmp\\n*\\n1\\n%s\\n' \"$PPID\" \"$d\" \"$1\" > \"$d/postmaster.pid\"; }\n\
                 case \"$1\" in\n\
                 stop) echo \"$5\" >> \"$d/pg-ha-test.stop_modes\"\n\
                   if [ \"$5\" = fast ] && [ ! -e \"$d/pg-ha-test.fast_works\" ]; then pid stopping; else rm -f \"$d/postmaster.pid\"; fi\n\
                   exit 0;;\n\
                 start) echo start >> \"$d/pg-ha-test.pg_ctl_calls\"\n\
                   [ -e \"$d/pg-ha-test.start_fails\" ] && exit 1\n\
                   [ -e \"$d/pg-ha-test.start_hangs_early\" ] && exec sleep 30\n\
                   pid ready\n\
                   [ -e \"$d/pg-ha-test.start_hangs\" ] && exec sleep 30\n\
                   exit 0;;\n\
                 esac\nexit 1\n",
            )],
            FakeBin::BasebackupCopies => vec![
                (
                    "pg_rewind",
                    "echo 'pg_rewind: error: could not find previous WAL record at 0/3000060' >&2\nexit 1\n",
                ),
                ("psql", FAKE_PSQL_PRIMARY),
                (
                    "pg_basebackup",
                    "d=\"$2\"\nls -A \"${d}-state\" > \"$d/pg-ha-test.state_at_basebackup\"\nmkdir -p \"$d/global\"\n\
                     echo 16 > \"$d/PG_VERSION\"\nprintf 'BACKUPID' > \"$d/global/pg_control\"\nexit 0\n",
                ),
                ("pg_ctl", "exit 0\n"),
            ],
            FakeBin::ParameterStandby => vec![
                ("pg_controldata", "cat \"$2/pg-ha-test.controldata\"\n"),
                (
                    "postgres",
                    "d=\"$4\"\necho \"postgres $*\" >> \"$d/pg-ha-test.calls\"\n\
                     [ \"$1\" = -C ] || exit 1\n\
                     if [ -e \"$d/pg-ha-test.conf.$2\" ]; then cat \"$d/pg-ha-test.conf.$2\"; else echo 100; fi\nexit 0\n",
                ),
                (
                    "pg_rewind",
                    "echo pg_rewind >> \"$2/pg-ha-test.calls\"\nexit 1\n",
                ),
                ("psql", FAKE_PSQL_PRIMARY),
                (
                    "pg_ctl",
                    "d=\"$3\"\nlog=\"$5\"\n[ \"$1\" = start ] || exit 1\n\
                     echo \"$*\" >> \"$d/pg-ha-test.pg_ctl_calls\"\n\
                     fail() { printf '2026-01-01 00:00:00 UTC [1] FATAL:  recovery aborted because of insufficient parameter settings\\n2026-01-01 00:00:00 UTC [1] DETAIL:  %s = 100 is a lower setting than on the primary server, where its value was %s.\\n' \"$1\" \"$2\" >> \"$log\"\n\
                       echo 'pg_ctl: could not start server' >&2; exit 1; }\n\
                     if [ -e \"$d/pg-ha-test.need\" ]; then\n\
                     while read -r name value; do\n\
                       case \"$*\" in\n\
                         *\"-c $name=$value\"*) [ -e \"$d/pg-ha-test.unsat\" ] && fail \"$name\" \"$value\";;\n\
                         *) fail \"$name\" \"$value\";;\n\
                       esac\n\
                     done < \"$d/pg-ha-test.need\"\nfi\n\
                     if [ -e \"$d/pg-ha-test.other_fatal\" ]; then echo 'FATAL:  could not map anonymous shared memory' >> \"$log\"; exit 1; fi\n\
                     printf '%s\\n%s\\n1\\n5432\\n/tmp\\n*\\n1\\nready\\n' \"$PPID\" \"$d\" > \"$d/postmaster.pid\"\nexit 0\n",
                ),
            ],
            FakeBin::PgCtlStopAnswersNeverFinishes => vec![(
                "pg_ctl",
                "[ \"$1\" = stop ] || exit 1\necho \"$5\" >> \"$3/pg-ha-test.stop_modes\"\nprintf '%s\\n%s\\n1\\n5432\\n/tmp\\n*\\n1\\nstopping\\n' \"$PPID\" \"$3\" > \"$3/postmaster.pid\"\n[ -e \"$3/pg-ha-test.stop_works\" ] && rm -f \"$3/postmaster.pid\"\nexit 0\n",
            )],
        }
    }
}

/// `postgres --single -F -D <dir> template1`: `$4` is the data directory.
/// Like the real server it dies when a signal file exists.
const FAKE_UNCLEAN_SINGLE_PREFIX: &str = "d=\"$4\"\necho \"postgres $*\" >> \"$d/pg-ha-test.calls\"\n\
         if [ -e \"$d/standby.signal\" ] || [ -e \"$d/recovery.signal\" ]; then\n\
         echo 'FATAL:  standby mode is not supported by single-user servers' >&2\nexit 1\nfi\n";
const FAKE_UNCLEAN_SINGLE_OK: &str = "echo 'shut down' > \"$d/pg-ha-test.state\"\nexit 0\n";
const FAKE_UNCLEAN_SINGLE_FAILS: &str =
    "echo 'PANIC:  could not locate a valid checkpoint record' >&2\nexit 1\n";

fn unclean_target_scripts(single_body: &'static str) -> Vec<(&'static str, &'static str)> {
    // The script text must be 'static: build it once per body.
    static OK: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    static FAILS: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let cell = if single_body == FAKE_UNCLEAN_SINGLE_OK {
        &OK
    } else {
        &FAILS
    };
    let postgres: &'static str = cell
        .get_or_init(|| format!("{FAKE_UNCLEAN_SINGLE_PREFIX}{single_body}"))
        .as_str();
    vec![
        // -D <dir>: $2 is the data directory.
        (
            "pg_controldata",
            "echo controldata >> \"$2/pg-ha-test.calls\"\n\
                 echo \"Database cluster state:               $(cat \"$2/pg-ha-test.state\")\"\n",
        ),
        ("postgres", postgres),
        // --target-pgdata <dir>: $2 is the data directory.
        (
            "pg_rewind",
            "echo pg_rewind >> \"$2/pg-ha-test.calls\"\ntouch \"$2/pg-ha-test.rewind_called\"\n\
                 case \"$(cat \"$2/pg-ha-test.state\")\" in\n\
                 'shut down'|'shut down in recovery') echo 'pg_rewind: no rewind required'; exit 0;;\nesac\n\
                 echo 'pg_rewind: error: postgres single-user mode in target cluster failed' >&2\nexit 1\n",
        ),
        ("psql", FAKE_PSQL_PRIMARY),
    ]
}

static FAKE_BINS: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

/// A bin_dir whose tools print fixed output. All scripts are written,
/// synced and closed once, before any test runs one (no ETXTBSY on Linux).
/// pg_ctl is faked only by `PgCtlStopOk` (stop only), so start() fails
/// at once.
fn fake_pg_bin(kind: FakeBin) -> PathBuf {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    let root = FAKE_BINS.get_or_init(|| {
        let root = std::env::temp_dir().join(format!("pg-ha-fakebin-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for kind in FakeBin::ALL {
            let dir = root.join(kind.dir_name());
            std::fs::create_dir_all(&dir).unwrap();
            for (tool, body) in kind.scripts() {
                let path = dir.join(tool);
                let mut file = std::fs::File::create(&path).unwrap();
                file.write_all(format!("#!/bin/sh\n{body}").as_bytes())
                    .unwrap();
                file.sync_all().unwrap();
                drop(file);
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
        }
        root
    });
    root.join(kind.dir_name())
}

fn assert_start_attempted(ha: &Ha, attempts: u32) {
    assert_eq!(ha.postgresql().state(), PgState::Starting, "start() called");
    assert_eq!(ha.start_fail_count, attempts);
}

fn assert_not_started(ha: &Ha) {
    assert_eq!(
        ha.postgresql().state(),
        PgState::Unknown,
        "start() not called"
    );
    assert_eq!(ha.start_fail_count, 0);
}

/// Start check: a standby (pg_control `in archive
/// recovery`) with `min_recovery` as its minimum recovery point and the
/// given files in pg_wal.
async fn start_fork_case(label: &str, min_recovery: &str, wal: &[(&str, &str)]) -> Option<String> {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        label,
        Arc::new(MockDcs::new()),
        Some(fake_pg_bin(FakeBin::ControldataFromFile)),
    );
    std::fs::write(
        dir.join("pg-ha-test.controldata"),
        format!(
            "Database cluster state:               in archive recovery\n\
                 Latest checkpoint's TimeLineID:       1\n\
                 Minimum recovery ending location:     {min_recovery}\n\
                 Min recovery ending loc's timeline:   1\n"
        ),
    )
    .unwrap();
    let wal_dir = dir.join("pg_wal");
    std::fs::create_dir_all(&wal_dir).unwrap();
    for (name, content) in wal {
        std::fs::write(wal_dir.join(name), content).unwrap();
    }
    let _ = ha.handle_postgres_not_running().await;
    assert!(dir.join("standby.signal").is_file());
    assert_start_attempted(&ha, 1);
    let m = marker(&dir);
    let _ = std::fs::remove_dir_all(&dir);
    m
}

const SEG8_TL1: (&str, &str) = ("000000010000000000000008", "");
const HIST2: (&str, &str) = (
    "00000002.history",
    "1\t0/8037260\tno recovery target specified\n",
);

// ─────────────────── /timeline and the marked-node election rule (D6) ───────────────────

fn member_with_tl(name: &str, wal: u64, tl: u64) -> Member {
    Member {
        timeline: Some(tl),
        lineage: Some(test_lineage(tl)),
        ..running_member(name, wal)
    }
}

fn marked_member(name: &str, wal: u64, tl: u64) -> Member {
    Member {
        rewind_check: true,
        ..member_with_tl(name, wal, tl)
    }
}

fn write_marker(dir: &std::path::Path) {
    crate::node_state::create_rewind_check_marker(&state_of(dir), "test").unwrap();
}

fn unlocked(members: Vec<Member>, timeline: Option<u64>) -> Cluster {
    Cluster {
        leader: None,
        members,
        timeline: timeline.map_or(ClusterTimeline::Absent, rec),
        ..Default::default()
    }
}

/// Cluster where `test_node` holds the lock and published `tl`.
fn self_led(tl: Option<u64>, recorded: Option<u64>) -> Cluster {
    Cluster {
        leader: Some(Leader {
            name: "test_node".to_string(),
            version: 1,
        }),
        members: vec![Member {
            timeline: tl,
            lineage: tl.map(test_lineage),
            ..running_member("test_node", 100)
        }],
        timeline: recorded.map_or(ClusterTimeline::Absent, rec),
        ..Default::default()
    }
}

fn follower_msg(result: &CycleResult) -> &str {
    match result {
        CycleResult::Follower(m) => m,
        other => panic!("expected Follower, got: {other}"),
    }
}

// ─────────── an invalid stored /config never means async ───────────

const OLD_BOOL_CONFIG: &str = r#"{"synchronous_mode": true}"#;

fn store_config(dcs: &MockDcs, raw: &str) {
    *dcs.config_value.lock().unwrap() = Some(raw.to_string());
}

/// A leader that would clear `synchronous_standby_names` if it believed in
/// async: a fake PostgreSQL records every query.
async fn leader_on_fake_pg(label: &str) -> (Ha, PathBuf, Arc<MockDcs>, fake_pg::FakePg) {
    let pg = fresh_primary_pg(&[("node2", "8192")]).await;
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        label,
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlRecords)),
        pg.port,
    );
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;
    (ha, dir, dcs, pg)
}

// ─────────── a failed /config read is never async ───────────
fn fail_config_reads(dcs: &MockDcs, fail: bool) {
    dcs.fail_config_reads
        .store(fail, std::sync::atomic::Ordering::SeqCst);
}

/// Counts ERROR events on the current thread (a current-thread test).
struct ErrorCounter(Arc<std::sync::atomic::AtomicUsize>);
impl tracing::Subscriber for ErrorCounter {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::ERROR {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

// ─────────────────── the pre-promote write ───────────────────
fn pg_ctl_calls(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("pg-ha-test.pg_ctl_calls"))
        .map(|s| s.lines().map(str::to_string).collect())
        .unwrap_or_default()
}
/// A standby holding the lock, about to promote, with `/sync` as given.
fn promoting_ha(
    label: &str,
    dcs: Arc<MockDcs>,
    mode: Option<SynchronousMode>,
    sync: Option<SyncState>,
) -> (Ha, PathBuf) {
    promoting_ha_with(label, dcs, mode, sync, FakeBin::PgCtlRecords, 1)
}
/// `promoting_ha` with the pg_ctl double and the PostgreSQL port chosen.
fn promoting_ha_with(
    label: &str,
    dcs: Arc<MockDcs>,
    mode: Option<SynchronousMode>,
    sync: Option<SyncState>,
    bin: FakeBin,
    port: u16,
) -> (Ha, PathBuf) {
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        label,
        dcs.clone(),
        Some(true),
        true,
        Some(fake_pg_bin(bin)),
        port,
    );
    put_history(&dir, 2);
    ha.dynamic_config_state.apply_new_config(GlobalConfig {
        synchronous_mode: mode,
        ..Default::default()
    });
    ha.cluster = self_led(Some(2), Some(2));
    ha.cluster.timeline = dcs.timeline_value();
    ha.cluster.sync_state = sync;
    (ha, dir)
}
/// The queries of the promote path, answered like a freshly promoted
/// primary on timeline 3 with `replicas` streaming.
async fn fresh_primary_pg(replicas: &[(&str, &str)]) -> fake_pg::FakePg {
    use fake_pg::Reply;
    let wal = "000000030000000000000001".to_string();
    fake_pg::FakePg::start(vec![
        (
            "pg_is_in_recovery",
            Reply::Rows(vec!["pg_is_in_recovery"], vec![vec!["f".into()]]),
        ),
        (
            "SELECT pg_walfile_name(",
            Reply::Rows(vec!["pg_walfile_name"], vec![vec![wal.clone()]]),
        ),
        (
            "pg_current_wal_lsn() - '0/0'",
            Reply::Rows(
                vec!["lsn", "pg_walfile_name"],
                vec![vec!["8192".into(), wal]],
            ),
        ),
        (
            "FROM pg_stat_replication",
            Reply::Rows(
                vec!["application_name", "lsn"],
                replicas
                    .iter()
                    .map(|(n, l)| vec![n.to_string(), l.to_string()])
                    .collect(),
            ),
        ),
        (
            "pg_current_wal_flush_lsn()",
            Reply::Rows(vec!["lsn"], vec![vec!["8192".into()]]),
        ),
        ("ALTER SYSTEM", Reply::Done("ALTER SYSTEM")),
    ])
    .await
}

fn some_pending() -> crate::cluster::PendingPromote {
    crate::cluster::PendingPromote {
        node: "test_node".into(),
        base_timeline: 9,
        base_begin: tl_begin(9),
        generation: 0,
        postmaster_start: None,
    }
}

// ─── /history ───

fn pending_failover() -> history_log::PendingHistory {
    history_log::PendingHistory {
        timestamp: 1_700_000_000,
        event_type: crate::history::HistoryEventType::Failover,
        old_leader: Some("node1".into()),
        reason: "automatic failover: the leader lock was free".into(),
        prev_timeline: None,
    }
}

fn history_writes(dcs: &MockDcs) -> usize {
    dcs.history.writes.load(std::sync::atomic::Ordering::SeqCst)
}

fn stored_history(dcs: &MockDcs) -> Vec<crate::history::HistoryEntry> {
    dcs.history.stored.lock().unwrap().0.clone()
}

fn generation_record(t: u64, generation: u64) -> ClusterTimeline {
    ClusterTimeline::Record {
        record: TimelineRecord {
            generation,
            ..test_record(t)
        },
        version: 1,
    }
}

// ─────────────────── Watchdog (W2) ───────────────────

/// `required` with a device that does not exist (any platform).
fn require_missing_watchdog(ha: &mut Ha) {
    ha.watchdog = crate::watchdog::Watchdog::new(WatchdogConfig {
        mode: WatchdogMode::Required,
        device: "/nonexistent/pg-ha-test-watchdog".into(),
        safety_margin: 5,
    });
}

// ─────────────────── Member tags are published (touch_member) ───────────────────

/// Every tag set to a non-default value, so a missing or ignored key shows.
fn all_non_default_tags() -> Tags {
    Tags {
        nofailover: true,
        noloadbalance: true,
        noclone: true,
        nosync: true,
        nostream: true,
        clonefrom: true,
        replicatefrom: Some("node9".to_string()),
        failover_priority: 0,
        sync_priority: 7,
    }
}

/// The record `touch_member` publishes for a node configured with `tags`,
/// read back the way a peer reads it from the DCS.
async fn published_member(name: &str, label: &str, tags: Tags) -> Member {
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir, _tx) =
        identity_test_ha_full(name, label, dcs.clone(), Some(true), true, None, 1, tags);
    ha.touch_member().await.unwrap();
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    serde_json::from_value(data).unwrap()
}

/// A running peer on the latest timeline with `wal`, whose tags are the
/// ones `touch_member` published for `tags` (not a hand-written literal).
async fn published_peer(name: &str, label: &str, tags: Tags, wal: u64) -> Member {
    let published = published_member(name, label, tags).await;
    let mut peer = running_member(name, wal);
    peer.tags = published.tags;
    peer
}

fn follower_msg_or_empty(result: &CycleResult) -> &str {
    match result {
        CycleResult::Follower(m) => m,
        _ => "",
    }
}

/// The candidate node itself must honour its own config, not just peers.
async fn assert_self_candidate_does_not_promote(tags: Tags, label: &str) {
    let dcs = Arc::new(MockDcs::new().with_timeline(1));
    let (mut ha, dir, _tx) =
        identity_test_ha_full("node1", label, dcs.clone(), Some(true), true, None, 1, tags);
    ha.cluster = Cluster {
        failover: Some(Failover {
            leader: Some("node2".into()),
            candidate: Some("node1".into()),
            scheduled_at: None,
        }),
        ..unlocked(
            vec![
                member_with_tl("node1", 900, 1),
                member_with_tl("node2", 800, 1),
            ],
            Some(1),
        )
    };

    let result = ha.process_unhealthy_cluster().await;

    assert!(!ha.is_leader(), "{result}");
    assert_eq!(lock_held_by(&dcs), None, "{result}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Leader `node1` (this Ha) with a published-tags `node2` as the target.
async fn candidate_validation_ha(
    label: &str,
    tags: Tags,
) -> (Ha, PathBuf, CommandSender, Arc<MockDcs>) {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, tx) = identity_test_ha_full(
        "node1",
        label,
        dcs.clone(),
        Some(false),
        false,
        None,
        1,
        Tags::default(),
    );
    ha.is_leader = true;
    let peer = published_peer("node2", &format!("{label}-peer"), tags, 100).await;
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: Some(Leader {
            name: "node1".into(),
            version: 1,
        }),
        members: vec![running_member("node1", 100), peer],
        ..Default::default()
    };
    (ha, dir, tx, dcs)
}

fn replicas_at(lsn: u64, names: &[&str]) -> crate::postgresql::ReplicationSnapshot {
    crate::postgresql::ReplicationSnapshot {
        primary_flush_lsn: lsn,
        replicas: names
            .iter()
            .map(|n| crate::postgresql::ReplicaRow {
                application_name: n.to_string(),
                flush_lsn: lsn,
            })
            .collect(),
    }
}

fn candidate_cluster(candidate: Member) -> Cluster {
    Cluster {
        leader: None,
        timeline: rec(2),
        failover: Some(Failover {
            leader: Some("node1".into()),
            candidate: Some("node3".into()),
            scheduled_at: None,
        }),
        members: vec![member_with_tl("node2", 500, 2), candidate],
        ..Default::default()
    }
}

/// Switchover with no candidate: `{leader, candidate: null}`. The former
/// leader comes back as a standby at the cluster timeline (its rewind-check
/// marker does not keep it out) and with the highest WAL.
fn nocandidate_switchover(former: Member, other: Member) -> Cluster {
    Cluster {
        leader: None,
        timeline: rec(3),
        failover: Some(Failover {
            leader: Some("node1".into()),
            candidate: None,
            scheduled_at: None,
        }),
        members: vec![former, other],
        ..Default::default()
    }
}

const MARKED_CANDIDATE_MSG: &str =
    "Candidate 'node2' has a rewind-check marker (not yet verified with pg_rewind)";

// ─────────────────── Rewind check (D4) and rewind failure hold (D5) ───────────────────

use crate::node_state::REWIND_HOLD_FILE;

const HOLD_RESULT: &str =
    "PostgreSQL stopped after a pg_rewind failure; operator action required (see the ERROR log)";

fn rewind_called(dir: &std::path::Path) -> bool {
    dir.join("pg-ha-test.rewind_called").exists()
}

fn put_marker(dir: &std::path::Path) {
    crate::node_state::create_rewind_check_marker(&state_of(dir), "test").unwrap();
}

fn put_signal(dir: &std::path::Path) {
    std::fs::write(dir.join("standby.signal"), "").unwrap();
}

fn put_hold(dir: &std::path::Path) {
    crate::node_state::write_rewind_hold(&state_of(dir), "pg_rewind", "pg_rewind: error: test")
        .unwrap();
}

/// node1 holds the lock and is a running primary at host=node1; node2 runs.
fn ready_cluster() -> Cluster {
    cluster_led_by("node1", None, "node2")
}

fn is_error_starting(result: &CycleResult, prefix: &str) -> bool {
    matches!(result, CycleResult::Error(m) if m.starts_with(prefix))
}

fn follower_containing(result: &CycleResult, text: &str) -> bool {
    matches!(result, CycleResult::Follower(m) if m.contains(text))
}

/// Stopped node2 with standby.signal and the marker, node1 ready.
fn rewind_test_ha(label: &str, kind: FakeBin) -> (Ha, PathBuf, CommandSender) {
    let (mut ha, dir, tx) = stopped_pg_test_ha(
        "node2",
        label,
        Arc::new(MockDcs::with_leader("node1")),
        Some(fake_pg_bin(kind)),
    );
    put_signal(&dir);
    put_marker(&dir);
    ha.cluster = ready_cluster();
    (ha, dir, tx)
}

// ─────────────────── clean shutdown before pg_rewind ───────────────────

fn rewind_fake_calls(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("pg-ha-test.calls"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn rewind_single_user_cmd(dir: &std::path::Path) -> String {
    format!("postgres --single -F -D {} template1", dir.display())
}

/// Stopped node2 with standby.signal, the marker, node1 ready, and a
/// pg_control state for the fake tools.
fn unclean_target_ha(label: &str, kind: FakeBin, state: &str) -> (Ha, PathBuf, CommandSender) {
    let (ha, dir, tx) = rewind_test_ha(label, kind);
    std::fs::write(dir.join("pg-ha-test.state"), state).unwrap();
    (ha, dir, tx)
}

// ─────────────────── Graceful shutdown bounded by the lease ───────────────────

/// The lock holder (observed primary, lease taken now) with PostgreSQL at
/// 127.0.0.1:`port` and the given fake bin_dir (None: `no_bin_dir()`).
fn shutdown_test_ha(
    label: &str,
    dcs: Arc<MockDcs>,
    bin: Option<FakeBin>,
    port: u16,
) -> (Ha, PathBuf, CommandSender) {
    dcs.set_cluster(leader_cluster("test_node", "node2"));
    let (mut ha, dir, tx) = identity_test_ha_on_port(
        "test_node",
        label,
        dcs,
        Some(false),
        false,
        bin.map(fake_pg_bin),
        port,
    );
    let _ = std::fs::remove_file(dir.join(STOP_MODES));
    preset_auto_conf(&dir, "old");
    ha.cluster = leader_cluster("test_node", "node2");
    ha.is_leader = true;
    ha.postgresql.set_role(MemberRole::Primary);
    ha.extend_leader_lease(LeaseAnchor::now());
    (ha, dir, tx)
}

const STOP_MODES: &str = "pg-ha-test.stop_modes";

/// The `-m` modes the fake pg_ctl was called with, in order.
fn stop_modes(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(dir.join(STOP_MODES))
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

/// A port that accepts connections and never answers, so CHECKPOINT
/// (tokio_postgres::connect has no timeout) never returns.
async fn silent_pg_port() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    port
}

/// A PostgreSQL stand-in on a local port: every connection is dropped at
/// once while `answering` is false (a glitch), and once it is true the
/// server completes the startup and answers every simple query with one
/// text row starting with `f` (so `pg_is_in_recovery()` is false).
async fn flaky_pg_port() -> (u16, Arc<std::sync::atomic::AtomicBool>) {
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut m = vec![tag];
        m.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
        m.extend_from_slice(body);
        m
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let answering = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = answering.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            if !flag.load(Ordering::SeqCst) {
                continue; // dropped
            }
            tokio::spawn(async move {
                let mut head = [0u8; 8];
                if stream.read_exact(&mut head).await.is_err() {
                    return;
                }
                let mut rest = u32::from_be_bytes(head[..4].try_into().unwrap()) as usize - 8;
                if head[4..] == [0x04, 0xd2, 0x16, 0x2f] {
                    // SSLRequest: refuse, the startup message follows.
                    stream.write_all(b"N").await.unwrap();
                    let mut len = [0u8; 4];
                    if stream.read_exact(&mut len).await.is_err() {
                        return;
                    }
                    rest = u32::from_be_bytes(len) as usize - 4;
                }
                let mut startup = vec![0u8; rest];
                if stream.read_exact(&mut startup).await.is_err() {
                    return;
                }
                let mut out = msg(b'R', &0u32.to_be_bytes());
                out.extend(msg(b'Z', b"I"));
                stream.write_all(&out).await.unwrap();
                loop {
                    let mut tag = [0u8; 1];
                    if stream.read_exact(&mut tag).await.is_err() || tag[0] == b'X' {
                        return;
                    }
                    let mut len = [0u8; 4];
                    stream.read_exact(&mut len).await.unwrap();
                    let mut body = vec![0u8; u32::from_be_bytes(len) as usize - 4];
                    stream.read_exact(&mut body).await.unwrap();
                    // Two text columns: `pg_is_in_recovery()` reads the first,
                    // the WAL status query reads both.
                    let mut desc = 2u16.to_be_bytes().to_vec();
                    for name in [&b"a\0"[..], &b"b\0"[..]] {
                        desc.extend_from_slice(name);
                        desc.extend_from_slice(&[
                            0, 0, 0, 0, 0, 0, 0, 0, 0, 25, 255, 255, 255, 255, 255, 255, 0, 0,
                        ]);
                    }
                    let mut row = 2u16.to_be_bytes().to_vec();
                    for v in [&b"f"[..], &b"000000010000000000000001"[..]] {
                        row.extend_from_slice(&(v.len() as u32).to_be_bytes());
                        row.extend_from_slice(v);
                    }
                    let mut out = msg(b'T', &desc);
                    out.extend(msg(b'D', &row));
                    out.extend(msg(b'C', b"SELECT 1\0"));
                    out.extend(msg(b'Z', b"I"));
                    stream.write_all(&out).await.unwrap();
                }
            });
        }
    });
    (port, answering)
}

fn pid_file_exists(dir: &std::path::Path) -> bool {
    dir.join("postmaster.pid").exists()
}

/// The shutdown state `begin_shutdown` sets, for tests that start at the
/// stop (`stop_observed_postgres_for_shutdown` keeps the preset
/// observation; the fake server on port 1 cannot answer one).
fn mark_shutting_down(ha: &mut Ha) {
    ha.shutting_down = true;
    ha.postgresql.block_starts();
}

// ─────────────────── Source-order checks for the stop paths ───────────────────
// Stops fail in tests (no pg_ctl), so file assertions alone cannot show
// that the standby config was written before the stop. These pin it.

/// Production part of a source file (before the first `#[cfg(test)]`).
fn production(src: &str) -> &str {
    src.split("#[cfg(test)]").next().unwrap_or(src)
}

/// From the first `start` to the earliest of `ends` after it (or the end
/// of the production part).
fn section<'a>(src: &'a str, start: &str, ends: &[&str]) -> &'a str {
    let src = production(src);
    let from = src
        .find(start)
        .unwrap_or_else(|| panic!("`{start}` not found"));
    let rest = &src[from + start.len()..];
    let len = ends
        .iter()
        .filter_map(|e| rest.find(e))
        .min()
        .unwrap_or(rest.len());
    &src[from..from + start.len() + len]
}

/// A method body: up to the next method of any visibility.
fn body<'a>(src: &'a str, start: &str) -> &'a str {
    const METHOD_STARTS: [&str; 8] = [
        "\n    fn ",
        "\n    async fn ",
        "\n    pub fn ",
        "\n    pub async fn ",
        "\n    pub(super) fn ",
        "\n    pub(super) async fn ",
        "\n    pub(crate) fn ",
        "\n    pub(crate) async fn ",
    ];
    section(src, start, &METHOD_STARTS)
}

fn assert_before(text: &str, first: &str, second: &str, what: &str) {
    let a = text
        .find(first)
        .unwrap_or_else(|| panic!("{what}: no `{first}`"));
    let b = text
        .find(second)
        .unwrap_or_else(|| panic!("{what}: no `{second}`"));
    assert!(a < b, "{what}: `{first}` must come before `{second}`");
}

const DIRECT_STOP: &str = ".postgresql.stop(";
