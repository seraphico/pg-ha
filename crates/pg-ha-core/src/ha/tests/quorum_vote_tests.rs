use super::*;
use crate::cluster::SyncKind;
use crate::ha::vote::VoteGate;
use crate::live_wal::LiveWalProbe;
use crate::postgresql::WalStatus;
use crate::quorum::WalPosition;
use crate::quorum::round::{PeerProbeError, PeerTarget, PeerWalProbe};
use std::time::Duration;

/// The candidate's own live reading.
struct FakeLocal(std::result::Result<WalStatus, String>);

#[async_trait::async_trait]
impl LiveWalProbe for FakeLocal {
    async fn probe(&self) -> Result<WalStatus> {
        self.0.clone().map_err(crate::error::Error::Postgres)
    }
}

/// The candidate's own live reading, after a delay.
struct SlowLocal(Duration, std::result::Result<WalStatus, String>);

#[async_trait::async_trait]
impl LiveWalProbe for SlowLocal {
    async fn probe(&self) -> Result<WalStatus> {
        tokio::time::sleep(self.0).await;
        self.1.clone().map_err(crate::error::Error::Postgres)
    }
}

fn slow_local(delay: Duration, lsn: u64) -> Arc<dyn LiveWalProbe> {
    Arc::new(SlowLocal(
        delay,
        Ok(WalStatus {
            timeline: Some(1),
            wal_position: lsn,
            in_recovery: true,
        }),
    ))
}

/// Panics if the election touches the own-WAL probe.
struct PanicLocal;

#[async_trait::async_trait]
impl LiveWalProbe for PanicLocal {
    async fn probe(&self) -> Result<WalStatus> {
        panic!("local WAL probe must not be called");
    }
}

fn local(timeline: Option<u64>, lsn: u64) -> Arc<dyn LiveWalProbe> {
    Arc::new(FakeLocal(Ok(WalStatus {
        timeline,
        wal_position: lsn,
        in_recovery: true,
    })))
}

/// Scripted peers. Records every call (name and URL) and whether the
/// leader lock was already held when the call happened.
struct FakePeers {
    answers: HashMap<String, std::result::Result<WalPosition, PeerProbeError>>,
    delay: Duration,
    calls: Mutex<Vec<(String, String)>>,
    lock_held_at_call: Mutex<Vec<bool>>,
    dcs: Option<Arc<MockDcs>>,
}

impl FakePeers {
    fn new() -> Self {
        Self {
            answers: HashMap::new(),
            delay: Duration::ZERO,
            calls: Mutex::new(Vec::new()),
            lock_held_at_call: Mutex::new(Vec::new()),
            dcs: None,
        }
    }
    fn ok(mut self, name: &str, timeline: u64, lsn: u64) -> Self {
        self.answers
            .insert(name.into(), Ok(peer_pos(name, timeline, lsn, true)));
        self
    }
    fn primary(mut self, name: &str, timeline: u64, lsn: u64) -> Self {
        self.answers
            .insert(name.into(), Ok(peer_pos(name, timeline, lsn, false)));
        self
    }
    fn err(mut self, name: &str, e: PeerProbeError) -> Self {
        self.answers.insert(name.into(), Err(e));
        self
    }
    fn delay(mut self, d: Duration) -> Self {
        self.delay = d;
        self
    }
    fn watching(mut self, dcs: &Arc<MockDcs>) -> Self {
        self.dcs = Some(dcs.clone());
        self
    }
    fn call_count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

fn peer_pos(name: &str, timeline: u64, lsn: u64, in_recovery: bool) -> WalPosition {
    WalPosition {
        name: name.into(),
        in_recovery,
        timeline,
        lsn,
    }
}

#[async_trait::async_trait]
impl PeerWalProbe for FakePeers {
    async fn read(&self, target: &PeerTarget) -> std::result::Result<WalPosition, PeerProbeError> {
        self.calls
            .lock()
            .unwrap()
            .push((target.name.clone(), target.api_url.clone()));
        if let Some(dcs) = &self.dcs {
            self.lock_held_at_call
                .lock()
                .unwrap()
                .push(lock_held_by(dcs).is_some());
        }
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        self.answers
            .get(&target.name)
            .cloned()
            .unwrap_or(Err(PeerProbeError::Timeout))
    }
}

/// Panics on any call.
struct PanicPeers;

#[async_trait::async_trait]
impl PeerWalProbe for PanicPeers {
    async fn read(&self, _target: &PeerTarget) -> std::result::Result<WalPosition, PeerProbeError> {
        panic!("peer probe must not be called");
    }
}

fn member_at(name: &str, wal: u64) -> Member {
    Member {
        api_url: format!("http://{name}:8008"),
        ..running_member(name, wal)
    }
}

struct Setup {
    kind: SyncKind,
    sync_on: bool,
    /// Overrides `sync_on` when set.
    mode: Option<SynchronousMode>,
    /// The `/sync` voter list.
    voters: &'static str,
    designated: bool,
    members: Vec<Member>,
    quorum: u32,
    max_lag: Option<u64>,
}

impl Setup {
    /// Voters test_node, node2, node3; this node is test_node.
    fn quorum() -> Self {
        Self {
            kind: SyncKind::Quorum,
            sync_on: true,
            mode: None,
            voters: "test_node,node2,node3",
            designated: false,
            members: vec![
                member_at("test_node", 100),
                member_at("node2", 50),
                member_at("node3", 50),
            ],
            quorum: 1,
            max_lag: None,
        }
    }
}

fn build(
    label: &str,
    setup: Setup,
    dcs: &Arc<MockDcs>,
    local_probe: Arc<dyn LiveWalProbe>,
    peers: Option<Arc<dyn PeerWalProbe>>,
) -> (Ha, PathBuf) {
    build_on_port(label, setup, dcs, local_probe, peers, 1)
}
/// `build` with this node's PostgreSQL at 127.0.0.1:`port`.
fn build_on_port(
    label: &str,
    setup: Setup,
    dcs: &Arc<MockDcs>,
    local_probe: Arc<dyn LiveWalProbe>,
    peers: Option<Arc<dyn PeerWalProbe>>,
    port: u16,
) -> (Ha, PathBuf) {
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        label,
        dcs.clone(),
        Some(true),
        true,
        None,
        port,
    );
    ha.set_local_wal_probe(local_probe);
    if let Some(p) = peers {
        ha.set_peer_probe(p);
    }
    ha.dynamic_config_state.apply_new_config(GlobalConfig {
        synchronous_mode: Some(setup.mode.unwrap_or(if setup.sync_on {
            SynchronousMode::Quorum
        } else {
            SynchronousMode::Async
        })),
        maximum_lag_on_failover: setup.max_lag,
        ..Default::default()
    });
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: None,
        members: setup.members,
        sync_state: Some(SyncState {
            leader: "old".into(),
            sync_standby: Some(setup.voters.into()),
            quorum: setup.quorum,
            kind: setup.kind,
        }),
        failover: setup.designated.then(|| Failover {
            leader: Some("old".into()),
            candidate: Some("test_node".into()),
            scheduled_at: None,
        }),
        ..Default::default()
    };
    (ha, dir)
}

fn refused(result: &CycleResult) -> &str {
    match result {
        CycleResult::Follower(m) if m.starts_with("quorum vote refused") => m,
        other => panic!("expected a quorum vote refusal, got: {other}"),
    }
}

/// Timeline prefix rule through the live vote: a voter on an ancestor
/// timeline at or below its switchpoint counts only when this node's
/// own history file says so, and the rule fails closed without it.
#[tokio::test]
async fn the_vote_counts_a_prefix_voter_only_from_the_own_history_file() {
    for (label, file, peer_lsn, pass) in [
        ("prefix-ok", true, 0x2000u64, true),
        ("prefix-past-switchpoint", true, 0x2001, false),
        ("prefix-no-file", false, 0x2000, false),
    ] {
        let dcs = Arc::new(MockDcs::new());
        let setup = Setup {
            members: vec![
                Member {
                    api_url: "http://test_node:8008".into(),
                    ..member_with_tl("test_node", 0x3100, 3)
                },
                member_at("node2", 0x2000),
                member_at("node3", 0x2000),
            ],
            ..Setup::quorum()
        };
        let (mut ha, dir) = build(
            label,
            setup,
            &dcs,
            local(Some(3), 0x3100),
            Some(Arc::new(FakePeers::new().ok("node2", 2, peer_lsn))),
        );
        ha.cluster.timeline = rec(3);
        if file {
            let wal = dir.join("pg_wal");
            std::fs::create_dir_all(&wal).unwrap();
            std::fs::write(
                        wal.join("00000003.history"),
                        "1\t0/1000\tno recovery target specified\n2\t0/2000\tno recovery target specified\n",
                    )
                    .unwrap();
        }
        let gate = ha.quorum_vote().await;
        if pass {
            assert_eq!(gate, VoteGate::Pass, "{label}");
        } else {
            assert!(
                matches!(&gate, VoteGate::Refuse(m) if m.contains("InsufficientVotes")),
                "{label}: {gate:?}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
/// A refused vote returns early, and the node must still
/// refresh its member record, else its record expires and peers stop
/// counting it as a voter.
#[tokio::test]
async fn a_refused_vote_refreshes_the_member_record() {
    // q = |V| logs the stall ERROR; see the note in
    // `two_consecutive_refused_votes_make_the_snapshot_stuck`.
    let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(ErrorCounter(errors));
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        voters: "test_node,node2",
        quorum: 2,
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(
        "vote-refused-touch",
        setup,
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(FakePeers::new().ok("node2", 1, 50))),
    );
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("InsufficientVotes"), "{result}");
    assert_eq!(dcs.touch_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A standby that is not the healthiest node only waits, and
/// still refreshes its member record.
#[tokio::test]
async fn a_not_healthiest_cycle_refreshes_the_member_record() {
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        members: vec![
            member_at("test_node", 100),
            member_at("node2", 500),
            member_at("node3", 50),
        ],
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(
        "not-healthiest-touch",
        setup,
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(PanicPeers)),
    );
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        matches!(&result, CycleResult::Follower(m) if m.contains("not the healthiest")),
        "{result}"
    );
    assert_eq!(dcs.touch_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&dir);
}
/// One refused vote is not a stall; two in a row are, and the
/// snapshot the REST API serves says so.
#[tokio::test]
async fn two_consecutive_refused_votes_make_the_snapshot_stuck() {
    // The second refusal logs the stall ERROR; a thread-local
    // subscriber keeps the shared callsite registered for the tests
    // that count it.
    let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(ErrorCounter(errors));
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        voters: "test_node,node2",
        quorum: 2,
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(
        "vote-stuck",
        setup,
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(FakePeers::new().ok("node2", 1, 50))),
    );
    assert!(!ha.api_snapshot().leaderless_stuck);
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("InsufficientVotes"), "{result}");
    let snap = ha.api_snapshot();
    assert!(!snap.election_stalled && !snap.leaderless_stuck);
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("InsufficientVotes"), "{result}");
    let snap = ha.api_snapshot();
    assert!(snap.election_stalled && snap.leaderless_stuck);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A refusal that waiting fixes (a writable primary answered)
/// never counts toward the stall.
#[tokio::test]
async fn a_refusal_that_waiting_fixes_never_stalls() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = build(
        "vote-primary-alive",
        Setup::quorum(),
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(FakePeers::new().primary("node2", 1, 90))),
    );
    for _ in 0..3 {
        let result = ha.process_unhealthy_cluster().await;
        assert!(refused(&result).contains("PrimaryAlive"), "{result}");
    }
    let snap = ha.api_snapshot();
    assert!(!snap.election_stalled && !snap.leaderless_stuck);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A standby that is not the healthiest node only gets the
/// time rule (it casts no vote), and a leader clears it.
#[tokio::test]
async fn a_waiting_standby_is_stuck_only_after_a_leaderless_ttl() {
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        members: vec![
            member_at("test_node", 100),
            member_at("node2", 500),
            member_at("node3", 50),
        ],
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(
        "waiting-stuck",
        setup,
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(PanicPeers)),
    );
    let ttl = std::time::Duration::from_secs(ha.dcs.ttl());
    let now = std::time::Instant::now();
    ha.stuck
        .observe_leader(now - ttl + std::time::Duration::from_secs(5), false);
    let _ = ha.process_unhealthy_cluster().await;
    let snap = ha.api_snapshot();
    assert!(!snap.election_stalled && !snap.leaderless_stuck);
    // The same cluster, leaderless since a whole ttl ago.
    ha.stuck.observe_leader(now - ttl, true);
    ha.stuck.observe_leader(now - ttl, false);
    assert!(ha.api_snapshot().leaderless_stuck);
    assert!(!ha.api_snapshot().election_stalled);
    ha.stuck.observe_leader(now, true);
    assert!(!ha.api_snapshot().leaderless_stuck);
    let _ = std::fs::remove_dir_all(&dir);
}
/// Run_cycle feeds the tracker: a DCS that cannot be read for a
/// whole ttl is stuck, one failed read is not, a good read ends it.
#[tokio::test]
async fn run_cycle_reports_an_unreadable_dcs_only_after_a_ttl() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = build(
        "unreadable-stuck",
        Setup::quorum(),
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(PanicPeers)),
    );
    dcs.fail_cluster_reads
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let _ = ha.run_cycle().await;
    assert!(!ha.api_snapshot().leaderless_stuck, "one failed read");
    let ttl = std::time::Duration::from_secs(ha.dcs.ttl());
    ha.stuck = stuck::StuckTracker::default();
    ha.stuck
        .observe_read_failed(std::time::Instant::now() - ttl);
    let _ = ha.run_cycle().await;
    assert!(
        ha.api_snapshot().leaderless_stuck,
        "a whole ttl of failures"
    );
    dcs.fail_cluster_reads
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let _ = ha.run_cycle().await;
    assert!(!ha.api_snapshot().leaderless_stuck, "a good read ends it");
    let _ = std::fs::remove_dir_all(&dir);
}
/// A leaderless candidate refused for lack of votes logs the stall
/// ERROR from the election path, once per interval: at once with
/// q >= |V|, from the second consecutive refusal with q < |V|.
#[tokio::test]
async fn a_refused_candidate_logs_the_stall_error_once() {
    let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(ErrorCounter(errors.clone()));
    let count = || errors.load(std::sync::atomic::Ordering::SeqCst);
    for (q, voters, expected) in [
        (2u32, "test_node,node2", 1),
        (1, "test_node,node2,node3", 1),
    ] {
        let before = count();
        let dcs = Arc::new(MockDcs::new());
        let setup = Setup {
            voters: if q == 2 { "test_node,node2" } else { voters },
            quorum: q,
            ..Setup::quorum()
        };
        let (mut ha, dir) = build(
            &format!("vote-stall-{q}"),
            setup,
            &dcs,
            local(Some(1), 100),
            // q = 2: the one other voter answers, 1 < 2. q = 1: no answer.
            Some(Arc::new(if q == 2 {
                FakePeers::new().ok("node2", 1, 50)
            } else {
                FakePeers::new()
            })),
        );
        for _ in 0..2 {
            let result = ha.process_unhealthy_cluster().await;
            assert!(refused(&result).contains("InsufficientVotes"), "{result}");
        }
        assert_eq!(count() - before, expected, "q={q}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// (a) Priority / sync off: no I/O, the vote never runs.
#[tokio::test]
async fn priority_kind_never_calls_a_probe() {
    for designated in [false, true] {
        let dcs = Arc::new(MockDcs::new());
        let setup = Setup {
            kind: SyncKind::Priority,
            designated,
            ..Setup::quorum()
        };
        let (mut ha, dir) = build(
            &format!("vote-priority-{designated}"),
            setup,
            &dcs,
            Arc::new(PanicLocal),
            Some(Arc::new(PanicPeers)),
        );
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            !matches!(&result, CycleResult::Follower(m) if m.contains("quorum vote")),
            "got: {result}"
        );
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        assert_eq!(ha.quorum_vote().await, VoteGate::NotApplicable);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Async mode and a `/sync` that is not a quorum one with voters:
/// no vote, normal async election. (Before the quorum-to-async gap was closed this
/// test used a `kind: quorum` `/sync` WITH voters and expected no
/// vote, which is the unsafe quorum -> async window; that case is now
/// `async_mode_with_a_quorum_sync_state_still_votes`.)
#[tokio::test]
async fn sync_mode_off_never_calls_a_probe() {
    let no_voters: [(&str, SyncKind, &'static str); 3] = [
        ("empty-quorum", SyncKind::Quorum, ""),
        ("blank-quorum", SyncKind::Quorum, " , "),
        ("empty-priority", SyncKind::Priority, ""),
    ];
    for (name, kind, voters) in no_voters {
        for designated in [false, true] {
            let dcs = Arc::new(MockDcs::new());
            let setup = Setup {
                sync_on: false,
                kind,
                voters,
                designated,
                ..Setup::quorum()
            };
            let (mut ha, dir) = build(
                &format!("vote-syncoff-{name}-{designated}"),
                setup,
                &dcs,
                Arc::new(PanicLocal),
                Some(Arc::new(PanicPeers)),
            );
            assert_eq!(ha.quorum_vote().await, VoteGate::NotApplicable);
            let result = ha.process_unhealthy_cluster().await;
            assert!(
                !matches!(&result, CycleResult::Follower(m) if m.contains("quorum vote")),
                "got: {result}"
            );
            assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"), "{name}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
    // No `/sync` at all.
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = build(
        "vote-syncoff-none",
        Setup {
            sync_on: false,
            ..Setup::quorum()
        },
        &dcs,
        Arc::new(PanicLocal),
        Some(Arc::new(PanicPeers)),
    );
    ha.cluster.sync_state = None;
    assert_eq!(ha.quorum_vote().await, VoteGate::NotApplicable);
    let _ = ha.process_unhealthy_cluster().await;
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// `/sync` is `kind: quorum` with voters while the
/// configured mode is already `async` (quorum -> async, T7 not done) or
/// `sync` (quorum -> sync, T9 not done). Commits acknowledged under
/// `ANY n` live on some voters only, so the vote applies exactly as in
/// quorum mode: a candidate that wins on the published LSN but is
/// behind a voter is refused and the lock is never asked for.
#[tokio::test]
async fn async_mode_with_a_quorum_sync_state_still_votes() {
    for mode in [SynchronousMode::Async, SynchronousMode::Sync] {
        for designated in [false, true] {
            let dcs = Arc::new(MockDcs::new());
            // test_node has the highest PUBLISHED lsn (100 vs 50), but
            // node2 holds more live WAL.
            let peers = Arc::new(FakePeers::new().ok("node2", 1, 101).ok("node3", 1, 90));
            let setup = Setup {
                mode: Some(mode),
                designated,
                ..Setup::quorum()
            };
            let (mut ha, dir) = build(
                &format!("vote-gap-{mode}-{designated}"),
                setup,
                &dcs,
                local(Some(1), 100),
                Some(peers.clone()),
            );
            assert!(
                matches!(ha.quorum_vote().await, VoteGate::Refuse(_)),
                "{mode}"
            );
            let calls_after_direct = peers.call_count();
            assert_eq!(calls_after_direct, 2, "the vote is attempted ({mode})");
            let result = ha.process_unhealthy_cluster().await;
            let msg = refused(&result);
            assert!(msg.contains("BehindPeer"), "{mode}: {msg}");
            assert_eq!(peers.call_count(), 2 * calls_after_direct);
            assert_eq!(lock_held_by(&dcs), None, "{mode}: lock must not be taken");
            assert!(!ha.is_leader());
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// Same window, vote won: the candidate takes the lock, with the vote
/// attempted (async and sync mode, both election branches).
#[tokio::test]
async fn async_mode_with_a_quorum_sync_state_promotes_a_winner() {
    for mode in [SynchronousMode::Async, SynchronousMode::Sync] {
        for designated in [false, true] {
            let dcs = Arc::new(MockDcs::new());
            let peers = Arc::new(FakePeers::new().ok("node2", 1, 100).ok("node3", 1, 90));
            let setup = Setup {
                mode: Some(mode),
                designated,
                ..Setup::quorum()
            };
            let (mut ha, dir) = build(
                &format!("vote-gap-win-{mode}-{designated}"),
                setup,
                &dcs,
                local(Some(1), 100),
                Some(peers.clone()),
            );
            let result = ha.process_unhealthy_cluster().await;
            assert!(
                !matches!(&result, CycleResult::Follower(m) if m.contains("quorum vote")),
                "{mode}: {result}"
            );
            assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"), "{mode}");
            assert_eq!(peers.call_count(), 2, "{mode}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// Same window, and this node is not a voter: it holds no `ANY n`
/// acknowledged commit guarantee, so it neither campaigns nor takes a
/// designated-candidate lock, and no probe runs.
#[tokio::test]
async fn async_mode_with_a_quorum_sync_state_excludes_a_non_voter() {
    for designated in [false, true] {
        let dcs = Arc::new(MockDcs::new());
        let setup = Setup {
            mode: Some(SynchronousMode::Async),
            voters: "node2,node3",
            designated,
            ..Setup::quorum()
        };
        let (mut ha, dir) = build(
            &format!("vote-gap-nonvoter-{designated}"),
            setup,
            &dcs,
            Arc::new(PanicLocal),
            Some(Arc::new(PanicPeers)),
        );
        assert!(!ha.is_healthiest_node());
        let result = ha.process_unhealthy_cluster().await;
        assert!(matches!(result, CycleResult::Follower(_)), "{result}");
        assert_eq!(lock_held_by(&dcs), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The Priority case, pinned as it is today (open item, see the
/// commit message): `sync` -> `async` while `/sync` (kind priority)
/// still names a sync standby. Mode async promotes any node without a
/// vote and without the `/sync` restriction.
#[tokio::test]
async fn async_mode_with_a_priority_sync_state_is_unrestricted_today() {
    for designated in [false, true] {
        let dcs = Arc::new(MockDcs::new());
        let setup = Setup {
            mode: Some(SynchronousMode::Async),
            kind: SyncKind::Priority,
            voters: "node2",
            quorum: 1,
            designated,
            ..Setup::quorum()
        };
        let (mut ha, dir) = build(
            &format!("vote-gap-priority-{designated}"),
            setup,
            &dcs,
            Arc::new(PanicLocal),
            Some(Arc::new(PanicPeers)),
        );
        assert_eq!(ha.quorum_vote().await, VoteGate::NotApplicable);
        assert!(ha.is_healthiest_node());
        let _ = ha.process_unhealthy_cluster().await;
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// (b) granted, and (g) the designated candidate takes the same gate.
#[tokio::test]
async fn granted_vote_acquires_the_lock_on_both_branches() {
    for designated in [false, true] {
        let dcs = Arc::new(MockDcs::new());
        let peers = Arc::new(FakePeers::new().ok("node2", 1, 100).ok("node3", 1, 90));
        let setup = Setup {
            designated,
            ..Setup::quorum()
        };
        let (mut ha, dir) = build(
            &format!("vote-granted-{designated}"),
            setup,
            &dcs,
            local(Some(1), 100),
            Some(peers.clone()),
        );
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            !matches!(&result, CycleResult::Follower(m) if m.contains("quorum vote")),
            "got: {result}"
        );
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        assert_eq!(peers.call_count(), 2, "designated={designated}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// (c) each refusal leaves the lock alone.
async fn refusal_case(
    label: &str,
    setup: Setup,
    local_probe: Arc<dyn LiveWalProbe>,
    peers: FakePeers,
    needle: &str,
) {
    for designated in [false, true] {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = build(
            &format!("{label}-{designated}"),
            Setup {
                designated,
                kind: setup.kind,
                sync_on: setup.sync_on,
                mode: setup.mode,
                voters: setup.voters,
                members: setup.members.clone(),
                quorum: setup.quorum,
                max_lag: setup.max_lag,
            },
            &dcs,
            local_probe.clone(),
            Some(Arc::new(FakePeersView(peers.clone_script()))),
        );
        let result = ha.process_unhealthy_cluster().await;
        let msg = refused(&result);
        assert!(msg.contains(needle), "wanted {needle}, got: {msg}");
        assert_eq!(lock_held_by(&dcs), None, "lock must not be taken");
        assert!(!ha.is_leader());
        let _ = std::fs::remove_dir_all(&dir);
    }
}

impl FakePeers {
    fn clone_script(&self) -> Self {
        Self {
            answers: self.answers.clone(),
            delay: self.delay,
            calls: Mutex::new(Vec::new()),
            lock_held_at_call: Mutex::new(Vec::new()),
            dcs: None,
        }
    }
}

/// Owned copy of a script, usable as `Arc<dyn PeerWalProbe>`.
struct FakePeersView(FakePeers);

#[async_trait::async_trait]
impl PeerWalProbe for FakePeersView {
    async fn read(&self, target: &PeerTarget) -> std::result::Result<WalPosition, PeerProbeError> {
        self.0.read(target).await
    }
}

#[tokio::test]
async fn refused_when_a_voter_is_ahead() {
    refusal_case(
        "vote-behind",
        Setup::quorum(),
        local(Some(1), 100),
        FakePeers::new().ok("node2", 1, 101).ok("node3", 1, 90),
        "BehindPeer",
    )
    .await;
}

#[tokio::test]
async fn refused_when_a_voter_is_on_a_higher_timeline() {
    refusal_case(
        "vote-hightl",
        Setup::quorum(),
        local(Some(1), 100),
        FakePeers::new().ok("node2", 2, 1).ok("node3", 1, 90),
        "HigherTimeline",
    )
    .await;
}

#[tokio::test]
async fn refused_when_a_primary_is_alive() {
    refusal_case(
        "vote-primary",
        Setup::quorum(),
        local(Some(1), 100),
        FakePeers::new().primary("node2", 1, 100).ok("node3", 1, 90),
        "PrimaryAlive",
    )
    .await;
}

#[tokio::test]
async fn refused_with_insufficient_votes() {
    refusal_case(
        "vote-insufficient",
        Setup {
            quorum: 2,
            ..Setup::quorum()
        },
        local(Some(1), 100),
        FakePeers::new().ok("node2", 1, 90),
        "InsufficientVotes",
    )
    .await;
}

#[tokio::test]
async fn refused_when_candidate_is_not_a_voter() {
    let mut ha_setup = Setup::quorum();
    ha_setup.designated = false;
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = build(
        "vote-notvoter",
        ha_setup,
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90),
        )),
    );
    // Voter set without this node.
    ha.cluster.sync_state.as_mut().unwrap().sync_standby = Some("node2,node3".into());
    match ha.quorum_vote().await {
        VoteGate::Refuse(m) => assert!(m.contains("NotVoter"), "{m}"),
        other => panic!("got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// (d) every kind of missing or failed answer is "no vote", never an Error.
#[tokio::test]
async fn unusable_voters_are_no_vote_not_errors() {
    let cases: Vec<(&str, FakePeers, Vec<Member>)> = vec![
        (
            "missing-record",
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90),
            vec![member_at("test_node", 100), member_at("node2", 50)],
        ),
        (
            "empty-api-url",
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90),
            vec![
                member_at("test_node", 100),
                member_at("node2", 50),
                Member {
                    api_url: String::new(),
                    ..member_at("node3", 50)
                },
            ],
        ),
        (
            "not-running",
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90),
            vec![
                member_at("test_node", 100),
                member_at("node2", 50),
                Member {
                    state: MemberState::Stopped,
                    ..member_at("node3", 50)
                },
            ],
        ),
    ];
    for (label, peers, members) in cases {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = build(
            &format!("vote-nov-{label}"),
            Setup {
                quorum: 2,
                members,
                ..Setup::quorum()
            },
            &dcs,
            local(Some(1), 100),
            Some(Arc::new(peers)),
        );
        let result = ha.process_unhealthy_cluster().await;
        refused(&result);
        assert_eq!(lock_held_by(&dcs), None, "{label}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn failing_answers_are_no_vote_not_errors() {
    let failures = [
        PeerProbeError::Timeout,
        PeerProbeError::Status(503),
        PeerProbeError::Transport("refused".into()),
        PeerProbeError::BadBody("x".into()),
        PeerProbeError::Mismatch,
    ];
    for (i, failure) in failures.into_iter().enumerate() {
        let dcs = Arc::new(MockDcs::new());
        let peers = FakePeers::new()
            .ok("node2", 1, 90)
            .err("node3", failure.clone());
        let (mut ha, dir) = build(
            &format!("vote-fail-{i}"),
            Setup {
                quorum: 2,
                ..Setup::quorum()
            },
            &dcs,
            local(Some(1), 100),
            Some(Arc::new(peers)),
        );
        let result = ha.process_unhealthy_cluster().await;
        let msg = refused(&result);
        assert!(msg.contains("InsufficientVotes"), "{failure}: {msg}");
        assert_eq!(lock_held_by(&dcs), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A voter whose PostgreSQL is down answers 503: no vote.
#[tokio::test]
async fn pg_down_peer_answer_is_no_vote() {
    let dcs = Arc::new(MockDcs::new());
    let peers = FakePeers::new()
        .ok("node2", 1, 90)
        .err("node3", PeerProbeError::Status(503));
    let (mut ha, dir) = build(
        "vote-pgdown",
        Setup {
            quorum: 2,
            ..Setup::quorum()
        },
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(peers)),
    );
    assert!(matches!(ha.quorum_vote().await, VoteGate::Refuse(_)));
    // With quorum 1 the same answers win.
    ha.cluster.sync_state.as_mut().unwrap().quorum = 1;
    assert_eq!(ha.quorum_vote().await, VoteGate::Pass);
    let _ = std::fs::remove_dir_all(&dir);
}

// (e) every voter unreachable.
#[tokio::test]
async fn all_voters_unreachable_is_refused() {
    let dcs = Arc::new(MockDcs::new());
    let peers = FakePeers::new()
        .err("node2", PeerProbeError::Transport("tls handshake".into()))
        .err("node3", PeerProbeError::Transport("tls handshake".into()));
    let (mut ha, dir) = build(
        "vote-unreachable",
        Setup::quorum(),
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(peers)),
    );
    let result = ha.process_unhealthy_cluster().await;
    let msg = refused(&result);
    assert!(msg.contains("InsufficientVotes"), "{msg}");
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

// (f) no peer probe installed.
#[tokio::test]
async fn missing_peer_probe_is_refused() {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = build(
        "vote-noprobe",
        Setup::quorum(),
        &dcs,
        local(Some(1), 100),
        None,
    );
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("no peer probe"));
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn unreadable_own_wal_is_refused() {
    let dcs = Arc::new(MockDcs::new());
    let bad: Arc<dyn LiveWalProbe> = Arc::new(FakeLocal(Err("pg down".into())));
    let (mut ha, dir) = build(
        "vote-ownerr",
        Setup::quorum(),
        &dcs,
        bad,
        Some(Arc::new(PanicPeers)),
    );
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("own WAL unreadable"));
    assert_eq!(lock_held_by(&dcs), None);

    // A reading without a timeline is no proof either.
    ha.set_local_wal_probe(local(None, 100));
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("timeline unknown"));
    let _ = std::fs::remove_dir_all(&dir);
}

// The scheme follows this node's own REST TLS mode.
#[tokio::test]
async fn peer_urls_use_the_local_scheme() {
    let dcs = Arc::new(MockDcs::new());
    let peers = Arc::new(FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90));
    let (ha, dir) = build(
        "vote-scheme",
        Setup::quorum(),
        &dcs,
        local(Some(1), 100),
        Some(peers.clone()),
    );
    assert_eq!(ha.quorum_vote().await, VoteGate::Pass);
    let urls: Vec<String> = peers
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|c| c.1.clone())
        .collect();
    assert!(urls.iter().all(|u| u.starts_with("http://")), "{urls:?}");
    assert!(
        !peers
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|c| c.0 == "test_node")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// (h) the failover lag ceiling is decided with live values only.
#[tokio::test]
async fn lag_ceiling_uses_live_values_not_published_ones() {
    // Published values say this node is 10000 bytes behind node2
    // (over the 500 ceiling), but the live readings are level: the
    // designated candidate passes the vote.
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        designated: true,
        max_lag: Some(500),
        members: vec![
            member_at("test_node", 100),
            member_at("node2", 10_100),
            member_at("node3", 50),
        ],
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(
        "vote-lag-stale",
        setup,
        &dcs,
        local(Some(1), 5000),
        Some(Arc::new(
            FakePeers::new().ok("node2", 1, 5000).ok("node3", 1, 4900),
        )),
    );
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        !matches!(&result, CycleResult::Follower(m) if m.contains("quorum vote")),
        "got: {result}"
    );
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);

    // The converse: published values look level, a live reading is
    // ahead: refused.
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        designated: true,
        max_lag: Some(500),
        members: vec![
            member_at("test_node", 100),
            member_at("node2", 100),
            member_at("node3", 100),
        ],
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(
        "vote-lag-live",
        setup,
        &dcs,
        local(Some(1), 5000),
        Some(Arc::new(
            FakePeers::new().ok("node2", 1, 9000).ok("node3", 1, 4900),
        )),
    );
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("BehindPeer"));
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

// (i) a slow vote runs before the acquire and never shortens the lease.
#[tokio::test(start_paused = true)]
async fn slow_vote_happens_before_acquire_and_does_not_shorten_the_lease() {
    // PR3c: this test is about the vote and the lease, not the
    // pre-promote write (there is no PostgreSQL to write to).
    let _skip = quorum_sync::SkipPrePromoteGuard::new();
    let dcs = Arc::new(MockDcs::new());
    let peers = Arc::new(
        FakePeers::new()
            .ok("node2", 1, 90)
            .ok("node3", 1, 90)
            .delay(Duration::from_millis(1900))
            .watching(&dcs),
    );
    let (mut ha, dir) = build(
        "vote-ordering",
        Setup::quorum(),
        &dcs,
        local(Some(1), 100),
        Some(peers.clone()),
    );
    let start = tokio::time::Instant::now();
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        !matches!(&result, CycleResult::Follower(m) if m.contains("quorum vote")),
        "got: {result}"
    );
    assert!(start.elapsed() >= Duration::from_millis(1900));
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    // Every probe call happened while the lock was still free.
    assert_eq!(*peers.lock_held_at_call.lock().unwrap(), vec![false, false]);
    // The lease is anchored after the vote: nearly the whole
    // ttl - safety_margin is left, not that minus the vote delay.
    let lease = ha.leader_lease.expect("lease taken");
    let valid = Duration::from_secs(dcs.ttl().saturating_sub(ha.config.watchdog.safety_margin));
    assert!(
        lease.remaining() > valid - Duration::from_millis(500),
        "remaining {:?} of {:?}",
        lease.remaining(),
        valid
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// The peer round is bounded: peers that never answer cost 3 s at most.
#[tokio::test(start_paused = true)]
async fn hanging_voters_are_cut_off_within_the_round_budget() {
    let dcs = Arc::new(MockDcs::new());
    let peers = Arc::new(
        FakePeers::new()
            .ok("node2", 1, 90)
            .ok("node3", 1, 90)
            .delay(Duration::from_secs(3600)),
    );
    let (ha, dir) = build(
        "vote-hang",
        Setup::quorum(),
        &dcs,
        local(Some(1), 100),
        Some(peers),
    );
    let start = tokio::time::Instant::now();
    assert!(matches!(ha.quorum_vote().await, VoteGate::Refuse(_)));
    assert!(start.elapsed() <= Duration::from_secs(3));
    let _ = std::fs::remove_dir_all(&dir);
}

// The own live read (1.5 s) runs concurrently with the peer round: the
// whole vote is bounded by max(1.5 s, 3 s), not their 4.5 s sum.
#[tokio::test(start_paused = true)]
async fn slow_own_read_and_hanging_peers_stay_within_the_round_budget() {
    let dcs = Arc::new(MockDcs::new());
    let peers = Arc::new(
        FakePeers::new()
            .ok("node2", 1, 90)
            .ok("node3", 1, 90)
            .delay(Duration::from_secs(3600)),
    );
    let (ha, dir) = build(
        "vote-slow-own-hang",
        Setup::quorum(),
        &dcs,
        slow_local(crate::live_wal::LIVE_WAL_READ_TIMEOUT, 100),
        Some(peers),
    );
    let start = tokio::time::Instant::now();
    assert!(matches!(ha.quorum_vote().await, VoteGate::Refuse(_)));
    assert!(
        start.elapsed() <= Duration::from_secs(3),
        "vote took {:?}",
        start.elapsed()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// A failing own read is refused with the usual reason while the peers
// answer; no panic, and the peers' answers are not used.
#[tokio::test(start_paused = true)]
async fn failing_own_read_is_refused_while_peers_answer() {
    let dcs = Arc::new(MockDcs::new());
    let bad: Arc<dyn LiveWalProbe> =
        Arc::new(SlowLocal(Duration::from_millis(10), Err("pg down".into())));
    let (ha, dir) = build(
        "vote-ownerr-peers-ok",
        Setup::quorum(),
        &dcs,
        bad,
        Some(Arc::new(
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90),
        )),
    );
    match ha.quorum_vote().await {
        VoteGate::Refuse(m) => {
            assert_eq!(
                m,
                "quorum vote refused: own WAL unreadable: PostgreSQL error: pg down"
            )
        }
        other => panic!("expected refusal, got {other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// A slow own read with immediate peers still grants, and the grant is
// not delayed beyond the own read.
#[tokio::test(start_paused = true)]
async fn slow_own_read_with_fast_peers_is_granted_without_extra_delay() {
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir) = build(
        "vote-slow-own-fast-peers",
        Setup::quorum(),
        &dcs,
        slow_local(crate::live_wal::LIVE_WAL_READ_TIMEOUT, 100),
        Some(Arc::new(
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90),
        )),
    );
    let start = tokio::time::Instant::now();
    assert_eq!(ha.quorum_vote().await, VoteGate::Pass);
    assert_eq!(start.elapsed(), crate::live_wal::LIVE_WAL_READ_TIMEOUT);
    let _ = std::fs::remove_dir_all(&dir);
}
/// Quorum recovery through the HA loop.
mod recovery_tests {
    use super::*;
    use crate::cluster::{Recovery, RecoverySnapshot};
    use crate::commands::CommandStatus;
    use crate::ha::helpers::OwnEligibility;
    use crate::history::HistoryEventType;
    use crate::quorum::recovery::Outcome;

    /// `FakePeers` answering `GET /wal` with a pg-ha version.
    struct Versioned(FakePeers, Option<&'static str>);
    #[async_trait::async_trait]
    impl PeerWalProbe for Versioned {
        async fn read(
            &self,
            target: &PeerTarget,
        ) -> std::result::Result<WalPosition, PeerProbeError> {
            self.0.read(target).await
        }
        async fn read_with_meta(
            &self,
            target: &PeerTarget,
        ) -> std::result::Result<(WalPosition, crate::quorum::round::PeerMeta), PeerProbeError>
        {
            let p = self.0.read(target).await?;
            Ok((
                p,
                crate::quorum::round::PeerMeta {
                    version: self.1.map(str::to_string),
                    timeline_history: None,
                },
            ))
        }
    }

    /// V = {test_node, node2, node3}, q = 2 (n = 1); the old leader
    /// is dead, node3 is gone. The normal vote needs node2 and node3.
    fn setup() -> Setup {
        Setup {
            quorum: 2,
            ..Setup::quorum()
        }
    }
    fn stuck_ha(label: &str, dcs: &Arc<MockDcs>, version: Option<&'static str>) -> (Ha, PathBuf) {
        let (mut ha, dir) = build(
            label,
            setup(),
            dcs,
            local(Some(1), 100),
            Some(Arc::new(FakePeers::new().ok("node2", 1, 90))),
        );
        ha.set_upstream_reader(Arc::new(Versioned(
            FakePeers::new().ok("node2", 1, 90),
            version,
        )));
        dcs.mirror_cluster(&ha.cluster);
        (ha, dir)
    }
    fn assessment(r: &CommandResponse) -> crate::quorum::recovery::Assessment {
        serde_json::from_value(r.data.clone().expect("assessment")).unwrap()
    }
    fn digest_of(r: &CommandResponse) -> String {
        match assessment(r).outcome {
            Outcome::NeedsAcceptance { digest, lost, .. } => {
                assert_eq!(lost, ["node3"]);
                digest
            }
            other => panic!("{other:?}"),
        }
    }
    /// Explain, then grant; the grant is in the DCS and in `ha.cluster`.
    async fn granted(ha: &mut Ha, dcs: &Arc<MockDcs>) {
        let explain = ha.handle_recovery_explain(None).await;
        let digest = digest_of(&explain);
        let r = ha
            .handle_recovery_grant(vec!["node3".into()], digest, None)
            .await;
        assert_eq!(r.status, CommandStatus::Accepted, "{}", r.message);
        ha.cluster.recovery = dcs.cluster.lock().unwrap().recovery.clone();
        assert!(ha.cluster.recovery.is_some());
    }

    #[tokio::test]
    async fn explain_reads_get_wal_only_and_writes_nothing() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = build(
            "recovery-explain",
            setup(),
            &dcs,
            local(Some(1), 100),
            Some(Arc::new(PanicPeers)),
        );
        let reader = Arc::new(FakePeers::new().ok("node2", 1, 90));
        ha.set_upstream_reader(reader.clone());
        let r = ha.handle_recovery_explain(None).await;
        assert_eq!(r.status, CommandStatus::Accepted, "{}", r.message);
        assert!(r.message.contains("needs acceptance"), "{}", r.message);
        let a = assessment(&r);
        let Outcome::NeedsAcceptance {
            candidate, risk, ..
        } = &a.outcome
        else {
            panic!("{a:?}");
        };
        assert_eq!(candidate, "test_node");
        assert!(risk.possible && !risk.timeline_loss);
        // Both other members were read with GET /wal; no vote asked.
        assert_eq!(reader.call_count(), 2);
        assert!(dcs.cluster.lock().unwrap().recovery.is_none());
        assert!(dcs.last_failover_value.lock().unwrap().is_none());
        // A DCS read failure is an error, not a stale answer.
        let r = ha.handle_recovery_explain(Some("raft timeout")).await;
        assert_eq!(r.status, CommandStatus::Error);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `FakePeers` whose `node2` reports its own timeline history.
    struct WithHistory(FakePeers, Option<Vec<crate::quorum::AncestorEnd>>);
    #[async_trait::async_trait]
    impl PeerWalProbe for WithHistory {
        async fn read(
            &self,
            target: &PeerTarget,
        ) -> std::result::Result<WalPosition, PeerProbeError> {
            self.0.read(target).await
        }
        async fn read_with_meta(
            &self,
            target: &PeerTarget,
        ) -> std::result::Result<(WalPosition, crate::quorum::round::PeerMeta), PeerProbeError>
        {
            let p = self.0.read(target).await?;
            let history = if target.name == "node2" {
                self.1.clone()
            } else {
                None
            };
            Ok((
                p,
                crate::quorum::round::PeerMeta {
                    version: Some(crate::VERSION.to_string()),
                    timeline_history: history,
                },
            ))
        }
    }

    /// The explain served by a node WITHOUT the
    /// candidate's history file (this node is on timeline 1) uses the
    /// history the candidate reports in `GET /wal`, so it counts the
    /// prefix voters exactly as the candidate's own vote does.
    #[tokio::test]
    async fn explain_uses_the_candidates_reported_history() {
        let mut outcomes = Vec::new();
        for history in [
            Some(vec![crate::quorum::AncestorEnd {
                timeline: 1,
                switchpoint: 100,
            }]),
            None,
        ] {
            let dcs = Arc::new(MockDcs::new());
            let (mut ha, dir) = build(
                "recovery-peer-history",
                Setup {
                    quorum: 3,
                    ..Setup::quorum()
                },
                &dcs,
                local(Some(1), 100),
                Some(Arc::new(PanicPeers)),
            );
            ha.set_upstream_reader(Arc::new(WithHistory(
                FakePeers::new().ok("node2", 2, 150).ok("node3", 1, 100),
                history,
            )));
            let r = ha.handle_recovery_explain(None).await;
            outcomes.push((assessment(&r), r.message.clone()));
            let _ = std::fs::remove_dir_all(&dir);
        }
        let (with, msg) = &outcomes[0];
        match &with.outcome {
            Outcome::NeedsAcceptance {
                candidate,
                lost,
                risk,
                ..
            } => {
                assert_eq!(candidate, "node2", "{msg}");
                assert_eq!(lost.len(), 1, "{msg}");
                assert!(risk.named_online, "{msg}");
            }
            other => panic!("{other:?} {msg}"),
        }
        let (without, msg) = &outcomes[1];
        match &without.outcome {
            Outcome::NeedsAcceptance { lost, risk, .. } => {
                assert_eq!(lost, &["node3", "test_node"], "{msg}");
                assert!(!risk.named_online, "{msg}");
            }
            other => panic!("{other:?} {msg}"),
        }
    }

    #[tokio::test]
    async fn without_a_grant_the_same_state_is_refused() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-no-grant", &dcs, Some(crate::VERSION));
        let result = ha.process_unhealthy_cluster().await;
        assert!(refused(&result).contains("InsufficientVotes"), "{result}");
        assert_eq!(lock_held_by(&dcs), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn the_grant_lets_the_candidate_win_and_is_consumed_at_the_lock() {
        let _skip = quorum_sync::SkipPrePromoteGuard::new();
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-win", &dcs, Some(crate::VERSION));
        granted(&mut ha, &dcs).await;
        let _ = ha.process_unhealthy_cluster().await;
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        assert!(
            dcs.cluster.lock().unwrap().recovery.is_none(),
            "the lock acquisition deleted the grant"
        );
        let term = ha
            .recovery_term
            .clone()
            .expect("grant kept for the promote");
        assert_eq!(term.lost, ["node3"]);
        let pending = ha.pending_history.clone().expect("history noted");
        assert_eq!(pending.event_type, HistoryEventType::QuorumRecovery);
        assert_eq!(
            pending.reason,
            "quorum recovery: accepted loss of node3; timeline loss: no"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A named voter that answers ahead still refuses the vote.
    #[tokio::test]
    async fn a_named_voter_that_returns_ahead_refuses_the_vote() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-named-ahead", &dcs, Some(crate::VERSION));
        granted(&mut ha, &dcs).await;
        ha.set_peer_probe(Arc::new(
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 150),
        ));
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            matches!(&result, CycleResult::Follower(m) if m.contains("quorum recovery vote refused") && m.contains("BehindPeer")),
            "{result}"
        );
        assert_eq!(lock_held_by(&dcs), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_stale_grant_is_ignored_and_any_acquisition_deletes_it() {
        let _skip = quorum_sync::SkipPrePromoteGuard::new();
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-stale", &dcs, Some(crate::VERSION));
        granted(&mut ha, &dcs).await;
        // /timeline changed since the grant: ignored.
        ha.cluster.timeline = ClusterTimeline::Record {
            record: test_record(1),
            version: 2,
        };
        let result = ha.process_unhealthy_cluster().await;
        assert!(refused(&result).contains("InsufficientVotes"), "{result}");
        assert!(ha.live_recovery_grant().is_none());
        // node3 returns: the normal vote passes and the lock deletes
        // the stale grant.
        ha.set_peer_probe(Arc::new(
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 90),
        ));
        let _ = ha.process_unhealthy_cluster().await;
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        assert!(dcs.cluster.lock().unwrap().recovery.is_none());
        assert!(ha.recovery_term.is_none(), "not won under the grant");
        assert_ne!(
            ha.pending_history.clone().unwrap().event_type,
            HistoryEventType::QuorumRecovery
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn other_nodes_defer_to_the_grant_candidate() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-defer", &dcs, Some(crate::VERSION));
        granted(&mut ha, &dcs).await;
        ha.cluster.recovery.as_mut().unwrap().candidate = "node2".into();
        ha.set_peer_probe(Arc::new(PanicPeers));
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            matches!(&result, CycleResult::Follower(m) if m.contains("deferring to the quorum recovery candidate (node2)")),
            "{result}"
        );
        assert_eq!(lock_held_by(&dcs), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn grant_refusals() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-refusals", &dcs, Some(crate::VERSION));
        let explain = ha.handle_recovery_explain(None).await;
        let digest = digest_of(&explain);
        let reject = |r: CommandResponse, what: &str| {
            assert_eq!(r.status, CommandStatus::Rejected, "{what}: {}", r.message);
            r.message
        };
        // Wrong digest.
        let m = reject(
            ha.handle_recovery_grant(vec!["node3".into()], "0".repeat(64), None)
                .await,
            "digest",
        );
        assert!(m.contains("digest differs"), "{m}");
        // A named voter that answers on the candidate's timeline.
        let m = reject(
            ha.handle_recovery_grant(vec!["node2".into()], digest.clone(), None)
                .await,
            "named voter answers",
        );
        assert!(m.contains("[node3], not [node2]"), "{m}");
        // Malformed input.
        reject(
            ha.handle_recovery_grant(vec![], digest.clone(), None).await,
            "empty",
        );
        reject(
            ha.handle_recovery_grant(vec!["node3".into()], "xyz".into(), None)
                .await,
            "bad digest",
        );
        // Lock held: nothing to accept.
        ha.cluster.leader = Some(Leader {
            name: "node2".into(),
            version: 1,
        });
        let m = reject(
            ha.handle_recovery_grant(vec!["node3".into()], digest.clone(), None)
                .await,
            "lock",
        );
        assert!(m.contains("nothing to accept"), "{m}");
        ha.cluster.leader = None;
        assert!(dcs.cluster.lock().unwrap().recovery.is_none());
        // The right request works once; a second is refused.
        granted(&mut ha, &dcs).await;
        let m = reject(
            ha.handle_recovery_grant(vec!["node3".into()], digest.clone(), None)
                .await,
            "existing",
        );
        assert!(m.contains("already authorized for test_node"), "{m}");
        // Cancel, then nothing left to cancel.
        let r = ha.handle_recovery_cancel().await;
        assert_eq!(r.status, CommandStatus::Accepted);
        assert!(dcs.cluster.lock().unwrap().recovery.is_none());
        assert_eq!(
            ha.handle_recovery_cancel().await.status,
            CommandStatus::Rejected
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn grant_requires_the_same_pg_ha_version_everywhere() {
        for (label, version, want) in [
            (
                "recovery-old-peer",
                None,
                "does not report its pg-ha version",
            ),
            ("recovery-other-peer", Some("0.0.1"), "runs pg-ha 0.0.1"),
        ] {
            let dcs = Arc::new(MockDcs::new());
            let (ha, dir) = stuck_ha(label, &dcs, version);
            let digest = digest_of(&ha.handle_recovery_explain(None).await);
            let r = ha
                .handle_recovery_grant(vec!["node3".into()], digest, None)
                .await;
            assert_eq!(r.status, CommandStatus::Rejected, "{label}");
            assert!(r.message.contains(want), "{label}: {}", r.message);
            assert!(dcs.cluster.lock().unwrap().recovery.is_none());
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Plan item 14: a grant that expired (the DCS TTL removed it
    /// from `/recovery`) leaves the strict vote in charge.
    #[tokio::test]
    async fn an_expired_grant_falls_back_to_the_strict_vote() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-expired", &dcs, Some(crate::VERSION));
        granted(&mut ha, &dcs).await;
        assert!(ha.live_recovery_grant().is_some());
        // TTL expiry: the key is gone from the DCS and the next read.
        dcs.cluster.lock().unwrap().recovery = None;
        ha.cluster.recovery = None;
        assert!(ha.live_recovery_grant().is_none());
        let result = ha.process_unhealthy_cluster().await;
        assert!(refused(&result).contains("InsufficientVotes"), "{result}");
        assert_eq!(lock_held_by(&dcs), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Stuck quorum: V = {test_node, node2, node3}, q = 3,
    /// every voter answers, the old leader is dead: the vote can
    /// never pass. node3 (the lowest) is named while online.
    fn stuck_q_ha(label: &str, dcs: &Arc<MockDcs>, peers: FakePeers) -> (Ha, PathBuf) {
        let (mut ha, dir) = build(
            label,
            Setup {
                quorum: 3,
                ..Setup::quorum()
            },
            dcs,
            local(Some(1), 100),
            Some(Arc::new(peers)),
        );
        ha.set_upstream_reader(Arc::new(Versioned(
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 80),
            Some(crate::VERSION),
        )));
        dcs.mirror_cluster(&ha.cluster);
        (ha, dir)
    }
    fn all_answer() -> FakePeers {
        FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 80)
    }
    async fn stuck_q_digest(ha: &Ha) -> String {
        let r = ha.handle_recovery_explain(None).await;
        assert!(
            r.message.contains("the vote can never pass"),
            "{}",
            r.message
        );
        match assessment(&r).outcome {
            Outcome::NeedsAcceptance {
                candidate,
                lost,
                risk,
                digest,
            } => {
                assert_eq!(candidate, "test_node");
                assert_eq!(lost, ["node3"]);
                assert!(risk.named_online);
                digest
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn stuck_q_the_online_voter_can_be_given_up_and_the_candidate_wins() {
        let _skip = quorum_sync::SkipPrePromoteGuard::new();
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_q_ha("recovery-stuck-q", &dcs, all_answer());
        // Without a grant the same state stays leaderless.
        let result = ha.process_unhealthy_cluster().await;
        assert!(refused(&result).contains("InsufficientVotes"), "{result}");
        // Only the voter the explain proposes can be named: node2
        // answers and is not the one given up.
        let digest = stuck_q_digest(&ha).await;
        let r = ha
            .handle_recovery_grant(vec!["node2".into()], digest.clone(), None)
            .await;
        assert_eq!(r.status, CommandStatus::Rejected);
        assert!(r.message.contains("[node3], not [node2]"), "{}", r.message);
        let r = ha
            .handle_recovery_grant(vec!["node3".into()], digest, None)
            .await;
        assert_eq!(r.status, CommandStatus::Accepted, "{}", r.message);
        assert!(r.message.contains("online voter node3"), "{}", r.message);
        ha.cluster.recovery = dcs.cluster.lock().unwrap().recovery.clone();
        assert!(ha.cluster.recovery.as_ref().unwrap().named_online);
        let _ = ha.process_unhealthy_cluster().await;
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        assert!(dcs.cluster.lock().unwrap().recovery.is_none());
        let term = ha.recovery_term.clone().expect("grant kept");
        assert!(term.named_online);
        let pending = ha.pending_history.clone().expect("history noted");
        assert_eq!(pending.event_type, HistoryEventType::QuorumRecovery);
        assert!(
            pending.reason.starts_with(
                "quorum recovery: accepted online voter node3 (every voter answered and q >= |V|"
            ),
            "{}",
            pending.reason
        );
        assert!(
            pending.reason.ends_with("timeline loss: no"),
            "{}",
            pending.reason
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The given-up online voter cannot make the vote lose more than
    /// named: ahead refuses it; the other voter must still answer;
    /// when it is gone the vote still passes (it cannot block).
    #[tokio::test]
    async fn stuck_q_the_named_online_voter_cannot_win_block_or_hide_more() {
        let _skip = quorum_sync::SkipPrePromoteGuard::new();
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_q_ha("recovery-stuck-q-named", &dcs, all_answer());
        let digest = stuck_q_digest(&ha).await;
        let r = ha
            .handle_recovery_grant(vec!["node3".into()], digest, None)
            .await;
        assert_eq!(r.status, CommandStatus::Accepted, "{}", r.message);
        ha.cluster.recovery = dcs.cluster.lock().unwrap().recovery.clone();
        // node3 came back ahead (or on a newer timeline): refused.
        for (tl, lsn, why) in [(1, 150, "BehindPeer"), (2, 1, "HigherTimeline")] {
            ha.set_peer_probe(Arc::new(
                FakePeers::new().ok("node2", 1, 90).ok("node3", tl, lsn),
            ));
            let result = ha.process_unhealthy_cluster().await;
            assert!(
                matches!(&result, CycleResult::Follower(m) if m.contains("quorum recovery vote refused") && m.contains(why)),
                "{why}: {result}"
            );
            assert_eq!(lock_held_by(&dcs), None);
        }
        // The other voter (not named) must answer: never counted as
        // present when missing.
        ha.set_peer_probe(Arc::new(FakePeers::new().ok("node3", 1, 80)));
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            matches!(&result, CycleResult::Follower(m) if m.contains("InsufficientVotes")),
            "{result}"
        );
        assert_eq!(lock_held_by(&dcs), None);
        // The named voter answering level or lower, or not at all,
        // does not block.
        ha.set_peer_probe(Arc::new(FakePeers::new().ok("node2", 1, 90)));
        let _ = ha.process_unhealthy_cluster().await;
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The explain on another node: the best voter (node3, ahead of
    /// this node) is the candidate, and the lowest other one is named.
    #[tokio::test]
    async fn stuck_q_the_best_voter_is_the_candidate_and_the_lowest_is_given_up() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_q_ha(
            "recovery-stuck-q-ahead",
            &dcs,
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 150),
        );
        ha.set_upstream_reader(Arc::new(Versioned(
            FakePeers::new().ok("node2", 1, 90).ok("node3", 1, 150),
            Some(crate::VERSION),
        )));
        let a = assessment(&ha.handle_recovery_explain(None).await);
        match a.outcome {
            Outcome::NeedsAcceptance {
                candidate,
                lost,
                risk,
                ..
            } => {
                assert_eq!(candidate, "node3");
                assert_eq!(lost, ["node2"]);
                assert!(risk.named_online);
            }
            other => panic!("{other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A grant with `timeline_loss` for a candidate that is behind
    /// the recorded timeline (/timeline = 2, this node on 1).
    fn behind_ha(label: &str, dcs: &Arc<MockDcs>) -> (Ha, PathBuf) {
        let (mut ha, dir) = stuck_ha(label, dcs, Some(crate::VERSION));
        ha.cluster.timeline = rec(2);
        (ha, dir)
    }
    fn loss_grant(ha: &Ha, candidate: &str, timeline_loss: bool) -> Recovery {
        Recovery {
            candidate: candidate.into(),
            lost: vec!["node3".into()],
            snapshot: RecoverySnapshot::of(
                ha.cluster.sync_state.as_ref().unwrap(),
                &ha.cluster.timeline,
            ),
            timeline_loss,
            named_online: false,
            digest: "0".repeat(64),
            created_by: "node2".into(),
            pg_ha_version: crate::VERSION.into(),
            expire_at_ms: None,
        }
    }

    /// Without a grant a behind node stands aside.
    #[tokio::test]
    async fn behind_without_a_grant_stands_aside() {
        let dcs = Arc::new(MockDcs::new());
        let (ha, dir) = behind_ha("recovery-behind-none", &dcs);
        assert!(matches!(
            ha.own_eligibility(),
            OwnEligibility::Ineligible(lineage::Ineligible::Behind { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// (a) A matching grant with timeline_loss lets the named
    /// candidate pass D6 (override), and only through the grant.
    #[tokio::test]
    async fn a_timeline_loss_grant_overrides_behind_for_its_candidate() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = behind_ha("recovery-tl-grant", &dcs);
        ha.cluster.recovery = Some(loss_grant(&ha, "test_node", true));
        assert!(matches!(
            ha.own_eligibility(),
            OwnEligibility::Override(lineage::Ineligible::Behind { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// (b) timeline_loss=false, a stale snapshot, another candidate,
    /// another version or a held lock: still refused.
    #[tokio::test]
    async fn the_override_needs_a_live_grant_that_accepts_the_loss() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = behind_ha("recovery-tl-refused", &dcs);
        let ineligible = |ha: &Ha, what: &str| {
            assert!(
                matches!(
                    ha.own_eligibility(),
                    OwnEligibility::Ineligible(lineage::Ineligible::Behind { .. })
                ),
                "{what}"
            );
        };
        ha.cluster.recovery = Some(loss_grant(&ha, "test_node", false));
        ineligible(&ha, "timeline_loss=false");
        ha.cluster.recovery = Some(loss_grant(&ha, "node2", true));
        ineligible(&ha, "names another node");
        let mut g = loss_grant(&ha, "test_node", true);
        g.pg_ha_version = "0.0.1".into();
        ha.cluster.recovery = Some(g);
        ineligible(&ha, "another pg-ha version");
        let mut g = loss_grant(&ha, "test_node", true);
        g.snapshot.timeline_version = Some(99);
        ha.cluster.recovery = Some(g);
        ineligible(&ha, "stale snapshot");
        ha.cluster.recovery = Some(loss_grant(&ha, "test_node", true));
        ha.cluster.leader = Some(Leader {
            name: "node2".into(),
            version: 1,
        });
        ineligible(&ha, "lock held");
        // The election itself refuses without taking the lock.
        ha.cluster.leader = None;
        ha.cluster.recovery = Some(loss_grant(&ha, "test_node", false));
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            matches!(&result, CycleResult::Follower(m) if m.contains("not taking part in the election")),
            "{result}"
        );
        assert_eq!(lock_held_by(&dcs), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// (c) The override is not applied while another member may
    /// campaign.
    #[tokio::test]
    async fn the_override_is_ignored_while_another_member_may_campaign() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = behind_ha("recovery-tl-other", &dcs);
        // node2 is on the latest timeline 2 with WAL on it.
        let n2 = ha
            .cluster
            .members
            .iter_mut()
            .find(|m| m.name == "node2")
            .unwrap();
        n2.timeline = Some(2);
        n2.lineage = Some(test_lineage(2));
        ha.cluster.recovery = Some(loss_grant(&ha, "test_node", true));
        assert!(
            matches!(
                ha.own_eligibility(),
                OwnEligibility::OverrideIgnored { ref eligible, .. } if eligible == "node2"
            ),
            "{:?}",
            ha.own_eligibility()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A grant written by another pg-ha version is not used.
    #[tokio::test]
    async fn a_grant_of_another_version_is_not_used() {
        let dcs = Arc::new(MockDcs::new());
        let (mut ha, dir) = stuck_ha("recovery-grant-version", &dcs, Some(crate::VERSION));
        granted(&mut ha, &dcs).await;
        ha.cluster.recovery.as_mut().unwrap().pg_ha_version = "0.0.1".into();
        assert!(ha.live_recovery_grant().is_none());
        let result = ha.process_unhealthy_cluster().await;
        assert!(refused(&result).contains("InsufficientVotes"), "{result}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
// ---- the former leader re-campaigns (S6 (8)) ----------------------------

/// This node (`test_node`) is `/sync`'s leader, the last writer of the
/// latest timeline 2 (`/timeline.primary`), and not a voter. The voters are
/// `node2` and `node3`; `q = 2 = |V|` (nobody can win the normal vote).
fn recampaign_fixture(
    label: &str,
    mode: Option<SynchronousMode>,
    peers: Arc<dyn PeerWalProbe>,
    local_probe: Arc<dyn LiveWalProbe>,
) -> (Ha, Arc<MockDcs>, PathBuf) {
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        mode,
        voters: "node2,node3",
        quorum: 2,
        members: vec![
            member_with_url("test_node", 100, 2),
            member_with_url("node2", 100, 2),
            member_with_url("node3", 100, 2),
        ],
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(label, setup, &dcs, local_probe, Some(peers));
    ha.cluster.timeline = ClusterTimeline::Record {
        record: TimelineRecord {
            primary: "test_node".into(),
            ..test_record(2)
        },
        version: 1,
    };
    ha.cluster.sync_state.as_mut().unwrap().leader = "test_node".into();
    (ha, dcs, dir)
}
fn member_with_url(name: &str, wal: u64, tl: u64) -> Member {
    Member {
        api_url: format!("http://{name}:8008"),
        ..member_with_tl(name, wal, tl)
    }
}
/// The soak shape: the voters are equal or behind, one of them (node2) sits
/// on the older timeline with a diverged tail. The former leader is
/// elected without a vote count and takes the lock.
#[tokio::test]
async fn the_former_leader_wins_the_window_the_soak_found() {
    for mode in [None, Some(SynchronousMode::Async)] {
        let peers = Arc::new(FakePeers::new().ok("node2", 1, 150).ok("node3", 2, 100));
        let (mut ha, dcs, dir) = recampaign_fixture(
            &format!("recampaign-win-{mode:?}"),
            mode,
            peers.clone(),
            local(Some(2), 100),
        );
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            !matches!(&result, CycleResult::Follower(m) if m.contains("quorum vote")),
            "{mode:?}: {result}"
        );
        assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"), "{mode:?}");
        assert_eq!(peers.call_count(), 2, "every voter is asked (fenced)");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
/// The own standby reports a timeline below the latest one (a lower bound):
/// the node is shown to be on the latest, so the vote uses that.
#[tokio::test]
async fn a_lower_bound_timeline_of_the_former_leader_does_not_block_it() {
    let peers = Arc::new(FakePeers::new().ok("node2", 2, 100).ok("node3", 2, 100));
    let (mut ha, dcs, dir) =
        recampaign_fixture("recampaign-lower-bound", None, peers, local(Some(1), 100));
    let _ = ha.process_unhealthy_cluster().await;
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}
/// `V = {}` (the empty list of the operations guide's timeline): nobody can
/// win the normal vote, the former leader still can, and no peer is asked.
#[tokio::test]
async fn the_former_leader_wins_when_the_voter_list_is_empty() {
    let (mut ha, dcs, dir) = recampaign_fixture(
        "recampaign-empty-v",
        None,
        Arc::new(PanicPeers),
        local(Some(2), 100),
    );
    let s = ha.cluster.sync_state.as_mut().unwrap();
    s.sync_standby = Some(String::new());
    s.quorum = 0;
    let _ = ha.process_unhealthy_cluster().await;
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    let _ = std::fs::remove_dir_all(&dir);
}
async fn refused_recampaign(label: &str, peers: FakePeers, needle: &str) {
    let (mut ha, dcs, dir) = recampaign_fixture(label, None, Arc::new(peers), local(Some(2), 100));
    let result = ha.process_unhealthy_cluster().await;
    let msg = refused(&result);
    assert!(msg.contains(needle), "wanted {needle}, got: {msg}");
    assert_eq!(lock_held_by(&dcs), None, "the lock must not be taken");
    assert!(!ha.is_leader());
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn the_former_leader_stays_out_when_a_voter_is_ahead_on_its_timeline() {
    refused_recampaign(
        "recampaign-ahead",
        FakePeers::new().ok("node2", 2, 101).ok("node3", 2, 100),
        "BehindPeer",
    )
    .await;
}
#[tokio::test]
async fn the_former_leader_stays_out_when_a_voter_is_on_a_newer_timeline() {
    refused_recampaign(
        "recampaign-newer",
        FakePeers::new().ok("node2", 3, 1).ok("node3", 2, 100),
        "HigherTimeline",
    )
    .await;
}
#[tokio::test]
async fn the_former_leader_stays_out_when_a_primary_answers() {
    refused_recampaign(
        "recampaign-primary",
        FakePeers::new().primary("node2", 3, 1).ok("node3", 2, 100),
        "PrimaryAlive",
    )
    .await;
}
/// A voter that is a running member but does not answer is not fenced: no
/// re-campaign until its member record expires.
#[tokio::test]
async fn the_former_leader_waits_for_a_silent_online_voter() {
    refused_recampaign(
        "recampaign-silent",
        FakePeers::new()
            .ok("node2", 2, 100)
            .err("node3", PeerProbeError::Timeout),
        "InsufficientVotes",
    )
    .await;
}
/// A voter whose member record is not Running is not asked and not waited for.
#[tokio::test]
async fn the_former_leader_does_not_wait_for_an_offline_voter() {
    let peers = Arc::new(FakePeers::new().ok("node2", 2, 100));
    let (mut ha, dcs, dir) = recampaign_fixture(
        "recampaign-offline",
        None,
        peers.clone(),
        local(Some(2), 100),
    );
    for m in ha.cluster.members.iter_mut().filter(|m| m.name == "node3") {
        m.state = MemberState::Stopped;
    }
    let _ = ha.process_unhealthy_cluster().await;
    assert_eq!(lock_held_by(&dcs).as_deref(), Some("test_node"));
    assert_eq!(peers.call_count(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}
/// Every precondition that is not met leaves today's behaviour: no probe
/// runs and the lock is not taken.
#[tokio::test]
async fn without_the_preconditions_the_former_leader_does_not_campaign() {
    type Change = fn(&mut Ha);
    let cases: [(&str, Change); 10] = [
        ("empty-primary", |ha| {
            if let ClusterTimeline::Record { record, .. } = &mut ha.cluster.timeline {
                record.primary = String::new();
            }
        }),
        ("other-primary", |ha| {
            if let ClusterTimeline::Record { record, .. } = &mut ha.cluster.timeline {
                record.primary = "node2".into();
            }
        }),
        ("no-record", |ha| {
            ha.cluster.timeline = ClusterTimeline::Absent
        }),
        ("leader-is-someone-else", |ha| {
            ha.cluster.sync_state.as_mut().unwrap().leader = "node2".into();
        }),
        ("q-below-v", |ha| {
            ha.cluster.sync_state.as_mut().unwrap().quorum = 1
        }),
        ("leader-is-a-voter", |ha| {
            ha.cluster.sync_state.as_mut().unwrap().sync_standby = Some("test_node,node2".into());
        }),
        ("priority-kind", |ha| {
            ha.cluster.sync_state.as_mut().unwrap().kind = SyncKind::Priority;
        }),
        ("nofailover", |ha| ha.config.tags.nofailover = true),
        ("priority-zero", |ha| ha.config.tags.failover_priority = 0),
        ("paused", |ha| ha.is_paused = true),
    ];
    for (label, change) in cases {
        let (mut ha, dcs, dir) = recampaign_fixture(
            &format!("recampaign-off-{label}"),
            None,
            Arc::new(PanicPeers),
            Arc::new(PanicLocal),
        );
        change(&mut ha);
        let result = ha.process_unhealthy_cluster().await;
        assert!(
            matches!(result, CycleResult::Follower(_)),
            "{label}: {result}"
        );
        assert_eq!(lock_held_by(&dcs), None, "{label}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
/// A node that is shown to be behind the latest timeline does not re-campaign
/// (strict eligibility), and neither does one under the operator override.
#[tokio::test]
async fn the_former_leader_needs_strict_timeline_eligibility() {
    let (mut ha, dcs, dir) = recampaign_fixture(
        "recampaign-behind",
        None,
        Arc::new(PanicPeers),
        Arc::new(PanicLocal),
    );
    ha.cluster.timeline = ClusterTimeline::Record {
        record: TimelineRecord {
            primary: "test_node".into(),
            ..test_record(3)
        },
        version: 1,
    };
    let result = ha.process_unhealthy_cluster().await;
    assert!(matches!(result, CycleResult::Follower(_)), "{result}");
    assert_eq!(lock_held_by(&dcs), None);
    assert!(!ha.recampaign_allowed());
    let _ = std::fs::remove_dir_all(&dir);
}
/// The re-campaign comes after the designated candidate and the recovery
/// candidate in the election order: it never takes an election that is
/// reserved for another node.
#[tokio::test]
async fn a_designated_candidate_is_not_preempted_by_the_former_leader() {
    let (mut ha, dcs, dir) = recampaign_fixture(
        "recampaign-designated",
        None,
        Arc::new(PanicPeers),
        Arc::new(PanicLocal),
    );
    ha.cluster.failover = Some(Failover {
        leader: Some("old".into()),
        candidate: Some("node3".into()),
        scheduled_at: None,
    });
    let result = ha.process_unhealthy_cluster().await;
    assert!(
        matches!(&result, CycleResult::Follower(m) if m.contains("deferring to designated candidate")),
        "{result}"
    );
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A leader the switchover asked to step down is not elected again.
#[tokio::test]
async fn the_switchover_leader_is_not_re_elected_by_the_window_rule() {
    let (mut ha, dcs, dir) = recampaign_fixture(
        "recampaign-switchover-leader",
        None,
        Arc::new(PanicPeers),
        Arc::new(PanicLocal),
    );
    ha.cluster.failover = Some(Failover {
        leader: Some("test_node".into()),
        candidate: None,
        scheduled_at: None,
    });
    let result = ha.process_unhealthy_cluster().await;
    assert!(matches!(result, CycleResult::Follower(_)), "{result}");
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A refused re-campaign with counter-evidence logs one ERROR, rate limited.
#[tokio::test]
async fn a_refused_re_campaign_with_counter_evidence_logs_the_error_once() {
    let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(ErrorCounter(errors.clone()));
    let (mut ha, _dcs, dir) = recampaign_fixture(
        "recampaign-error-once",
        None,
        Arc::new(FakePeers::new().ok("node2", 2, 101).ok("node3", 2, 100)),
        local(Some(2), 100),
    );
    for _ in 0..3 {
        let _ = ha.process_unhealthy_cluster().await;
    }
    assert_eq!(errors.load(std::sync::atomic::Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&dir);
}
/// A node that is a voter keeps today's rule: `q >= |V|` still refuses it.
#[tokio::test]
async fn a_voter_is_not_helped_by_the_window_rule() {
    let dcs = Arc::new(MockDcs::new());
    let setup = Setup {
        voters: "test_node,node2",
        quorum: 2,
        ..Setup::quorum()
    };
    let (mut ha, dir) = build(
        "recampaign-voter",
        setup,
        &dcs,
        local(Some(1), 100),
        Some(Arc::new(FakePeers::new().ok("node2", 1, 50))),
    );
    ha.cluster.sync_state.as_mut().unwrap().leader = "test_node".into();
    ha.cluster.timeline = ClusterTimeline::Record {
        record: TimelineRecord {
            primary: "test_node".into(),
            ..test_record(1)
        },
        version: 1,
    };
    let errors = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(ErrorCounter(errors));
    let result = ha.process_unhealthy_cluster().await;
    assert!(refused(&result).contains("InsufficientVotes"), "{result}");
    assert_eq!(lock_held_by(&dcs), None);
    let _ = std::fs::remove_dir_all(&dir);
}

fn pos(name: &str, timeline: u64, lsn: u64) -> WalPosition {
    WalPosition {
        name: name.to_string(),
        in_recovery: true,
        timeline,
        lsn,
    }
}

#[test]
fn uncounted_voter_is_named_with_timeline_lsn_and_reason() {
    use crate::quorum::AncestorEnd;
    let voters: crate::quorum::Names = ["node1", "node3"].iter().map(|s| s.to_string()).collect();
    let ancestors = [AncestorEnd {
        timeline: 91,
        switchpoint: 0x57366D8,
    }];
    let note = super::super::vote::uncounted_voters_note(
        &pos("node1", 92, 0x57563D0),
        &voters,
        &[pos("node3", 91, 0x57546B0)],
        &ancestors,
    );
    assert!(
        note.contains("node3 answered but was not counted"),
        "{note}"
    );
    assert!(note.contains("timeline 91 at 0/57546B0"), "{note}");
    assert!(note.contains("0/57366D8"), "{note}");
}

#[test]
fn counted_or_unrelated_answers_add_no_note() {
    use crate::quorum::AncestorEnd;
    let voters: crate::quorum::Names = ["node1", "node3"].iter().map(|s| s.to_string()).collect();
    let ancestors = [AncestorEnd {
        timeline: 91,
        switchpoint: 0x57366D8,
    }];
    let candidate = pos("node1", 92, 0x57563D0);
    let note = |answers: &[WalPosition]| {
        super::super::vote::uncounted_voters_note(&candidate, &voters, answers, &ancestors)
    };
    // A prefix on the older timeline counts.
    assert_eq!(note(&[pos("node3", 91, 0x57366D0)]), "");
    // Same timeline counts.
    assert_eq!(note(&[pos("node3", 92, 0x57563D0)]), "");
    // A non-voter is not a voter that failed to count.
    assert_eq!(note(&[pos("node2", 91, 0x57546B0)]), "");
}

// ─────────────────── A standby whose replay is stuck ───────────────────

mod stuck_replay {
    use super::super::fake_pg::{FakePg, Reply};
    use super::*;

    /// A standby's answer to the replica WAL query: `receive` and `replay` are
    /// LSNs in bytes, no receiver is streaming, replay is not delayed.
    async fn standby_pg(receive: u64, replay: u64) -> FakePg {
        FakePg::start(vec![
            (
                "pg_is_in_recovery",
                Reply::Rows(vec!["pg_is_in_recovery"], vec![vec!["t".into()]]),
            ),
            (
                "pg_last_wal_receive_lsn",
                Reply::Rows(
                    vec!["c"; 10],
                    vec![vec![
                        receive.to_string(),
                        replay.to_string(),
                        "1".into(),
                        String::new(),
                        String::new(),
                        "2026-12-22 10:00:00+00".into(),
                        String::new(),
                        String::new(),
                        "f".into(),
                        "0".into(),
                    ]],
                ),
            ),
        ])
        .await
    }

    /// Received 0/407E000, replayed only 0/404B7D0.
    const RECEIVED: u64 = 0x407_E000;
    const REPLAYED: u64 = 0x404_B7D0;

    /// Samples the standby until its replay counts as stuck (a zero bound:
    /// the second sample with the same replay position latches).
    async fn make_stuck(ha: &Ha) {
        ha.postgresql.set_replay_stuck_after(Duration::ZERO);
        let _ = ha.postgresql.wal_status().await;
        let err = ha.postgresql.wal_status().await.unwrap_err().to_string();
        assert!(err.contains("replay stuck"), "{err}");
        assert!(ha.postgresql.replay_stuck());
    }

    fn quorum_ha(label: &str, port: u16, peers: FakePeers) -> (Ha, PathBuf) {
        let dcs = Arc::new(MockDcs::new());
        // The own probe is the HA engine's real one, on the fake server.
        let probe: Arc<dyn LiveWalProbe> = Arc::new(FakeLocal(Err("replaced below".into())));
        let (mut ha, dir) = build_on_port(
            label,
            Setup::quorum(),
            &dcs,
            probe,
            Some(Arc::new(FakePeersView(peers))),
            port,
        );
        ha.set_local_wal_probe(Arc::new(ha.postgresql.live_wal_probe()));
        (ha, dir)
    }

    #[tokio::test]
    async fn the_own_vote_probe_refuses_while_replay_is_stuck() {
        let pg = standby_pg(RECEIVED, REPLAYED).await;
        let peers = FakePeers::new().ok("node2", 1, 50).ok("node3", 1, 50);
        let (ha, dir) = quorum_ha("stuck-own-vote", pg.port, peers);
        // Not stuck yet: the same node, same answers, gets its vote.
        assert!(
            !matches!(ha.quorum_vote().await, VoteGate::Refuse(ref m) if m.contains("own WAL")),
            "a standby that has not been still for the bound is not refused"
        );
        make_stuck(&ha).await;
        match ha.quorum_vote().await {
            VoteGate::Refuse(m) => {
                assert!(m.contains("own WAL unreadable"), "{m}");
                assert!(m.contains("replay stuck"), "{m}");
            }
            _ => panic!("a stuck standby must refuse its own vote"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn the_live_probe_that_serves_wal_and_vote_fails_while_replay_is_stuck() {
        let pg = standby_pg(RECEIVED, REPLAYED).await;
        let (ha, dir) = quorum_ha("stuck-live-probe", pg.port, FakePeers::new());
        let probe = ha.postgresql.live_wal_probe();
        assert!(probe.probe().await.is_ok());
        make_stuck(&ha).await;
        // A handle taken before or after sees the shared state.
        assert!(probe.probe().await.is_err());
        assert!(ha.postgresql.live_wal_probe().probe().await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_stuck_peer_is_not_counted_as_a_voter() {
        // node2 is stuck: its /vote answers 503 and its record is `unknown`.
        // node3 is healthy but behind. q = 1 needs one answer from the others.
        let pg = standby_pg(100, 100).await;
        let peers = FakePeers::new()
            .err("node2", PeerProbeError::Status(503))
            .err("node3", PeerProbeError::Status(503));
        let (ha, dir) = quorum_ha("stuck-peer-503", pg.port, peers);
        match ha.quorum_vote().await {
            VoteGate::Refuse(m) => assert!(m.contains("InsufficientVotes"), "{m}"),
            _ => panic!("refused voters must not make the quorum"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_stuck_member_record_is_not_a_vote_target() {
        let dcs = Arc::new(MockDcs::new());
        let peers = Arc::new(FakePeers::new().ok("node3", 1, 50));
        let mut setup = Setup::quorum();
        // What a stuck node publishes: state unknown, no WAL position.
        setup.members[1] = Member {
            state: MemberState::Unknown,
            wal_position: None,
            ..member_at("node2", 0)
        };
        let (ha, dir) = build(
            "stuck-record",
            setup,
            &dcs,
            local(Some(1), 100),
            Some(peers.clone()),
        );
        let _ = ha.quorum_vote().await;
        let _ = std::fs::remove_dir_all(&dir);
        let asked: Vec<String> = peers
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(name, _)| name.clone())
            .collect();
        assert_eq!(asked, vec!["node3".to_string()]);
    }
}
