//! In-process multi-node tests for node identity: first bootstrap by the
//! smallest id, adoption of the cluster id, restarts and refusals.
use super::*;
use crate::raft_dcs::{BootstrapError, BootstrapStep};
use std::path::Path;
use std::time::Duration;

/// The multi-node tests here run one at a time. Each runs three persistent
/// nodes that fsync on every Raft write; run together, and next to the crash
/// cluster tests, they slow the disk enough to miss election timeouts.
pub(super) static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(super) fn test_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("pg-ha-identity-{}-{label}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

pub(super) async fn open(name: &str, dir: &Path) -> RaftDcs {
    RaftDcs::open_persistent(
        name.into(),
        "identity".into(),
        "service".into(),
        30,
        10,
        15,
        dir.to_path_buf(),
        None,
    )
    .await
    .expect("open node")
}

/// Design premise: openraft 0.9.24 accepts replication on a node that never
/// called `initialize`. The leader's two-voter quorum needs that node's
/// acknowledgement, so a committed write proves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_that_never_called_initialize_accepts_replication() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let base = test_dir("premise");
    let mut listeners = Vec::new();
    for _ in 0..2 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<String> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect();
    let mut nodes = Vec::new();
    let mut servers = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let dcs = open(&format!("node{i}"), &base.join(format!("n{i}"))).await;
        let router = crate::raft_router(dcs.raft().clone(), dcs.store().clone(), Vec::new());
        servers.push(tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        }));
        nodes.push(Arc::new(dcs));
    }
    let ids: Vec<NodeId> = nodes.iter().map(|n| n.identity().node_id).collect();
    assert_ne!(ids[0], ids[1]);
    assert!(nodes[1].store().is_pristine().await);
    assert!(nodes[1].raft().metrics().borrow().current_leader.is_none());

    // Only node 0 initializes, with both voters.
    let members = vec![(ids[0], addrs[0].clone()), (ids[1], addrs[1].clone())];
    nodes[0].bootstrap_cluster(&members).await.unwrap();
    nodes[0].wait_for_leader(20).await.unwrap();
    let ok = nodes[0]
        .propose(Request::Set {
            key: "/identity/service/premise".into(),
            value: "replicated".into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(ok, Ok(Response::Ok { .. })), "{ok:?}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let on_b = nodes[1].store().get("/identity/service/premise").await;
        if on_b.is_some_and(|e| e.value == "replicated") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node 1 never received the entry"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        nodes[1].raft().metrics().borrow().current_leader,
        Some(ids[0])
    );
    assert!(!nodes[1].store().is_pristine().await);
    for s in servers {
        s.abort();
    }
    for n in &nodes {
        let _ = n.raft().shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

pub(super) const SCOPE_KEY: &str = "/identity/service/probe";

pub(super) struct TestNode {
    pub(super) dcs: Arc<RaftDcs>,
    pub(super) dir: PathBuf,
    pub(super) addr: String,
    /// Configured Raft addresses, itself included, sorted.
    pub(super) configured: Vec<String>,
    pub(super) server: tokio::task::JoinHandle<()>,
}

impl TestNode {
    /// Start a node on `addr` whose configuration lists `configured`.
    pub(super) async fn start(
        name: &str,
        dir: &Path,
        addr: &str,
        configured: Vec<String>,
    ) -> TestNode {
        let mut tries = 0;
        let listener = loop {
            match tokio::net::TcpListener::bind(addr).await {
                Ok(l) => break l,
                Err(e) if tries < 50 => {
                    tries += 1;
                    let _ = e;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("cannot bind {addr}: {e}"),
            }
        };
        let dcs = open(name, dir).await;
        let router =
            crate::raft_router(dcs.raft().clone(), dcs.store().clone(), configured.clone());
        let server = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });
        TestNode {
            dcs: Arc::new(dcs),
            dir: dir.to_path_buf(),
            addr: addr.to_string(),
            configured,
            server,
        }
    }

    pub(super) fn partners(&self) -> Vec<String> {
        self.configured
            .iter()
            .filter(|a| **a != self.addr)
            .cloned()
            .collect()
    }

    async fn step(&self) -> std::result::Result<BootstrapStep, BootstrapError> {
        self.dcs
            .first_bootstrap_step(&self.addr, &self.partners())
            .await
    }

    /// Stop the node but keep the handle (its data stays where it is).
    pub(super) async fn stop_ref(&mut self) -> (PathBuf, String, Vec<String>) {
        self.server.abort();
        let _ = (&mut self.server).await;
        let _ = self.dcs.raft().shutdown().await;
        (self.dir.clone(), self.addr.clone(), self.configured.clone())
    }

    pub(super) async fn stop(self) -> (PathBuf, String, Vec<String>) {
        self.server.abort();
        let _ = self.server.await;
        let _ = self.dcs.raft().shutdown().await;
        (self.dir, self.addr, self.configured)
    }
}

/// Free local addresses, sorted like a configuration lists them.
pub(super) async fn free_addrs(n: usize) -> Vec<String> {
    let mut listeners = Vec::new();
    for _ in 0..n {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let mut addrs: Vec<String> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect();
    addrs.sort();
    addrs
}

pub(super) async fn start_three(label: &str) -> (PathBuf, Vec<TestNode>) {
    let base = test_dir(label);
    let addrs = free_addrs(3).await;
    let mut nodes = Vec::new();
    for (i, addr) in addrs.iter().enumerate() {
        nodes.push(
            TestNode::start(
                &format!("node{i}"),
                &base.join(format!("n{i}")),
                addr,
                addrs.clone(),
            )
            .await,
        );
    }
    (base, nodes)
}

pub(super) fn leader_of(n: &TestNode) -> Option<NodeId> {
    n.dcs.raft().metrics().borrow().current_leader
}

/// Poll the first bootstrap like `main` does until every node sees the same
/// leader. Returns how many nodes called `initialize`.
pub(super) async fn form_cluster(nodes: &[TestNode]) -> usize {
    let mut initialized = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let leaders: Vec<_> = nodes.iter().map(leader_of).collect();
        if leaders[0].is_some() && leaders.iter().all(|l| *l == leaders[0]) {
            return initialized;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "cluster did not form: {leaders:?}"
        );
        // All pristine nodes take their step at the same moment, as separate
        // processes do: only the smallest id may initialize.
        let mut round = tokio::task::JoinSet::new();
        for n in nodes {
            if n.dcs.store().is_pristine().await {
                let (dcs, addr, partners) = (n.dcs.clone(), n.addr.clone(), n.partners());
                round.spawn(async move { dcs.first_bootstrap_step(&addr, &partners).await });
            }
        }
        while let Some(done) = round.join_next().await {
            match done.unwrap() {
                Ok(BootstrapStep::Initialized { .. }) => initialized += 1,
                Ok(BootstrapStep::Waiting(_) | BootstrapStep::WaitingForAdd(_)) => {}
                Err(e) => panic!("bootstrap refused: {e}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

pub(super) async fn put(node: &TestNode, value: &str) {
    let r = node
        .dcs
        .propose(Request::Set {
            key: SCOPE_KEY.into(),
            value: value.into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(r, Ok(Response::Ok { .. })), "{r:?}");
}

pub(super) async fn wait_value(node: &TestNode, value: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if node
            .dcs
            .store()
            .get(SCOPE_KEY)
            .await
            .is_some_and(|e| e.value == value)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} never saw {value}",
            node.addr
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(super) fn voters(n: &TestNode) -> std::collections::BTreeSet<NodeId> {
    n.dcs
        .raft()
        .metrics()
        .borrow()
        .membership_config
        .membership()
        .voter_ids()
        .collect()
}

/// Three fresh nodes with random ids form a cluster through identify: exactly
/// one `initialize`, the same cluster id on every node's disk, and the ids
/// are not the position-derived 1..=3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_fresh_nodes_bootstrap_exactly_once_and_share_one_cluster_id() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("form").await;
    let ids: Vec<NodeId> = nodes.iter().map(|n| n.dcs.identity().node_id).collect();
    assert!(
        ids.iter().all(|i| *i > 3),
        "ids look position-derived: {ids:x?}"
    );
    assert_eq!(
        ids.iter().collect::<std::collections::BTreeSet<_>>().len(),
        3
    );
    assert!(nodes.iter().all(|n| n.dcs.identity().cluster_id.is_none()));

    assert_eq!(form_cluster(&nodes).await, 1, "exactly one initialize");
    put(&nodes[0], "one").await;
    for n in &nodes {
        wait_value(n, "one").await;
    }
    assert_eq!(voters(&nodes[0]), ids.iter().copied().collect());

    // Every node has the cluster id on disk once its first RPC was handled.
    let cluster_id = nodes[0].dcs.identity().cluster_id;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while nodes
        .iter()
        .any(|n| n.dcs.identity().cluster_id != cluster_id)
    {
        assert!(tokio::time::Instant::now() < deadline, "adoption missing");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(cluster_id.is_some());
    let mut dirs = Vec::new();
    for n in nodes {
        dirs.push(n.stop().await.0);
    }
    for (dir, id) in dirs.iter().zip(&ids) {
        let reopened = MemStore::new_persistent(dir.clone()).expect("reopen");
        assert_eq!(reopened.identity().node_id, *id);
        assert_eq!(reopened.identity().cluster_id, cluster_id, "WAL cluster id");
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// Stopping every node and starting them again keeps ids, cluster id and
/// membership; a single restarted node catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_restart_keeps_ids_cluster_id_and_membership() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("restart").await;
    form_cluster(&nodes).await;
    put(&nodes[0], "before").await;
    for n in &nodes {
        wait_value(n, "before").await;
    }
    let before: Vec<_> = nodes.iter().map(|n| n.dcs.identity()).collect();
    let members = voters(&nodes[0]);
    let mut stopped = Vec::new();
    for n in nodes {
        stopped.push(n.stop().await);
    }

    let mut nodes = Vec::new();
    for (i, (dir, addr, configured)) in stopped.into_iter().enumerate() {
        nodes.push(TestNode::start(&format!("node{i}"), &dir, &addr, configured).await);
    }
    let after: Vec<_> = nodes.iter().map(|n| n.dcs.identity()).collect();
    assert_eq!(after, before);
    // The metrics follow the loaded state a moment after the node starts.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !nodes.iter().all(has_log) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "Raft state is not loaded from disk"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    nodes[0].dcs.wait_for_leader(30).await.unwrap();
    assert_eq!(voters(&nodes[0]), members);

    // One node restarts and catches up.
    let leader = nodes
        .iter()
        .position(|n| Some(n.dcs.identity().node_id) == leader_of(&nodes[0]))
        .unwrap();
    let follower = (leader + 1) % 3;
    let (dir, addr, configured) = nodes.remove(follower).stop().await;
    put(
        &nodes[if follower < leader {
            leader - 1
        } else {
            leader
        }],
        "after",
    )
    .await;
    let back = TestNode::start("restarted", &dir, &addr, configured).await;
    assert_eq!(back.dcs.identity(), before[follower]);
    wait_value(&back, "after").await;
    assert_eq!(voters(&back), members);

    let _ = back.stop().await;
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

fn has_log(n: &TestNode) -> bool {
    n.dcs.raft().metrics().borrow().last_log_index.is_some()
}

/// Nodes configured with different address lists both refuse, and neither
/// initializes a cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn differing_address_lists_refuse_and_nobody_bootstraps() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let base = test_dir("differ");
    let live = free_addrs(2).await;
    let a_list = vec![live[0].clone(), live[1].clone(), "127.0.0.1:1".to_string()];
    let b_list = vec![live[0].clone(), live[1].clone(), "127.0.0.1:2".to_string()];
    let a = TestNode::start("a", &base.join("a"), &live[0], a_list).await;
    let b = TestNode::start("b", &base.join("b"), &live[1], b_list).await;
    for n in [&a, &b] {
        match n.step().await {
            Err(BootstrapError::Refused(why)) => {
                assert!(why.contains("address lists differ"), "{why}")
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    for n in [&a, &b] {
        assert!(n.dcs.store().is_pristine().await);
        assert!(n.dcs.store().identity().cluster_id.is_none());
        assert!(leader_of(n).is_none());
    }
    let _ = a.stop().await;
    let _ = b.stop().await;
    let _ = std::fs::remove_dir_all(&base);
}

/// Short timing so the tests pass the window in well under a second.
fn quick() -> crate::raft_dcs::FirstBootstrapTiming {
    crate::raft_dcs::FirstBootstrapTiming {
        poll: Duration::from_millis(100),
        window: Duration::from_millis(400),
        reminder: Duration::from_millis(200),
    }
}

fn drive(n: &TestNode) -> tokio::task::JoinHandle<std::result::Result<(), BootstrapError>> {
    let (dcs, addr, partners) = (n.dcs.clone(), n.addr.clone(), n.partners());
    tokio::spawn(async move { dcs.drive_first_bootstrap(&addr, &partners, quick()).await })
}

/// Two nodes poll past the window while the third is down: nothing forms and
/// nothing stops. When the third node starts later, the cluster forms.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_arriving_after_the_window_makes_the_cluster_form() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let base = test_dir("late");
    let addrs = free_addrs(3).await;
    let mut nodes = Vec::new();
    let mut drives = Vec::new();
    for (i, addr) in addrs.iter().take(2).enumerate() {
        let n = TestNode::start(
            &format!("node{i}"),
            &base.join(format!("n{i}")),
            addr,
            addrs.clone(),
        )
        .await;
        drives.push(drive(&n));
        nodes.push(n);
    }
    tokio::time::sleep(quick().window + Duration::from_millis(600)).await;
    assert!(drives.iter().all(|d| !d.is_finished()), "polling stopped");
    assert!(nodes.iter().all(|n| leader_of(n).is_none()));
    assert!(nodes.iter().all(|n| n.dcs.identity().cluster_id.is_none()));
    let late = TestNode::start("node2", &base.join("n2"), &addrs[2], addrs.clone()).await;
    drives.push(drive(&late));
    nodes.push(late);
    for d in drives {
        let r = tokio::time::timeout(Duration::from_secs(60), d)
            .await
            .expect("drive did not finish")
            .unwrap();
        assert!(r.is_ok(), "{r:?}");
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let leaders: Vec<_> = nodes.iter().map(leader_of).collect();
        if leaders[0].is_some() && leaders.iter().all(|l| *l == leaders[0]) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "cluster did not form: {leaders:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    put(&nodes[0], "late").await;
    for n in &nodes {
        wait_value(n, "late").await;
    }
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A refusal that appears only after the window, when a late node with a
/// different address list shows up, still ends the polling with an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refusal_during_background_polling_still_refuses() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let base = test_dir("late-refuse");
    let live = free_addrs(2).await;
    let a_list = vec![live[0].clone(), live[1].clone(), "127.0.0.1:1".to_string()];
    let b_list = vec![live[0].clone(), live[1].clone(), "127.0.0.1:2".to_string()];
    let a = TestNode::start("a", &base.join("a"), &live[0], a_list).await;
    let a_drive = drive(&a);
    tokio::time::sleep(quick().window + Duration::from_millis(600)).await;
    assert!(
        !a_drive.is_finished(),
        "polling stopped before the late node"
    );
    let b = TestNode::start("b", &base.join("b"), &live[1], b_list).await;
    let r = tokio::time::timeout(Duration::from_secs(30), a_drive)
        .await
        .expect("refusal did not come")
        .unwrap();
    match r {
        Err(BootstrapError::Refused(why)) => {
            assert!(why.contains("address lists differ"), "{why}")
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(a.dcs.store().is_pristine().await);
    let _ = a.stop().await;
    let _ = b.stop().await;
    let _ = std::fs::remove_dir_all(&base);
}

/// A data directory copied to a second node gives it the first node's id;
/// identify reports the collision and neither node bootstraps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copied_data_dir_is_refused_as_an_id_collision() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let base = test_dir("copy");
    let addrs = free_addrs(2).await;
    let dir_a = base.join("a");
    let dir_b = base.join("b");
    drop(open("a", &dir_a).await);
    std::fs::create_dir_all(&dir_b).unwrap();
    std::fs::copy(dir_a.join("raft_log.wal"), dir_b.join("raft_log.wal")).unwrap();
    let a = TestNode::start("a", &dir_a, &addrs[0], addrs.clone()).await;
    let b = TestNode::start("b", &dir_b, &addrs[1], addrs.clone()).await;
    assert_eq!(a.dcs.identity().node_id, b.dcs.identity().node_id);
    for n in [&a, &b] {
        match n.step().await {
            Err(BootstrapError::Refused(why)) => {
                assert!(why.contains("node_id collision"), "{why}")
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
        assert!(n.dcs.store().is_pristine().await);
    }
    let _ = a.stop().await;
    let _ = b.stop().await;
    let _ = std::fs::remove_dir_all(&base);
}

/// A pristine node adopts the cluster id of the first Raft RPC that carries
/// one (for this node) and has it in its WAL; other ids are refused with 409
/// afterwards, and requests without both identity headers adopt nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_rpc_with_a_cluster_id_is_adopted_and_recorded() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let base = test_dir("adopt");
    let addrs = free_addrs(2).await;
    let node = TestNode::start("a", &base.join("a"), &addrs[0], addrs.clone()).await;
    let client = reqwest::Client::new();
    let vote = format!("http://{}/raft/vote", node.addr);
    let id: u128 = 0x1234_5678_9abc_def0_1122_3344_5566_7788;
    let hex = format!("{id:032x}");
    let own = format!("{:016x}", node.dcs.identity().node_id);
    let post = |target: Option<&str>, cluster: Option<&str>| {
        let mut req = client.post(&vote).body("{}");
        if let Some(t) = target {
            req = req.header(crate::network::TARGET_ID_HEADER, t);
        }
        if let Some(c) = cluster {
            req = req.header(crate::network::CLUSTER_ID_HEADER, c);
        }
        req.send()
    };

    // Missing headers: nothing is adopted.
    assert_eq!(post(None, None).await.unwrap().status(), 409);
    assert_eq!(post(None, Some(&hex)).await.unwrap().status(), 409);
    assert_eq!(post(Some(&own), None).await.unwrap().status(), 409);
    assert_eq!(node.dcs.identity().cluster_id, None);
    // Malformed headers (cluster id, then target id).
    assert_eq!(
        post(Some(&own), Some("nothex")).await.unwrap().status(),
        400
    );
    assert_eq!(
        post(Some("nothex"), Some(&hex)).await.unwrap().status(),
        400
    );
    assert_eq!(node.dcs.identity().cluster_id, None);
    // Valid headers: adopted before the (here invalid) body is looked at.
    let r = post(Some(&own), Some(&hex)).await.unwrap();
    assert_ne!(r.status(), 409);
    assert_eq!(node.dcs.identity().cluster_id, Some(id));
    // Another cluster id is refused; the held id stays.
    let other = format!("{:032x}", id + 1);
    let r = post(Some(&own), Some(&other)).await.unwrap();
    assert_eq!(r.status(), 409);
    assert!(r.text().await.unwrap().contains("cluster id mismatch"));
    assert_eq!(node.dcs.identity().cluster_id, Some(id));

    let (dir, _, _) = node.stop().await;
    let reopened = MemStore::new_persistent(dir).expect("reopen");
    assert_eq!(reopened.identity().cluster_id, Some(id));
    let _ = std::fs::remove_dir_all(&base);
}

/// The identify answer reports ids as hex strings, the configured addresses
/// and whether the node holds Raft state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn identify_reports_identity_pristine_and_membership() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("identify").await;
    let get = |addr: String| async move {
        reqwest::get(format!("http://{addr}/raft/identify"))
            .await
            .unwrap()
            .json::<crate::bootstrap::IdentifyResponse>()
            .await
            .unwrap()
    };
    let before = get(nodes[0].addr.clone()).await;
    assert_eq!(before.format_version, 1);
    assert_eq!(
        before.node_id,
        format!("{:016x}", nodes[0].dcs.identity().node_id)
    );
    assert_eq!(before.cluster_id, None);
    assert!(before.pristine);
    assert_eq!(before.addrs, nodes[0].configured);
    assert_eq!(before.member_ids, None);

    form_cluster(&nodes).await;
    put(&nodes[0], "x").await;
    for n in &nodes {
        wait_value(n, "x").await;
    }
    for n in &nodes {
        let after = get(n.addr.clone()).await;
        assert_eq!(
            after.cluster_id.as_deref().map(str::len),
            Some(32),
            "{after:?}"
        );
        assert!(!after.pristine);
        assert_eq!(after.member_ids.as_ref().map(Vec::len), Some(3));
    }
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A partner listed twice in the configuration is asked once; it is not
/// mistaken for a second node with the same id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_partner_addresses_are_not_an_id_collision() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("dup").await;
    for n in &nodes {
        let mut partners = n.partners();
        partners.extend(n.partners());
        let step = n.dcs.first_bootstrap_step(&n.addr, &partners).await;
        assert!(step.is_ok(), "{step:?}");
    }
    for n in &nodes {
        let _ = n.dcs.raft().shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// `touch_member` publishes the node's id (16 hex digits) in its member record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn touch_member_publishes_the_node_id() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("member").await;
    form_cluster(&nodes).await;
    let member = Member {
        name: "node0".into(),
        conn_url: "postgres://node0:5432/postgres".into(),
        api_url: "http://node0:8008".into(),
        state: MemberState::Running,
        role: MemberRole::Replica,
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
    };
    let value = serde_json::to_value(&member).unwrap();
    assert!(
        value["node_id"].is_null(),
        "the caller does not set the node id"
    );
    nodes[0].dcs.touch_member(&value).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let cluster = nodes[0].dcs.get_cluster().await.unwrap();
        if let Some(m) = cluster.members.iter().find(|m| m.name == "node0") {
            assert_eq!(
                m.node_id.as_deref(),
                Some(format!("{:016x}", nodes[0].dcs.identity().node_id).as_str())
            );
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "member not stored");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

// ─────────────── identity checks on every Raft RPC ───────────────

/// Status and body of a POST to `path` on `addr` with the given identity
/// headers and an empty JSON body (a request that passes the checks fails
/// later on the body, with something other than 409).
async fn raw_rpc(
    addr: &str,
    path: &str,
    target: Option<&str>,
    cluster: Option<&str>,
) -> (u16, String) {
    let mut req = reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .body("{}");
    if let Some(t) = target {
        req = req.header(crate::network::TARGET_ID_HEADER, t);
    }
    if let Some(c) = cluster {
        req = req.header(crate::network::CLUSTER_ID_HEADER, c);
    }
    let resp = req.send().await.unwrap();
    (
        resp.status().as_u16(),
        resp.text().await.unwrap_or_default(),
    )
}

fn hex_node(n: &TestNode) -> String {
    format!("{:016x}", n.dcs.identity().node_id)
}

fn hex_cluster(n: &TestNode) -> String {
    format!("{:032x}", n.dcs.identity().cluster_id.unwrap())
}

const RPC_PATHS: [&str; 4] = [
    "/raft/vote",
    "/raft/append",
    "/raft/snapshot",
    "/raft/client-write",
];

/// Every 409 case of the identity check, on every RPC route, on a running
/// cluster; the same request with correct headers is not refused, and
/// identify answers without any header.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rpc_without_matching_identity_headers_gets_409() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("headers").await;
    form_cluster(&nodes).await;
    put(&nodes[0], "x").await;
    for n in &nodes {
        wait_value(n, "x").await;
    }
    let victim = &nodes[1];
    let (own, cluster) = (hex_node(victim), hex_cluster(victim));
    let wrong_target = hex_node(&nodes[2]);
    let wrong_cluster = format!("{:032x}", victim.dcs.identity().cluster_id.unwrap() ^ 1);
    for path in RPC_PATHS {
        let cases: [(&str, Option<&str>, Option<&str>, &str); 7] = [
            ("no headers", None, None, "missing x-pg-ha-target-id"),
            (
                "no target id",
                None,
                Some(&cluster),
                "missing x-pg-ha-target-id",
            ),
            (
                "no cluster id",
                Some(&own),
                None,
                "missing x-pg-ha-cluster-id",
            ),
            (
                "another node's id",
                Some(&wrong_target),
                Some(&cluster),
                "target node id mismatch",
            ),
            (
                "another cluster",
                Some(&own),
                Some(&wrong_cluster),
                "cluster id mismatch",
            ),
            (
                "wrong target and wrong cluster",
                Some(&wrong_target),
                Some(&wrong_cluster),
                "target node id mismatch",
            ),
            (
                "missing cluster, wrong target",
                Some(&wrong_target),
                None,
                "target node id mismatch",
            ),
        ];
        for (label, target, cluster, reason) in cases {
            let (status, body) = raw_rpc(&victim.addr, path, target, cluster).await;
            assert_eq!(status, 409, "{path} {label}: {body}");
            assert!(body.contains(reason), "{path} {label}: {body}");
        }
        // Negative control: the right headers pass the check (the empty body
        // is then refused as a bad request, not as a conflict).
        let (status, body) = raw_rpc(&victim.addr, path, Some(&own), Some(&cluster)).await;
        assert_ne!(status, 409, "{path} with matching headers: {body}");
    }
    // Identify is not behind the headers.
    let r = reqwest::get(format!("http://{}/raft/identify", victim.addr))
        .await
        .unwrap();
    assert!(r.status().is_success());
    // Nothing above changed the cluster.
    put(&nodes[0], "y").await;
    for n in &nodes {
        wait_value(n, "y").await;
    }
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A node with Raft state and no cluster id (only possible in memory mode
/// here, a persistent one refuses to start) answers 409 and adopts nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_with_raft_state_but_no_cluster_id_refuses_rpcs() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let addr = free_addrs(1).await.remove(0);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    let dcs = RaftDcs::new(
        77,
        "mem".into(),
        "identity".into(),
        "service".into(),
        30,
        10,
        15,
        None,
        None,
    )
    .await
    .unwrap();
    let router = crate::raft_router(dcs.raft().clone(), dcs.store().clone(), Vec::new());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    // Raft state without going through bootstrap_cluster (which records a
    // cluster id).
    let mut members = BTreeMap::new();
    members.insert(77, BasicNode::new(&addr));
    dcs.raft().initialize(members).await.unwrap();
    dcs.wait_for_leader(20).await.unwrap();
    assert!(!dcs.store().is_pristine().await);
    assert_eq!(dcs.identity().cluster_id, None);

    let (status, body) = raw_rpc(
        &addr,
        "/raft/append",
        Some(&format!("{:016x}", 77)),
        Some(&format!("{:032x}", 5)),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("Raft state but no cluster id"), "{body}");
    assert_eq!(dcs.identity().cluster_id, None, "nothing adopted");
    server.abort();
    let _ = dcs.raft().shutdown().await;
}

/// Rejections are logged at ERROR at most once per peer per interval; the
/// others are only counted. The 409 answers do not change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejections_are_logged_once_per_peer_and_interval() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let base = test_dir("ratelimit");
    let addr = free_addrs(1).await.remove(0);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    let dcs = open("a", &base.join("a")).await;
    let limiter = Arc::new(crate::raft_server::RejectLog::new(Duration::from_secs(1)));
    let router = crate::raft_server::raft_router_with(
        dcs.raft().clone(),
        dcs.store().clone(),
        Vec::new(),
        limiter.clone(),
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await;
    });
    for _ in 0..20 {
        let (status, _) = raw_rpc(&addr, "/raft/append", None, None).await;
        assert_eq!(status, 409);
    }
    assert_eq!((limiter.logged(), limiter.suppressed()), (1, 19));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let (status, _) = raw_rpc(&addr, "/raft/vote", None, None).await;
    assert_eq!(status, 409);
    assert_eq!((limiter.logged(), limiter.suppressed()), (2, 19));
    server.abort();
    let _ = dcs.raft().shutdown().await;
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn reject_log_is_per_peer() {
    let log = crate::raft_server::RejectLog::new(Duration::from_secs(30));
    let t0 = std::time::Instant::now();
    assert!(log.should_log("10.0.0.1", t0));
    assert!(!log.should_log("10.0.0.1", t0 + Duration::from_secs(29)));
    assert!(log.should_log("10.0.0.2", t0 + Duration::from_secs(1)));
    assert!(log.should_log("10.0.0.1", t0 + Duration::from_secs(30)));
}

/// A follower's write is forwarded to the leader with the identity headers
/// and commits; the leader's own replication keeps working next to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forwarded_write_from_a_follower_passes_the_identity_check() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("forward").await;
    form_cluster(&nodes).await;
    let leader = nodes
        .iter()
        .position(|n| Some(n.dcs.identity().node_id) == leader_of(&nodes[0]))
        .unwrap();
    let follower = (leader + 1) % 3;
    put(&nodes[follower], "forwarded").await;
    for n in &nodes {
        wait_value(n, "forwarded").await;
    }
    // Negative control: the same forward without headers is refused.
    let url = format!("{}/raft/client-write", nodes[leader].addr);
    let r = reqwest::Client::new()
        .post(format!("http://{url}"))
        .json(&Request::Set {
            key: SCOPE_KEY.into(),
            value: "no headers".into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 409);
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A follower that missed entries behind a purged log gets the snapshot, with
/// the identity headers, and catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_install_passes_the_identity_check() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, mut nodes) = start_three("snapshot").await;
    form_cluster(&nodes).await;
    put(&nodes[0], "before").await;
    for n in &nodes {
        wait_value(n, "before").await;
    }
    let leader = nodes
        .iter()
        .position(|n| Some(n.dcs.identity().node_id) == leader_of(&nodes[0]))
        .unwrap();
    let follower = (leader + 1) % 3;
    let (dir, addr, configured) = nodes[follower].stop_ref().await;
    for i in 0..5 {
        put(&nodes[leader], &format!("missed-{i}")).await;
    }
    put(&nodes[leader], "after").await;
    let raft = nodes[leader].dcs.raft().clone();
    raft.trigger().snapshot().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let upto = loop {
        let m = raft.metrics().borrow().clone();
        if let Some(s) = m.snapshot {
            break s;
        }
        assert!(tokio::time::Instant::now() < deadline, "no snapshot built");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    raft.trigger().purge_log(upto.index).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while raft
        .metrics()
        .borrow()
        .purged
        .is_none_or(|p| p.index < upto.index)
    {
        assert!(tokio::time::Instant::now() < deadline, "log not purged");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let back = TestNode::start("back", &dir, &addr, configured).await;
    wait_value(&back, "after").await;
    // It did not get the purged entries one by one: it holds a snapshot.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while back.dcs.raft().metrics().borrow().snapshot.is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never installed the snapshot"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    nodes[follower] = back;
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A node that has a cluster id compares it with the partners that answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_refuses_a_cluster_id_that_differs_from_a_reachable_peer() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, nodes) = start_three("startup-cid").await;
    form_cluster(&nodes).await;
    put(&nodes[0], "x").await;
    for n in &nodes {
        wait_value(n, "x").await;
    }
    let partners = nodes[0].partners();
    // Negative control: a member of the cluster passes.
    nodes[0]
        .dcs
        .check_peer_cluster_ids(&partners)
        .await
        .unwrap();

    // A data directory of another cluster, and nobody else to compare with.
    let foreign_dir = base.join("foreign");
    let foreign = open("foreign", &foreign_dir).await;
    foreign.store().adopt_cluster_id(0xabcdef).await.unwrap();
    let err = foreign
        .check_peer_cluster_ids(&partners)
        .await
        .expect_err("a foreign cluster id must be refused");
    assert!(
        err.contains(&format!("{:032x}", 0xabcdefu128))
            && err.contains(&hex_cluster(&nodes[0]))
            && err.contains("refusing to start"),
        "{err}"
    );
    // Partners that are down do not block the start.
    let dead = vec!["127.0.0.1:1".to_string(), "127.0.0.1:2".to_string()];
    foreign.check_peer_cluster_ids(&dead).await.unwrap();
    // A node without a cluster id is not checked here (the bootstrap does it).
    let fresh = open("fresh", &base.join("fresh")).await;
    fresh.check_peer_cluster_ids(&partners).await.unwrap();
    for d in [&foreign, &fresh] {
        let _ = d.raft().shutdown().await;
    }
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A node whose own id is listed in the membership under another address
/// than `raft.self_addr` refuses to start; the right address passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_refuses_an_own_address_that_differs_from_the_membership() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, mut nodes) = start_three("startup-addr").await;
    form_cluster(&nodes).await;
    put(&nodes[0], "x").await;
    for n in &nodes {
        wait_value(n, "x").await;
    }
    let node = nodes.remove(1);
    let (dir, addr, configured) = node.stop().await;
    let moved = free_addrs(1).await.remove(0);
    let back = TestNode::start("moved", &dir, &moved, configured.clone()).await;
    let err = back
        .dcs
        .check_own_address(&moved)
        .await
        .expect_err("a changed address must be refused");
    assert!(
        err.contains(&format!("at {addr} but raft.self_addr is {moved}"))
            && err.contains("changing a node's address is not supported yet"),
        "{err}"
    );
    let _ = back.stop().await;
    // Negative control: the same data directory at its own address passes.
    let same = TestNode::start("same", &dir, &addr, configured).await;
    same.dcs.check_own_address(&addr).await.unwrap();
    let _ = same.stop().await;
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// A node whose data directory was lost starts with a new id. Leader traffic
/// that reaches it first (addressed to its old id, carrying the cluster id)
/// is refused and adopts nothing; the node then waits to be added (it does
/// not exit) and the other two keep serving.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_data_dir_does_not_adopt_the_leaders_cluster_id_and_waits_to_be_added() {
    let _serial = ONE_AT_A_TIME.lock().await;
    let (base, mut nodes) = start_three("lost-dir").await;
    form_cluster(&nodes).await;
    put(&nodes[0], "x").await;
    for n in &nodes {
        wait_value(n, "x").await;
    }
    let leader = nodes
        .iter()
        .position(|n| Some(n.dcs.identity().node_id) == leader_of(&nodes[0]))
        .unwrap();
    let lost = (leader + 1) % 3;
    let old_id = hex_node(&nodes[lost]);
    let cluster = hex_cluster(&nodes[lost]);
    let cluster_id = nodes[lost].dcs.identity().cluster_id.unwrap();
    let (dir, addr, configured) = nodes[lost].stop_ref().await;
    std::fs::remove_dir_all(&dir).unwrap();
    // Negative control: the data directory is gone, and a restart with it
    // would have kept the id.
    let fresh = TestNode::start("fresh", &dir, &addr, configured).await;
    assert_ne!(hex_node(&fresh), old_id, "a new id was generated");
    assert!(fresh.dcs.store().is_pristine().await);

    // The leader's RPCs arrive before any identify exchange of the new node.
    let (status, body) = raw_rpc(&addr, "/raft/append", Some(&old_id), Some(&cluster)).await;
    assert_eq!(status, 409, "{body}");
    assert!(body.contains("target node id mismatch"), "{body}");
    // And the real leader keeps sending its heartbeats for a while.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(fresh.dcs.identity().cluster_id, None, "cluster id adopted");
    assert!(fresh.dcs.store().is_pristine().await);
    assert_ne!(fresh.dcs.identity().cluster_id, Some(cluster_id));

    // The identify exchange then finds the cluster without this node: it
    // waits to be added and keeps polling instead of leaving.
    let step = fresh.step().await.unwrap();
    match step {
        BootstrapStep::WaitingForAdd(why) => assert!(
            why.contains(&format!(
                "cluster {cluster} exists and node {} is not a member",
                hex_node(&fresh)
            )),
            "{why}"
        ),
        other => panic!("expected waiting to be added, got {other:?}"),
    }
    let drive = drive(&fresh);
    assert!(
        tokio::time::timeout(Duration::from_millis(1500), drive)
            .await
            .is_err(),
        "the node left the first-bootstrap loop"
    );
    // It is in no membership, so it has no Raft role; the members have one.
    assert_eq!(fresh.dcs.raft_role_name(), None);
    for (i, n) in nodes.iter().enumerate() {
        let want = if i == leader { "leader" } else { "follower" };
        if i != lost {
            assert_eq!(n.dcs.raft_role_name(), Some(want), "node {i}");
        }
    }
    assert_eq!(fresh.dcs.identity().cluster_id, None);
    let _ = fresh.stop().await;
    nodes.remove(lost);
    // The two others keep a quorum and serve writes.
    let writer = nodes
        .iter()
        .position(|n| Some(n.dcs.identity().node_id) == leader_of(n))
        .unwrap_or(0);
    put(&nodes[writer], "still serving").await;
    for n in &nodes {
        wait_value(n, "still serving").await;
    }
    for n in nodes {
        let _ = n.stop().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}

/// The waiting node's log text carries the command with its own values.
#[test]
fn waiting_node_log_text_has_the_member_add_command() {
    let text = member_add_hint("node4", "10.0.0.4:7000", "00ab12cd34ef5678");
    assert!(
        text.contains(
            "`pg-ha-ctl member add --name node4 --addr 10.0.0.4:7000 --node-id 00ab12cd34ef5678`"
        ),
        "{text}"
    );
    assert!(!text.contains("not available"), "{text}");
    assert!(!text.contains("version yet"), "{text}");
}

/// Reproduction, run by hand: a pristine node's runtime shuts down (as at the
/// end of a `#[tokio::test]`) while Raft RPCs that offer a cluster id are in
/// the identity check. Ends the test process with exit status 1 when the
/// adoption fails; `PG_HA_REPRO_ROUNDS` sets the number of rounds.
#[test]
#[ignore = "reproduction; ends the test process when it hits"]
fn repro_runtime_shutdown_during_cluster_id_adoption() {
    let rounds: usize = std::env::var("PG_HA_REPRO_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let clients = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let http = reqwest::Client::new();
    for round in 0..rounds {
        let base = test_dir(&format!("repro-shutdown-{round}"));
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let node = rt.block_on(async {
            let addr = free_addrs(1).await.remove(0);
            TestNode::start("a", &base.join("a"), &addr, vec![addr.clone()]).await
        });
        let url = format!("http://{}/raft/vote", node.addr);
        let own = hex_node(&node);
        let cluster = format!("{:032x}", 0x5eed_0000u128 + round as u128);
        let mut sent = Vec::new();
        for _ in 0..16 {
            let req = http
                .post(&url)
                .header(crate::network::TARGET_ID_HEADER, &own)
                .header(crate::network::CLUSTER_ID_HEADER, &cluster)
                .body("{}");
            sent.push(clients.spawn(async move { req.send().await.map(|r| r.status()) }));
        }
        std::thread::sleep(Duration::from_micros(100 * (round % 20) as u64));
        drop(rt);
        clients.block_on(async {
            for s in sent {
                let _ = s.await;
            }
        });
        drop(node);
        let _ = std::fs::remove_dir_all(&base);
        if round % 50 == 0 {
            eprintln!("round {round}");
        }
    }
}
