//! In-process multi-node tests for node identity: first bootstrap by the
//! smallest id, adoption of the cluster id, restarts and refusals.
use super::*;
use crate::raft_dcs::{BootstrapError, BootstrapStep};
use std::path::Path;
use std::time::Duration;

/// The multi-node tests here run one at a time. Each runs three persistent
/// nodes that fsync on every Raft write; run together, and next to the crash
/// cluster tests, they slow the disk enough to miss election timeouts.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn test_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("pg-ha-identity-{}-{label}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn open(name: &str, dir: &Path) -> RaftDcs {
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

const SCOPE_KEY: &str = "/identity/service/probe";

struct TestNode {
    dcs: Arc<RaftDcs>,
    dir: PathBuf,
    addr: String,
    /// Configured Raft addresses, itself included, sorted.
    configured: Vec<String>,
    server: tokio::task::JoinHandle<()>,
}

impl TestNode {
    /// Start a node on `addr` whose configuration lists `configured`.
    async fn start(name: &str, dir: &Path, addr: &str, configured: Vec<String>) -> TestNode {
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
            let _ = axum::serve(listener, router).await;
        });
        TestNode {
            dcs: Arc::new(dcs),
            dir: dir.to_path_buf(),
            addr: addr.to_string(),
            configured,
            server,
        }
    }

    fn partners(&self) -> Vec<String> {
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

    async fn stop(self) -> (PathBuf, String, Vec<String>) {
        self.server.abort();
        let _ = self.server.await;
        let _ = self.dcs.raft().shutdown().await;
        (self.dir, self.addr, self.configured)
    }
}

/// Free local addresses, sorted like a configuration lists them.
async fn free_addrs(n: usize) -> Vec<String> {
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

async fn start_three(label: &str) -> (PathBuf, Vec<TestNode>) {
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

fn leader_of(n: &TestNode) -> Option<NodeId> {
    n.dcs.raft().metrics().borrow().current_leader
}

/// Poll the first bootstrap like `main` does until every node sees the same
/// leader. Returns how many nodes called `initialize`.
async fn form_cluster(nodes: &[TestNode]) -> usize {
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
                Ok(BootstrapStep::Waiting(_)) => {}
                Err(e) => panic!("bootstrap refused: {e}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn put(node: &TestNode, value: &str) {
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

async fn wait_value(node: &TestNode, value: &str) {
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

fn voters(n: &TestNode) -> std::collections::BTreeSet<NodeId> {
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
    assert!(nodes.iter().all(has_log), "Raft state is loaded from disk");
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
/// one and has it in its WAL; a different id is not adopted afterwards, a
/// request without the header does not adopt anything.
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

    // No header: nothing is adopted (the body is not a valid vote request).
    let r = client.post(&vote).body("{}").send().await.unwrap();
    assert!(!r.status().is_success());
    assert_eq!(node.dcs.identity().cluster_id, None);
    // Malformed header.
    let r = client
        .post(&vote)
        .header(crate::network::CLUSTER_ID_HEADER, "nothex")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    assert_eq!(node.dcs.identity().cluster_id, None);
    // Valid header: adopted before the (here invalid) body is looked at.
    let r = client
        .post(&vote)
        .header(crate::network::CLUSTER_ID_HEADER, &hex)
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_ne!(r.status(), 409);
    assert_eq!(node.dcs.identity().cluster_id, Some(id));
    // Another cluster id is not adopted; the held id stays.
    let r = client
        .post(&vote)
        .header(
            crate::network::CLUSTER_ID_HEADER,
            format!("{:032x}", id + 1),
        )
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_ne!(r.status(), 409);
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
