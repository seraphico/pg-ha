//! Multi-node crash tests with persistent storage.
//!
//! Three in-process Raft nodes, each with its own data directory. A node's
//! storage is made to fail at a chosen persistence point (see `crate::fault`),
//! which stops its Raft core as a real storage failure would. The node is then
//! restarted from the same directory. Writes that returned `Ok` to the client
//! are "acknowledged" and must exist on every node afterwards, and all nodes
//! must end up with identical data.

use super::*;
use crate::fault;
use std::path::Path;
use std::time::Duration;
use tokio::task::JoinHandle;

const PREFIX: &str = "/crash/";
const CLUSTER_ID: u128 = 0xc1a5_7e12;

struct Node {
    id: NodeId,
    addr: String,
    dir: PathBuf,
    dcs: Option<Arc<RaftDcs>>,
    server: Option<JoinHandle<()>>,
}

impl Node {
    fn dcs(&self) -> &Arc<RaftDcs> {
        self.dcs.as_ref().expect("node is running")
    }

    async fn start(
        id: NodeId,
        addr: &str,
        dir: &Path,
        listener: Option<tokio::net::TcpListener>,
    ) -> Node {
        let dcs = RaftDcs::new(
            id,
            format!("node{id}"),
            "crash".into(),
            "service".into(),
            30,
            10,
            15,
            Some(dir.to_path_buf()),
            None,
        )
        .await
        .expect("start node from its data dir");
        // Every node belongs to one cluster before it writes Raft state. A
        // restarted node already holds this id.
        dcs.store()
            .adopt_cluster_id(CLUSTER_ID)
            .await
            .expect("record the cluster id");
        let listener = match listener {
            Some(l) => l,
            None => {
                // The old accept loop was aborted; wait for the port to free up.
                let mut tries = 0;
                loop {
                    match tokio::net::TcpListener::bind(addr).await {
                        Ok(l) => break l,
                        Err(e) if tries < 50 => {
                            tries += 1;
                            let _ = e;
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        Err(e) => panic!("cannot rebind {addr}: {e}"),
                    }
                }
            }
        };
        let router = crate::raft_router(dcs.raft().clone(), dcs.store().clone(), Vec::new());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        Node {
            id,
            addr: addr.to_string(),
            dir: dir.to_path_buf(),
            dcs: Some(Arc::new(dcs)),
            server: Some(server),
        }
    }

    async fn stop(&mut self) {
        if let Some(server) = self.server.take() {
            server.abort();
            let _ = server.await;
        }
        if let Some(dcs) = self.dcs.take() {
            // After a storage failure the core has already stopped.
            let _ = dcs.raft().shutdown().await;
        }
    }

    async fn restart(&mut self) {
        fault::reset(&self.dir);
        *self = Node::start(self.id, &self.addr.clone(), &self.dir.clone(), None).await;
    }

    async fn data(&self) -> std::collections::BTreeMap<String, String> {
        self.dcs()
            .store
            .get_prefix(PREFIX)
            .await
            .into_iter()
            .map(|(k, e)| (k, e.value))
            .collect()
    }
}

struct Cluster {
    nodes: Vec<Node>,
    acked: Vec<(String, String)>,
}

impl Cluster {
    async fn start(label: &str) -> Cluster {
        let base = std::env::temp_dir().join(format!(
            "pg-ha-crash-cluster-{}-{label}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let mut listeners = Vec::new();
        let mut members = Vec::new();
        for id in 1..=3u64 {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            members.push((id, l.local_addr().unwrap().to_string()));
            listeners.push(l);
        }
        let mut nodes = Vec::new();
        for (l, (id, addr)) in listeners.into_iter().zip(&members) {
            let dir = base.join(format!("node{id}"));
            nodes.push(Node::start(*id, addr, &dir, Some(l)).await);
        }
        nodes[0].dcs().bootstrap_cluster(&members).await.unwrap();
        nodes[0].dcs().wait_for_leader(20).await.unwrap();
        let c = Cluster {
            nodes,
            acked: Vec::new(),
        };
        c.leader_index().await;
        c
    }

    /// Index of the Raft leader once all running nodes agree on it.
    async fn leader_index(&self) -> usize {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let ids: Vec<_> = self
                .nodes
                .iter()
                .filter_map(|n| n.dcs.as_ref())
                .map(|d| d.raft().metrics().borrow().current_leader)
                .collect();
            if let Some(Some(id)) = ids.first()
                && ids.iter().all(|i| *i == Some(*id))
            {
                return self.nodes.iter().position(|n| n.id == *id).unwrap();
            }
            assert!(tokio::time::Instant::now() < deadline, "no Raft leader");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Write through node `via`. `Ok` means the client was told it committed.
    async fn write(&mut self, via: usize, key: &str, value: &str) {
        let req = Request::Set {
            key: format!("{PREFIX}{key}"),
            value: value.into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        };
        let r = self.nodes[via].dcs().propose(req).await;
        assert!(matches!(r, Ok(Response::Ok { .. })), "write {key}: {r:?}");
        self.acked.push((format!("{PREFIX}{key}"), value.into()));
    }

    async fn wait_crashed(&self, i: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while !fault::crashed(&self.nodes[i].dir) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the injected crash point was never reached on node {}",
                self.nodes[i].id
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Every running node holds every acknowledged write and the same data.
    async fn assert_converged(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let mut datas = Vec::new();
            for n in &self.nodes {
                datas.push(n.data().await);
            }
            let same = datas.windows(2).all(|w| w[0] == w[1]);
            let complete = datas
                .iter()
                .all(|d| self.acked.iter().all(|(k, v)| d.get(k) == Some(v)));
            if same && complete {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                for (n, d) in self.nodes.iter().zip(&datas) {
                    let missing: Vec<_> = self
                        .acked
                        .iter()
                        .filter(|(k, v)| d.get(k) != Some(v))
                        .map(|(k, _)| k.as_str())
                        .collect();
                    eprintln!("node{}: {} keys, missing acked {missing:?}", n.id, d.len());
                }
                panic!("nodes did not converge on all acknowledged writes");
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Node `i`'s Raft core is alive and its applied index reaches `index`.
    /// The store files alone cannot show this: a dead core leaves them as is.
    async fn assert_core_reaches(&self, i: usize, index: u64) {
        let raft = self.nodes[i].dcs().raft().clone();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let alive = raft.with_raft_state(|_| ()).await.is_ok();
            let applied = raft.metrics().borrow().last_applied.map(|l| l.index);
            if alive && applied >= Some(index) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "node{} Raft core: alive={alive}, last_applied={applied:?}, want >= {index}",
                self.nodes[i].id
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    async fn stop_all(&mut self) {
        for n in &mut self.nodes {
            n.stop().await;
        }
    }
}

async fn follower_crash(label: &'static str) {
    let mut c = Cluster::start(&format!("follower-{}", label.replace([':', '.'], "-"))).await;
    let l = c.leader_index().await;
    let f = (l + 1) % 3;
    for i in 0..3 {
        c.write(l, &format!("pre{i}"), "v").await;
    }
    fault::crash_on(&c.nodes[f].dir, label);
    c.write(l, "during", "v").await;
    for i in 0..3 {
        c.write(l, &format!("post{i}"), "v").await;
    }
    c.wait_crashed(f).await;
    c.nodes[f].stop().await;
    c.nodes[f].restart().await;
    c.assert_converged().await;
    c.stop_all().await;
}

/// The follower dies before / between / after the two apply writes. Writes
/// acknowledged by the other two nodes stay readable everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_crash_before_state_machine_write() {
    follower_crash("state_machine.json:pre_tmp").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_crash_between_state_machine_and_membership_write() {
    follower_crash("state_machine.json:post_rename").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_crash_after_membership_temp_file() {
    follower_crash("membership.json:post_tmp").await;
}

/// The follower dies after its WAL write was flushed but before the fsync.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_crash_between_wal_flush_and_fsync() {
    follower_crash("wal:post_flush").await;
}

/// The Raft leader fails while applying a committed entry. That write may or
/// may not have been acknowledged; everything acknowledged earlier or through
/// the new leader must survive, and after the old leader restarts all three
/// nodes agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_crash_while_applying_then_restart() {
    let mut c = Cluster::start("leader-apply").await;
    let l = c.leader_index().await;
    let f = (l + 1) % 3;
    for i in 0..3 {
        c.write(l, &format!("pre{i}"), "v").await;
    }
    fault::crash_on(&c.nodes[l].dir, "state_machine.json:post_rename");
    let req = Request::Set {
        key: format!("{PREFIX}maybe"),
        value: "v".into(),
        ttl: None,
        prev_exist: None,
        prev_value: None,
        prev_version: None,
        now: current_millis(),
    };
    let maybe = c.nodes[l].dcs().raft().client_write(req).await;
    println!(
        "unacknowledged-or-not write on the crashing leader: {:?}",
        maybe.is_ok()
    );
    c.wait_crashed(l).await;
    // The new leader must be elected among the two survivors.
    for i in 0..3 {
        c.write(f, &format!("post{i}"), "v").await;
    }
    if maybe.is_ok() {
        c.acked.push((format!("{PREFIX}maybe"), "v".into()));
    }
    c.nodes[l].stop().await;
    c.nodes[l].restart().await;
    c.assert_converged().await;
    c.stop_all().await;
}

/// Every node snapshots and purges its log, then the whole cluster restarts
/// from disk: snapshot.json, the purged WAL and the JSON files must give back
/// every acknowledged write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_restart_after_snapshot_and_purge() {
    let mut c = Cluster::start("full-restart").await;
    let l = c.leader_index().await;
    for i in 0..12 {
        c.write(l, &format!("k{i}"), &format!("v{i}")).await;
    }
    // Let every node apply, then snapshot and purge.
    c.assert_converged().await;
    for n in &c.nodes {
        n.dcs().raft().trigger().snapshot().await.unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let upto = loop {
        let snaps: Vec<_> = c
            .nodes
            .iter()
            .map(|n| n.dcs().raft().metrics().borrow().snapshot.map(|s| s.index))
            .collect();
        if snaps.iter().all(|s| s.is_some()) {
            break snaps.iter().map(|s| s.unwrap()).min().unwrap();
        }
        assert!(tokio::time::Instant::now() < deadline, "no snapshot built");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    for n in &c.nodes {
        n.dcs().raft().trigger().purge_log(upto).await.unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    for n in &c.nodes {
        while n.dcs().store.last_purged_index().await.is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "premise failed: node{} never purged its log",
                n.id
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    for i in 0..3 {
        c.write(l, &format!("late{i}"), "v").await;
    }
    c.assert_converged().await;

    c.stop_all().await;
    for i in 0..3 {
        c.nodes[i].restart().await;
    }
    c.leader_index().await;
    c.assert_converged().await;
    c.stop_all().await;
}

/// First point of `install_snapshot` on the follower. The install runs
/// `snapshot.json`, the WAL purge, `state_machine.json`, `membership.json`,
/// `hard_state.json`, in this order.
const INSTALL_START: &str = "snapshot.json:pre_tmp";
const INSTALL_END: &str = "hard_state.json:post_dir_fsync";

/// A cluster whose follower `f` is stopped and behind the leader's purged
/// log, so that starting it again makes openraft purge its log and install the
/// leader's snapshot. `upto` is the snapshot index.
async fn lagging_follower_cluster(label: &str) -> (Cluster, usize, usize, u64) {
    let mut c = Cluster::start(label).await;
    let l = c.leader_index().await;
    let f = (l + 1) % 3;
    for i in 0..3 {
        c.write(l, &format!("pre{i}"), "v").await;
    }
    c.assert_converged().await;
    c.nodes[f].stop().await;
    for i in 0..10 {
        c.write(l, &format!("gap{i}"), "v").await;
    }
    // Snapshot and purge on the leader past what the follower has.
    c.nodes[l].dcs().raft().trigger().snapshot().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let upto = loop {
        if let Some(s) = c.nodes[l].dcs().raft().metrics().borrow().snapshot {
            break s.index;
        }
        assert!(tokio::time::Instant::now() < deadline, "no snapshot built");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    c.nodes[l]
        .dcs()
        .raft()
        .trigger()
        .purge_log(upto)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while c.nodes[l].dcs().store.last_purged_index().await.is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "premise failed: the leader never purged its log"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    (c, l, f, upto)
}

/// Start the stopped follower again with fault injection set up by `arm`.
async fn start_follower(c: &mut Cluster, f: usize, arm: impl FnOnce(&Path)) {
    fault::reset(&c.nodes[f].dir);
    let dir = c.nodes[f].dir.clone();
    let addr = c.nodes[f].addr.clone();
    let id = c.nodes[f].id;
    arm(&dir);
    c.nodes[f] = Node::start(id, &addr, &dir, None).await;
}

/// The restarted follower's Raft core must be running and catch up to the
/// snapshot, then keep replicating new writes.
async fn assert_follower_caught_up(c: &mut Cluster, l: usize, f: usize, upto: u64) {
    c.assert_core_reaches(f, upto).await;
    let snap = c.nodes[f].dcs().raft().metrics().borrow().snapshot;
    assert!(
        snap.is_some_and(|s| s.index >= upto),
        "follower snapshot metric {snap:?} behind {upto}"
    );
    c.write(l, "after-restart", "v").await;
    let last = c.nodes[l].dcs().raft().metrics().borrow().last_applied;
    c.assert_core_reaches(f, last.expect("leader applied").index)
        .await;
    c.assert_converged().await;
    // Premise: the follower was caught up by a snapshot (installing one purges
    // its old log), not by replaying the leader's log.
    assert!(
        c.nodes[f].dcs().store.last_purged_index().await.is_some(),
        "premise failed: the follower never installed a snapshot"
    );
}

/// A clean run records every persistence point the follower passes while it
/// installs the snapshot.
async fn install_points() -> Vec<String> {
    let (mut c, l, f, upto) = lagging_follower_cluster("snapshot-install-trace").await;
    start_follower(&mut c, f, fault::record).await;
    assert_follower_caught_up(&mut c, l, f, upto).await;
    let trace = fault::trace(&c.nodes[f].dir);
    c.stop_all().await;
    let start = trace
        .iter()
        .position(|p| p == INSTALL_START)
        .expect("the follower never wrote snapshot.json");
    let end = trace[start..]
        .iter()
        .position(|p| p == INSTALL_END)
        .expect("the install never finished its hard state write")
        + start;
    let mut points: Vec<String> = Vec::new();
    for p in &trace[start..=end] {
        if !points.contains(p) {
            points.push(p.clone());
        }
    }
    points
}

/// A follower that fell behind the purged log must be caught up with a
/// snapshot. It dies at every persistence point of the snapshot install (and
/// of the log purge openraft does before it), restarts, and is caught up
/// again: its Raft core runs, reaches the snapshot index, and replicates new
/// writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_follower_crash_at_every_snapshot_install_point() {
    let points = install_points().await;
    println!("install points: {points:?}");
    for expected in [
        "snapshot.json:post_rename",
        "state_machine.json:post_rename",
        "membership.json:post_rename",
        "hard_state.json:post_tmp",
    ] {
        assert!(points.iter().any(|p| p == expected), "{expected} missing");
    }
    for point in points {
        let name = format!("snapshot-install-{}", point.replace([':', '.', '_'], "-"));
        let (mut c, l, f, upto) = lagging_follower_cluster(&name).await;
        start_follower(&mut c, f, |dir| {
            fault::crash_on_after(dir, &point, INSTALL_START)
        })
        .await;
        c.wait_crashed(f).await;
        c.nodes[f].stop().await;
        c.nodes[f].restart().await;
        assert_follower_caught_up(&mut c, l, f, upto).await;
        println!("crash at {point}: restarted follower caught up");
        c.stop_all().await;
    }
}

/// Before the fix a crash after `state_machine.json` was renamed left the log
/// purged without a snapshot. The restart must still run the Raft core.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_follower_crash_during_snapshot_install() {
    let (mut c, l, f, upto) = lagging_follower_cluster("snapshot-install").await;
    start_follower(&mut c, f, |dir| {
        fault::crash_on(dir, "state_machine.json:post_rename")
    })
    .await;
    c.wait_crashed(f).await;
    c.nodes[f].stop().await;
    c.nodes[f].restart().await;
    assert_follower_caught_up(&mut c, l, f, upto).await;
    c.stop_all().await;
}
